package multiraft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Transport delivers Raft messages to another node. A production transport
// can implement this with gRPC; tests can use an in-memory message bus.
type Transport interface {
	Send(context.Context, raftpb.Message) error
}

// MemoryTransport delivers Raft messages between groups in the same process.
// It is useful for deterministic tests and local development; a production
// deployment can replace it with a network-backed Transport.
type MemoryTransport struct {
	mu    sync.RWMutex
	nodes map[uint64]raft.Node
}

func NewMemoryTransport() *MemoryTransport {
	return &MemoryTransport{nodes: make(map[uint64]raft.Node)}
}

func (t *MemoryTransport) Register(nodeID uint64, node raft.Node) error {
	if nodeID == 0 || node == nil {
		return fmt.Errorf("node id and node must be set")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.nodes[nodeID]; exists {
		return fmt.Errorf("node %d is already registered", nodeID)
	}
	t.nodes[nodeID] = node
	return nil
}

func (t *MemoryTransport) Unregister(nodeID uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.nodes, nodeID)
}

func (t *MemoryTransport) Send(ctx context.Context, message raftpb.Message) error {
	if message.To == 0 {
		return fmt.Errorf("raft message has no recipient")
	}
	t.mu.RLock()
	node, ok := t.nodes[message.To]
	t.mu.RUnlock()
	if !ok {
		return fmt.Errorf("raft recipient %d is not registered", message.To)
	}
	return node.Step(ctx, message)
}

// Applied is emitted after a committed command has been decoded and applied.
type Applied struct {
	RangeID uint64
	Index   uint64
	Term    uint64
	Command Command
	// Err is a deterministic transaction rejection, not a Raft/storage failure.
	Err      error
	Snapshot *transactions.ReadResult
}

// Group owns exactly one Raft state machine and therefore one independent log
// for a single key range. The manager creates one Group per range descriptor.
type Group struct {
	descriptor RangeDescriptor
	nodeID     uint64
	node       raft.Node
	storage    raft.Storage
	transport  Transport
	applied    chan Applied

	mu     sync.RWMutex
	closed bool
}

type GroupConfig struct {
	Descriptor RangeDescriptor
	NodeID     uint64
	Peers      []raft.Peer
	Storage    raft.Storage
	Transport  Transport
	Applied    chan Applied
}

func NewGroup(config GroupConfig) (*Group, error) {
	if config.Descriptor.ID == 0 {
		return nil, fmt.Errorf("range id must be non-zero")
	}
	if config.NodeID == 0 {
		return nil, fmt.Errorf("node id must be non-zero")
	}
	if config.Descriptor.EndKey != "" && config.Descriptor.StartKey >= config.Descriptor.EndKey {
		return nil, fmt.Errorf("invalid range %q-%q", config.Descriptor.StartKey, config.Descriptor.EndKey)
	}
	if config.Storage == nil {
		config.Storage = raft.NewMemoryStorage()
	}
	if config.Applied == nil {
		config.Applied = make(chan Applied, 128)
	}

	raftConfig := &raft.Config{
		ID:                        config.NodeID,
		ElectionTick:              10,
		HeartbeatTick:             1,
		Storage:                   config.Storage,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		MaxUncommittedEntriesSize: 1 << 20,
		CheckQuorum:               true,
		PreVote:                   true,
	}
	if persistent, ok := config.Storage.(interface {
		LoadTransactionState() (*transactions.State, uint64, error)
	}); ok {
		_, checkpoint, err := persistent.LoadTransactionState()
		if err != nil {
			return nil, fmt.Errorf("load range %d participant checkpoint: %w", config.Descriptor.ID, err)
		}
		// Everything before this participant command was already applied by
		// the same ordered loop. Ordinary commands after it may safely replay;
		// participant commands must never replay over their own terminal state.
		raftConfig.Applied = checkpoint
	}

	var node raft.Node
	if len(config.Peers) == 0 {
		node = raft.RestartNode(raftConfig)
	} else {
		node = raft.StartNode(raftConfig, config.Peers)
	}

	group := &Group{
		descriptor: config.Descriptor,
		nodeID:     config.NodeID,
		node:       node,
		storage:    config.Storage,
		transport:  config.Transport,
		applied:    config.Applied,
	}
	if len(config.Peers) > 0 {
		if persistent, ok := config.Storage.(interface {
			SetConfState(raftpb.ConfState) error
		}); ok {
			confState := raftpb.ConfState{}
			for _, peer := range config.Peers {
				confState.Voters = append(confState.Voters, peer.ID)
			}
			if err := persistent.SetConfState(confState); err != nil {
				node.Stop()
				return nil, fmt.Errorf("persist range %d membership: %w", config.Descriptor.ID, err)
			}
		}
	}
	if memoryTransport, ok := config.Transport.(*MemoryTransport); ok {
		if err := memoryTransport.Register(config.NodeID, node); err != nil {
			node.Stop()
			return nil, err
		}
	}
	return group, nil
}

func (g *Group) Descriptor() RangeDescriptor { return g.descriptor }

func (g *Group) Applied() <-chan Applied { return g.applied }

// NodeID returns the Raft node ID for this group.
func (g *Group) NodeID() uint64 { return g.nodeID }

// LeaderID returns the leader observed by this node. It returns zero before
// an election has completed or when the node has no current leader.
func (g *Group) LeaderID() uint64 { return g.node.Status().Lead }

func (g *Group) IsLeader() bool { return g.LeaderID() == g.nodeID }

// Get reads a value from the local applied state machine. Callers that need a
// linearizable read should first route to the current leader and use the
// application's read-index protocol; this MVP exposes committed local reads.
func (g *Group) Get(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, fmt.Errorf("key must not be empty")
	}
	if !g.descriptor.Contains(key) {
		return nil, false, fmt.Errorf("key %q is outside range %d", key, g.descriptor.ID)
	}
	stateMachine, ok := g.storage.(interface {
		Get(string) ([]byte, bool, error)
	})
	if !ok {
		return nil, false, fmt.Errorf("range %d storage does not support reads", g.descriptor.ID)
	}
	return stateMachine.Get(key)
}

func (g *Group) Propose(ctx context.Context, command Command) error {
	if command.Op == "txn" {
		if command.Transaction == nil {
			return fmt.Errorf("transaction payload is required")
		}
		if _, ok := g.storage.(interface {
			ApplyTransaction(uint64, TransactionCommand) (error, error)
		}); !ok {
			return fmt.Errorf("range %d requires durable participant storage", g.descriptor.ID)
		}
		if in := command.Transaction.Intent; in != nil {
			for _, w := range in.Writes {
				if !g.descriptor.Contains(w.Key) {
					return fmt.Errorf("write key %q is outside range %d", w.Key, g.descriptor.ID)
				}
			}
			for _, c := range in.Compares {
				if !g.descriptor.Contains(c.Key) {
					return fmt.Errorf("compare key %q is outside range %d", c.Key, g.descriptor.ID)
				}
			}
		}
		data, err := marshalCommand(command)
		if err != nil {
			return err
		}
		return g.node.Propose(ctx, data)
	}
	if command.Transaction != nil {
		return fmt.Errorf("transaction payload requires txn operation")
	}
	if command.Op == "snapshot" {
		if command.Snapshot == 0 {
			return fmt.Errorf("snapshot timestamp is required")
		}
		if _, ok := g.storage.(interface {
			ReadSnapshot(string, uint64) (transactions.ReadResult, error)
		}); !ok {
			return fmt.Errorf("range %d requires MVCC storage", g.descriptor.ID)
		}
	}
	if command.Key == "" {
		return fmt.Errorf("command key must not be empty")
	}
	if !g.descriptor.Contains(command.Key) {
		return fmt.Errorf("key %q is outside range %d", command.Key, g.descriptor.ID)
	}
	data, err := marshalCommand(command)
	if err != nil {
		return err
	}
	return g.node.Propose(ctx, data)
}

// Run drains Ready batches. It is deliberately owned by the caller so a
// server can run each range group under its own lifecycle and backpressure.
func (g *Group) Run(ctx context.Context) error {
	// ElectionTick is ten logical ticks. A 100ms tick keeps elections and
	// heartbeats independent for every range group while leaving the caller in
	// control of the group's lifecycle.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			g.Stop()
			return ctx.Err()
		case <-ticker.C:
			g.node.Tick()
		case ready, ok := <-g.node.Ready():
			if !ok {
				return nil
			}
			if err := g.handleReady(ctx, ready); err != nil {
				return err
			}
		}
	}
}

func (g *Group) handleReady(ctx context.Context, ready raft.Ready) error {
	if len(ready.Entries) > 0 {
		persistent, ok := g.storage.(interface {
			Append([]raftpb.Entry) error
		})
		if !ok {
			return fmt.Errorf("range %d storage does not support raft log append", g.descriptor.ID)
		}
		if err := persistent.Append(ready.Entries); err != nil {
			return fmt.Errorf("append range %d raft log: %w", g.descriptor.ID, err)
		}
	}
	// Persist entries before HardState: a crash must not leave a durable commit
	// index referencing entries that never reached disk. Both precede messages
	// and application, so a participant vote cannot outrun its durable Raft log.
	if !raft.IsEmptyHardState(ready.HardState) {
		if persistent, ok := g.storage.(interface {
			SetHardState(raftpb.HardState) error
		}); ok {
			if err := persistent.SetHardState(ready.HardState); err != nil {
				return fmt.Errorf("persist range %d hard state: %w", g.descriptor.ID, err)
			}
		}
	}
	if g.transport != nil {
		for _, message := range ready.Messages {
			if err := g.transport.Send(ctx, message); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				// An unavailable peer is a normal crash/partition condition.
				// Keep processing local persistence and the surviving quorum.
				g.node.ReportUnreachable(message.To)
			}
		}
	}
	for _, entry := range ready.CommittedEntries {
		if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		command, err := unmarshalCommand(entry.Data)
		if err != nil {
			return fmt.Errorf("decode committed command at index %d: %w", entry.Index, err)
		}
		var result error
		var snapshot *transactions.ReadResult
		if command.Op == "txn" {
			participant, ok := g.storage.(interface {
				ApplyTransaction(uint64, TransactionCommand) (error, error)
			})
			if !ok || command.Transaction == nil {
				return fmt.Errorf("range %d cannot apply participant command", g.descriptor.ID)
			}
			var err error
			result, err = participant.ApplyTransaction(entry.Index, *command.Transaction)
			if err != nil {
				return fmt.Errorf("persist range %d participant at index %d: %w", g.descriptor.ID, entry.Index, err)
			}
		} else if command.Op == "snapshot" {
			reader, ok := g.storage.(interface {
				ReadSnapshot(string, uint64) (transactions.ReadResult, error)
			})
			if !ok {
				return fmt.Errorf("range %d cannot apply snapshot read", g.descriptor.ID)
			}
			read, err := reader.ReadSnapshot(command.Key, command.Snapshot)
			if err != nil && !errors.Is(err, transactions.ErrUnresolved) {
				return fmt.Errorf("read range %d snapshot at index %d: %w", g.descriptor.ID, entry.Index, err)
			}
			snapshot, result = &read, err
		} else if stateMachine, ok := g.storage.(interface{ Apply(Command) error }); ok {
			if err := stateMachine.Apply(command); err != nil {
				return fmt.Errorf("apply range %d command at index %d: %w", g.descriptor.ID, entry.Index, err)
			}
		}
		select {
		case g.applied <- Applied{RangeID: g.descriptor.ID, Index: entry.Index, Term: entry.Term, Command: command, Err: result, Snapshot: snapshot}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	g.node.Advance()
	return nil
}

func (g *Group) Stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	g.node.Stop()
	if memoryTransport, ok := g.transport.(*MemoryTransport); ok {
		memoryTransport.Unregister(g.nodeID)
	}
}

// Step delivers a Raft message received from a peer (via the network
// transport) to this range's state machine.
func (g *Group) Step(ctx context.Context, message raftpb.Message) error {
	return g.node.Step(ctx, message)
}

// ReportUnreachable tells Raft a peer could not be contacted so it can pause
// replication to it instead of flooding the transport.
func (g *Group) ReportUnreachable(nodeID uint64) { g.node.ReportUnreachable(nodeID) }

// Status exposes the Raft status (leader, term, commit index) for routing and
// observability.
func (g *Group) Status() raft.Status { return g.node.Status() }
