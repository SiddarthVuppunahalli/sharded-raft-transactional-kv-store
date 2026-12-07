package multiraft

import (
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

var transactionCheckpointKey = []byte("txn/checkpoint")

// HasLegacyValues distinguishes unversioned data from MVCC checkpoints. There
// is no safe timestamp-free migration of legacy values into historical snapshots.
func (s *PebbleStorage) HasLegacyValues() (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: kvPrefix, UpperBound: []byte("kv0")})
	if err != nil {
		return false, err
	}
	defer iter.Close()
	found := iter.First()
	return found, iter.Error()
}

// ReadSnapshot reads local MVCC state. Group invokes it while applying a
// replicated snapshot command; direct calls alone do not provide a quorum barrier.
func (s *PebbleStorage) ReadSnapshot(key string, snapshot uint64) (transactions.ReadResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	state, _, err := s.loadTransactionStateLocked()
	if err != nil {
		return transactions.ReadResult{}, err
	}
	return state.ReadSnapshot(key, snapshot)
}

// TransactionCommand is an internal participant command. Its decision must come
// from the durable metadata journal; this store does not authenticate decisions.
type TransactionCommand struct {
	Intent    *transactions.Intent
	ID        string
	Status    string
	Timestamp uint64
}

// ApplyTransaction applies one ordered participant command. The first error is
// a transaction rejection (including conflicts); the second is a storage or
// ordering failure. A rejection must not stop the Raft apply loop. State and the
// applied index are synced in one batch before a successful vote can be returned.
// Group dispatches internal txn commands here before emitting Applied.
func (s *PebbleStorage) ApplyTransaction(index uint64, command TransactionCommand) (error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, applied, err := s.loadTransactionStateLocked()
	if err != nil {
		return nil, err
	}
	if index == 0 || index <= applied {
		return nil, fmt.Errorf("transaction index %d must exceed checkpoint %d", index, applied)
	}
	var result error
	if command.Intent != nil {
		if command.ID != "" || command.Status != "" || command.Timestamp != 0 {
			result = fmt.Errorf("prepare must not contain decision fields")
		} else {
			result = state.Prepare(*command.Intent)
		}
	} else {
		result = state.Finish(command.ID, command.Status, command.Timestamp)
	}
	encoded, err := state.Encode()
	if err != nil {
		return nil, err
	}
	checkpoint := make([]byte, 8+len(encoded))
	binary.BigEndian.PutUint64(checkpoint, index)
	copy(checkpoint[8:], encoded)
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := batch.Set(transactionCheckpointKey, checkpoint, nil); err != nil {
		return nil, err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return nil, err
	}
	return result, nil
}

// LoadTransactionState returns an independent state copy and its durable applied
// index. Group resumes after this checkpoint rather than reapplying older
// commands or turning rejected prepares into successful votes.
func (s *PebbleStorage) LoadTransactionState() (*transactions.State, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.loadTransactionStateLocked()
}

func (s *PebbleStorage) loadTransactionStateLocked() (*transactions.State, uint64, error) {
	data, closer, err := s.db.Get(transactionCheckpointKey)
	if err == pebble.ErrNotFound {
		return transactions.NewState(), 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer closer.Close()
	// Index 0 marks state seeded into a new range by a split, before the new
	// range has applied any command of its own.
	if len(data) <= 8 {
		return nil, 0, fmt.Errorf("invalid transaction checkpoint")
	}
	state, err := transactions.Decode(data[8:])
	if err != nil {
		return nil, 0, fmt.Errorf("decode transaction checkpoint: %w", err)
	}
	return state, binary.BigEndian.Uint64(data[:8]), nil
}
