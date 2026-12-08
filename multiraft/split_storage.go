package multiraft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/cockroachdb/pebble"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

var descriptorKey = []byte("range/descriptor")

// ErrSplitBusy rejects a split while the range holds prepared transaction
// intents. Splitting would separate an intent from the keys it locks, so the
// caller retries after the transactions finish.
var ErrSplitBusy = errors.New("range has prepared transaction intents; retry the split later")

// persistedDescriptor is the range's own record of its boundaries. ParentID is
// set on ranges created by a split, which lets startup detect a split that
// crashed before the parent recorded it.
type persistedDescriptor struct {
	ID       uint64 `json:"id"`
	StartKey string `json:"startKey"`
	EndKey   string `json:"endKey"`
	ParentID uint64 `json:"parentId,omitempty"`
}

// SaveDescriptor records the range boundaries in this store.
func (s *PebbleStorage) SaveDescriptor(d RangeDescriptor, parentID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := json.Marshal(persistedDescriptor{ID: d.ID, StartKey: d.StartKey, EndKey: d.EndKey, ParentID: parentID})
	if err != nil {
		return err
	}
	return s.db.Set(descriptorKey, data, pebble.Sync)
}

// LoadDescriptor returns the persisted boundaries, or ok=false for stores
// created before descriptors were persisted.
func (s *PebbleStorage) LoadDescriptor() (d RangeDescriptor, parentID uint64, ok bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	data, closer, err := s.db.Get(descriptorKey)
	if err == pebble.ErrNotFound {
		return RangeDescriptor{}, 0, false, nil
	}
	if err != nil {
		return RangeDescriptor{}, 0, false, err
	}
	defer closer.Close()
	var p persistedDescriptor
	if err := json.Unmarshal(data, &p); err != nil {
		return RangeDescriptor{}, 0, false, fmt.Errorf("invalid persisted range descriptor: %w", err)
	}
	return RangeDescriptor{ID: p.ID, StartKey: p.StartKey, EndKey: p.EndKey}, p.ParentID, true, nil
}

func kvKey(key string) []byte { return append(append([]byte{}, kvPrefix...), key...) }

// kvUpper is the first storage key after every kv/ record.
func kvUpper() []byte {
	return append(append([]byte{}, kvPrefix[:len(kvPrefix)-1]...), kvPrefix[len(kvPrefix)-1]+1)
}

// SplitInto moves every key >= right.StartKey from this store into child and
// shrinks this store to left. It is called while applying the split command at
// log index, on every replica. The child is written and synced first; the
// parent's deletions, descriptor and checkpoint then commit in one synced
// batch. A crash between the two leaves the parent unchanged, so the split
// replays and the child is seeded again.
//
// The returned rejection (ErrSplitBusy) leaves both stores unchanged; err is a
// storage failure.
func (s *PebbleStorage) SplitInto(index uint64, left, right RangeDescriptor, child *PebbleStorage) (rejection, err error) {
	if child == nil || child == s {
		return nil, fmt.Errorf("split needs a separate child store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	child.mu.Lock()
	defer child.mu.Unlock()

	state, applied, err := s.loadTransactionStateLocked()
	if err != nil {
		return nil, err
	}
	if index <= applied {
		return nil, fmt.Errorf("split index %d must exceed checkpoint %d", index, applied)
	}
	if len(state.Intents) > 0 {
		return ErrSplitBusy, nil
	}

	childBatch := child.db.NewBatch()
	defer childBatch.Close()
	parentBatch := s.db.NewBatch()
	defer parentBatch.Close()

	// Clear anything a previous, interrupted attempt left in the child.
	if err := childBatch.DeleteRange(kvPrefix, kvUpper(), nil); err != nil {
		return nil, err
	}
	if err := childBatch.Delete(transactionCheckpointKey, nil); err != nil {
		return nil, err
	}

	// Plain (non-MVCC) values.
	upper := kvUpper()
	if right.EndKey != "" {
		upper = kvKey(right.EndKey)
	}
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: kvKey(right.StartKey), UpperBound: upper})
	if err != nil {
		return nil, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		k := append([]byte(nil), iter.Key()...)
		v := append([]byte(nil), iter.Value()...)
		if err := childBatch.Set(k, v, nil); err != nil {
			iter.Close()
			return nil, err
		}
		if err := parentBatch.Delete(k, nil); err != nil {
			iter.Close()
			return nil, err
		}
	}
	if err := iter.Error(); err != nil {
		iter.Close()
		return nil, err
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}

	// MVCC versions move with their keys. Terminal outcomes are copied to both
	// halves so a late prepare for a finished transaction is still fenced.
	childState := transactions.NewState()
	keys := make([]string, 0, len(state.Versions))
	for k := range state.Versions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if right.Contains(k) {
			childState.Versions[k] = state.Versions[k]
			delete(state.Versions, k)
		}
	}
	for id, outcome := range state.Outcomes {
		childState.Outcomes[id] = outcome
	}
	if len(childState.Versions) > 0 || len(childState.Outcomes) > 0 {
		encoded, err := childState.Encode()
		if err != nil {
			return nil, err
		}
		// Index 0: the child has applied nothing from its own log yet.
		if err := childBatch.Set(transactionCheckpointKey, append(make([]byte, 8), encoded...), nil); err != nil {
			return nil, err
		}
	}

	// Topology fencing identity follows the new boundaries.
	if data, closer, err := s.db.Get(rangeIdentityKey); err == nil {
		var binding transactions.RangeBinding
		uerr := json.Unmarshal(data, &binding)
		closer.Close()
		if uerr != nil {
			return nil, fmt.Errorf("invalid persisted range identity: %w", uerr)
		}
		leftBinding := transactions.RangeBinding{ID: left.ID, StartKey: left.StartKey, EndKey: left.EndKey, ReplicaIDs: binding.ReplicaIDs}
		rightBinding := transactions.RangeBinding{ID: right.ID, StartKey: right.StartKey, EndKey: right.EndKey, ReplicaIDs: binding.ReplicaIDs}
		lb, _ := json.Marshal(leftBinding)
		rb, _ := json.Marshal(rightBinding)
		if err := parentBatch.Set(rangeIdentityKey, lb, nil); err != nil {
			return nil, err
		}
		if err := childBatch.Set(rangeIdentityKey, rb, nil); err != nil {
			return nil, err
		}
	} else if err != pebble.ErrNotFound {
		return nil, err
	}

	cd, _ := json.Marshal(persistedDescriptor{ID: right.ID, StartKey: right.StartKey, EndKey: right.EndKey, ParentID: left.ID})
	if err := childBatch.Set(descriptorKey, cd, nil); err != nil {
		return nil, err
	}
	if err := childBatch.Commit(pebble.Sync); err != nil {
		return nil, err
	}

	encoded, err := state.Encode()
	if err != nil {
		return nil, err
	}
	checkpoint := make([]byte, 8+len(encoded))
	binary.BigEndian.PutUint64(checkpoint, index)
	copy(checkpoint[8:], encoded)
	if err := parentBatch.Set(transactionCheckpointKey, checkpoint, nil); err != nil {
		return nil, err
	}
	pd, _ := json.Marshal(persistedDescriptor{ID: left.ID, StartKey: left.StartKey, EndKey: left.EndKey})
	if err := parentBatch.Set(descriptorKey, pd, nil); err != nil {
		return nil, err
	}
	if err := parentBatch.Commit(pebble.Sync); err != nil {
		return nil, err
	}
	return nil, nil
}

// MedianKey returns the middle key of the range's live data and the number of
// live keys, used to pick an automatic split point.
func (s *PebbleStorage) MedianKey() (string, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var keys []string
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: kvPrefix, UpperBound: kvUpper()})
	if err != nil {
		return "", 0, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		keys = append(keys, string(iter.Key()[len(kvPrefix):]))
	}
	if err := iter.Error(); err != nil {
		iter.Close()
		return "", 0, err
	}
	iter.Close()
	state, _, err := s.loadTransactionStateLocked()
	if err != nil {
		return "", 0, err
	}
	for k, versions := range state.Versions {
		if len(versions) > 0 && !versions[len(versions)-1].Deleted {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return "", 0, nil
	}
	sort.Strings(keys)
	return keys[len(keys)/2], len(keys), nil
}
