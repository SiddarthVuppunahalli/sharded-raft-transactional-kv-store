package multiraft

import (
	"encoding/json"
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"github.com/cockroachdb/pebble"
)

var rangeIdentityKey = []byte("txn/range-identity")

// CheckRangeIdentity refuses to reopen an already bound directory under changed
// boundaries/membership. Older directories are adopted only after an explicit
// metadata descriptor check via BindRangeIdentity, never blindly at startup.
func (s *PebbleStorage) CheckRangeIdentity(expected transactions.RangeBinding) error {
	return s.rangeIdentity(expected, false)
}
func (s *PebbleStorage) BindRangeIdentity(expected transactions.RangeBinding) error {
	return s.rangeIdentity(expected, true)
}
func (s *PebbleStorage) rangeIdentity(expected transactions.RangeBinding, create bool) error {
	if err := expected.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, closer, err := s.db.Get(rangeIdentityKey)
	if err == pebble.ErrNotFound {
		if !create {
			return nil
		}
		encoded, err := json.Marshal(expected)
		if err != nil {
			return err
		}
		return s.db.Set(rangeIdentityKey, encoded, pebble.Sync)
	}
	if err != nil {
		return err
	}
	defer closer.Close()
	var actual transactions.RangeBinding
	if err := json.Unmarshal(data, &actual); err != nil {
		return fmt.Errorf("invalid persisted range identity: %w", err)
	}
	if !transactions.SameRangeBindings([]transactions.RangeBinding{actual}, []transactions.RangeBinding{expected}) {
		return fmt.Errorf("range %d topology differs from persisted boundaries or replica IDs", expected.ID)
	}
	return nil
}
