package multiraft

import (
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"github.com/cockroachdb/pebble"
	"go.etcd.io/raft/v3/raftpb"
)

// OpenReadOnlyPebbleStorage is for stopped-volume inspection. It does not create,
// repair or replay WALs into the source database. The caller must stop every
// process using the volume before opening it.
func OpenReadOnlyPebbleStorage(path string) (*PebbleStorage, error) {
	db, err := pebble.Open(path, &pebble.Options{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return &PebbleStorage{db: db}, nil
}

// LoadCommittedMaintenanceState replays the committed suffix into an independent
// state copy, without changing Pebble. A participant checkpoint alone can lag the
// durable Raft commit index after a crash. Uncommitted entries are never exported.
func (s *PebbleStorage) LoadCommittedMaintenanceState() (*transactions.State, uint64, error) {
	legacy, err := s.HasLegacyValues()
	if err != nil {
		return nil, 0, err
	}
	if legacy {
		return nil, 0, fmt.Errorf("maintenance export requires MVCC data")
	}
	state, applied, err := s.LoadTransactionState()
	if err != nil {
		return nil, 0, err
	}
	hs, _, err := s.InitialState()
	if err != nil {
		return nil, 0, err
	}
	if applied > hs.Commit {
		return nil, 0, fmt.Errorf("checkpoint exceeds committed Raft index")
	}
	for index := applied + 1; index <= hs.Commit; {
		entries, err := s.Entries(index, hs.Commit+1, 1<<20)
		if err != nil {
			return nil, 0, err
		}
		if len(entries) == 0 {
			return nil, 0, fmt.Errorf("missing committed entries")
		}
		for _, entry := range entries {
			index = entry.Index + 1
			if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
				continue
			}
			cmd, err := unmarshalCommand(entry.Data)
			if err != nil {
				return nil, 0, err
			}
			switch cmd.Op {
			case "txn":
				if cmd.Transaction == nil {
					return nil, 0, fmt.Errorf("missing participant command")
				}
				c := cmd.Transaction
				if c.Intent != nil {
					if c.ID == "" && c.Status == "" && c.Timestamp == 0 {
						_ = state.Prepare(*c.Intent)
					}
				} else {
					_ = state.Finish(c.ID, c.Status, c.Timestamp)
				}
			case "snapshot", "get": // no state mutation
			default:
				return nil, 0, fmt.Errorf("unsupported non-MVCC entry %q", cmd.Op)
			}
		}
	}
	return state, hs.Commit, nil
}
