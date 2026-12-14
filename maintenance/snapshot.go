// Package maintenance moves latest committed values into a fresh deployment.
// Historical timestamps, transaction IDs and outcomes remain in the stopped
// source epoch; this is deliberately not an online topology mutation.
package maintenance

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"unicode/utf8"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

type Entry struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}
type Snapshot struct {
	Version   int                         `json:"version"`
	Method    string                      `json:"method"`
	Ranges    []transactions.RangeBinding `json:"source_ranges"`
	Committed map[uint64]uint64           `json:"source_commit_indexes"`
	Entries   []Entry                     `json:"entries"`
	SHA256    string                      `json:"sha256"`
}

func (s Snapshot) checksum() (string, error) {
	s.SHA256 = ""
	b, err := json.Marshal(s)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}
func (s Snapshot) Validate() error {
	if s.Version != 1 || s.Method != "latest-values-new-epoch-v1" {
		return fmt.Errorf("unsupported migration snapshot")
	}
	data, _ := json.Marshal(s.Ranges)
	if _, _, err := multiraft.ParseLayout(string(data)); err != nil {
		return err
	}
	for i, e := range s.Entries {
		if e.Key == "" || !utf8.ValidString(e.Key) || (i > 0 && s.Entries[i-1].Key >= e.Key) {
			return fmt.Errorf("invalid/duplicate/unsorted key")
		}
	}
	h, err := s.checksum()
	if err != nil {
		return err
	}
	if s.SHA256 == "" || s.SHA256 != h {
		return fmt.Errorf("snapshot checksum mismatch")
	}
	return nil
}

// Export copies each stopped source replica to private scratch space, then opens
// that copy read-only. Pebble's directory lock needs a writable file even with
// ReadOnly enabled; source volumes remain mounted strictly read-only.
// The greatest durable commit index supplies each range's committed prefix.
// Equal-index replicas must agree. All source processes must already be stopped.
func Export(layout []transactions.RangeBinding, roots map[uint64]string) (Snapshot, error) {
	s := Snapshot{Version: 1, Method: "latest-values-new-epoch-v1", Ranges: layout, Committed: map[uint64]uint64{}, Entries: []Entry{}}
	data, _ := json.Marshal(layout)
	if _, _, err := multiraft.ParseLayout(string(data)); err != nil {
		return s, err
	}
	for _, b := range layout {
		var chosen *transactions.State
		var chosenData []byte
		var commit uint64
		for _, id := range b.ReplicaIDs {
			root, ok := roots[id]
			if !ok {
				return s, fmt.Errorf("source replica %d is missing", id)
			}
			store, cleanup, err := openExportReplica(filepath.Join(root, fmt.Sprintf("range-%d", b.ID)))
			if err != nil {
				return s, err
			}
			err = store.CheckRangeIdentity(b)
			if err == nil {
				_, conf, readErr := store.InitialState()
				actual := b
				actual.ReplicaIDs = conf.Voters
				if readErr != nil {
					err = readErr
				} else if len(conf.VotersOutgoing) > 0 || len(conf.Learners) > 0 || len(conf.LearnersNext) > 0 ||
					!transactions.SameRangeBindings([]transactions.RangeBinding{actual}, []transactions.RangeBinding{b}) {
					err = fmt.Errorf("range %d persisted Raft voters differ from source layout", b.ID)
				}
			}
			var state *transactions.State
			var index uint64
			if err == nil {
				state, index, err = store.LoadCommittedMaintenanceState()
			}
			closeErr := store.Close()
			cleanup()
			if err != nil {
				return s, err
			}
			if closeErr != nil {
				return s, closeErr
			}
			encoded, _ := state.Encode()
			if chosen == nil || index > commit {
				chosen, commit, chosenData = state, index, encoded
			} else if index == commit && string(encoded) != string(chosenData) {
				return s, fmt.Errorf("range %d replicas disagree at commit %d", b.ID, index)
			}
		}
		if chosen == nil || len(chosen.Intents) > 0 {
			return s, fmt.Errorf("range %d still has prepared intents; drain before migration", b.ID)
		}
		s.Committed[b.ID] = commit
		for key, versions := range chosen.Versions {
			if key < b.StartKey || (b.EndKey != "" && key >= b.EndKey) {
				return s, fmt.Errorf("stored key is outside range %d", b.ID)
			}
			if len(versions) == 0 {
				continue
			}
			v := versions[len(versions)-1]
			if !v.Deleted {
				s.Entries = append(s.Entries, Entry{Key: key, Value: append([]byte(nil), v.Value...)})
			}
		}
	}
	sort.Slice(s.Entries, func(i, j int) bool { return s.Entries[i].Key < s.Entries[j].Key })
	var err error
	s.SHA256, err = s.checksum()
	if err != nil {
		return s, err
	}
	return s, s.Validate()
}

func openExportReplica(source string) (*multiraft.PebbleStorage, func(), error) {
	scratch, err := os.MkdirTemp("", "kvmaintenance-replica-")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(scratch) }
	if err := os.CopyFS(scratch, os.DirFS(source)); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("copy stopped replica %s: %w", source, err)
	}
	store, err := multiraft.OpenReadOnlyPebbleStorage(scratch)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return store, cleanup, nil
}
