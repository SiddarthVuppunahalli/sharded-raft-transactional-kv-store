package multiraft

import (
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"testing"
)

func TestPersistentRangeIdentityRejectsReinterpretation(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenPebbleStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	original := transactions.RangeBinding{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 2, 3}}
	if err := s.CheckRangeIdentity(original); err != nil {
		t.Fatal(err)
	}
	if _, closer, err := s.db.Get(rangeIdentityKey); err == nil {
		closer.Close()
		t.Fatal("startup adopted unverified range identity")
	}
	if err := s.BindRangeIdentity(original); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenPebbleStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	reordered := original
	reordered.ReplicaIDs = []uint64{3, 2, 1}
	if err := s.CheckRangeIdentity(reordered); err != nil {
		t.Fatal(err)
	}
	for _, b := range []transactions.RangeBinding{
		{ID: 1, EndKey: "g", ReplicaIDs: original.ReplicaIDs},
		{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 2}},
		{ID: 3, EndKey: "m", ReplicaIDs: original.ReplicaIDs},
	} {
		if err := s.CheckRangeIdentity(b); err == nil {
			t.Fatal("changed persisted identity accepted", b)
		}
		if err := s.BindRangeIdentity(b); err == nil {
			t.Fatal("persisted identity overwritten", b)
		}
	}
}
