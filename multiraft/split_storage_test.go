package multiraft

import (
	"errors"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func openTestStore(t *testing.T) *PebbleStorage {
	t.Helper()
	st, err := OpenPebbleStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestSplitIntoMovesUpperKeys(t *testing.T) {
	parent, child := openTestStore(t), openTestStore(t)
	for _, k := range []string{"apple", "grape", "mango", "zebra"} {
		if err := parent.Apply(Command{Op: "put", Key: k, Value: []byte("v-" + k)}); err != nil {
			t.Fatal(err)
		}
	}
	// One committed MVCC version on each side of the split point.
	for i, k := range []string{"banana", "peach"} {
		id := "txn-" + k
		in := transactions.Intent{ID: id, Start: uint64(1 + i), Writes: []transactions.Write{{Key: k, Value: []byte("mvcc")}}}
		if rej, err := parent.ApplyTransaction(uint64(1+2*i), TransactionCommand{Intent: &in}); err != nil || rej != nil {
			t.Fatalf("prepare %s: %v %v", k, rej, err)
		}
		if rej, err := parent.ApplyTransaction(uint64(2+2*i), TransactionCommand{ID: id, Status: "COMMITTED", Timestamp: uint64(10 + i)}); err != nil || rej != nil {
			t.Fatalf("commit %s: %v %v", k, rej, err)
		}
	}

	left := RangeDescriptor{ID: 1, StartKey: "", EndKey: "m"}
	right := RangeDescriptor{ID: 7, StartKey: "m"}
	if rej, err := parent.SplitInto(10, left, right, child); err != nil || rej != nil {
		t.Fatalf("split: %v %v", rej, err)
	}

	for _, c := range []struct {
		store *PebbleStorage
		key   string
		want  bool
	}{
		{parent, "apple", true}, {parent, "grape", true}, {parent, "mango", false}, {parent, "zebra", false},
		{child, "mango", true}, {child, "zebra", true}, {child, "apple", false},
	} {
		if _, found, err := c.store.Get(c.key); err != nil || found != c.want {
			t.Errorf("get %q: found=%v err=%v, want found=%v", c.key, found, err, c.want)
		}
	}

	ps, applied, err := parent.LoadTransactionState()
	if err != nil || applied != 10 {
		t.Fatalf("parent checkpoint = %d, %v; want 10", applied, err)
	}
	cs, childApplied, err := child.LoadTransactionState()
	if err != nil || childApplied != 0 {
		t.Fatalf("child checkpoint = %d, %v; want 0", childApplied, err)
	}
	if _, ok := ps.Versions["banana"]; !ok {
		t.Error("parent lost its MVCC version")
	}
	if _, ok := ps.Versions["peach"]; ok {
		t.Error("parent still holds a moved MVCC version")
	}
	if _, ok := cs.Versions["peach"]; !ok {
		t.Error("child is missing the moved MVCC version")
	}
	if len(cs.Outcomes) != 2 {
		t.Errorf("child outcomes = %d, want both terminal outcomes copied", len(cs.Outcomes))
	}

	if d, parentID, ok, err := child.LoadDescriptor(); err != nil || !ok || d != right || parentID != 1 {
		t.Errorf("child descriptor = %+v parent=%d ok=%v err=%v", d, parentID, ok, err)
	}
	if d, _, ok, err := parent.LoadDescriptor(); err != nil || !ok || d != left {
		t.Errorf("parent descriptor = %+v ok=%v err=%v", d, ok, err)
	}
	if median, count, err := child.MedianKey(); err != nil || count != 3 || median != "peach" {
		t.Errorf("child median = %q (%d keys), %v", median, count, err)
	}
}

func TestSplitIntoRejectsPreparedIntents(t *testing.T) {
	parent, child := openTestStore(t), openTestStore(t)
	in := transactions.Intent{ID: "open", Start: 1, Writes: []transactions.Write{{Key: "a", Value: []byte("x")}}}
	if rej, err := parent.ApplyTransaction(1, TransactionCommand{Intent: &in}); err != nil || rej != nil {
		t.Fatal(rej, err)
	}
	rej, err := parent.SplitInto(2, RangeDescriptor{ID: 1, EndKey: "m"}, RangeDescriptor{ID: 2, StartKey: "m"}, child)
	if err != nil || !errors.Is(rej, ErrSplitBusy) {
		t.Fatalf("split with open intent = %v, %v; want ErrSplitBusy", rej, err)
	}
	if _, _, ok, _ := child.LoadDescriptor(); ok {
		t.Error("rejected split wrote to the child")
	}
}
