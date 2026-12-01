//go:build !txncrashtest

package transactions

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestOrdinaryCoordinatorIgnoresCrashControl(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.json")
	if err := os.WriteFile(path, []byte("invalid crash configuration"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KV_TXN_CRASH_CONTROL", path)
	c, _, _ := setupCoordinator()
	r, err := c.Commit(context.Background(), "ordinary", request())
	if err != nil || r.Status != "COMMITTED" {
		t.Fatalf("ordinary build consulted crash configuration: %+v %v", r, err)
	}
}
