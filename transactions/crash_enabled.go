//go:build txncrashtest

package transactions

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Only compile into disposable test nodes. The runner writes this file on all
// clone KV nodes before issuing a single public RPC directly to the target.
// No fault can be armed through an RPC or in an ordinary production build.
type crashControl struct {
	ID     string `json:"txnId"`
	Point  string `json:"point"`
	Marker string `json:"marker"`
}

func readCrashControl() (crashControl, bool) {
	path := os.Getenv("KV_TXN_CRASH_CONTROL")
	if path == "" {
		path = "/tmp/kv-txn-crash.json"
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return crashControl{}, false
	}
	if err != nil {
		panic(err)
	}
	var c crashControl
	if err := json.Unmarshal(data, &c); err != nil {
		panic(err)
	}
	if c.ID == "" || !filepath.IsAbs(c.Marker) {
		panic("invalid crash control")
	}
	switch c.Point {
	case "after-first-prepare", "after-prepared", "after-decision", "after-first-finish":
	default:
		panic("unknown crash point")
	}
	return c, true
}

func coordinatorCrashRecoveryPaused(id string) bool {
	c, ok := readCrashControl()
	return ok && c.ID == id
}

func coordinatorCrashPoint(point string, r Record, rid uint64) {
	c, ok := readCrashControl()
	if !ok || c.ID != r.ID {
		return
	}
	first := r.Participants[0]
	for _, id := range r.Participants {
		if id < first {
			first = id
		}
	}
	// Gate every other prepare BEFORE sending it, so the one-prepare window
	// is exact even though normal participant preparation remains concurrent.
	gate := c.Point == "after-first-prepare" && point == "before-prepare" && rid != first
	hit := c.Point == point ||
		(c.Point == "after-first-prepare" && point == "after-prepare" && rid == first) ||
		(c.Point == "after-first-finish" && point == "after-finish" && rid == r.Participants[0])
	if !gate && !hit {
		return
	}
	if hit {
		data, err := json.Marshal(struct {
			Point   string `json:"point"`
			RangeID uint64 `json:"rangeId"`
			Record  Record `json:"record"`
		}{c.Point, rid, r})
		if err != nil {
			panic(err)
		}
		// Publish atomically; seeing the marker proves the durable operation's
		// successful reply preceded the pause. It never stands in for state probes.
		if err := os.WriteFile(c.Marker+".tmp", data, 0600); err != nil {
			panic(err)
		}
		if err := os.Rename(c.Marker+".tmp", c.Marker); err != nil {
			panic(err)
		}
		fmt.Fprintf(os.Stderr, "TXN_CRASH_READY %s %s\n", r.ID, c.Point)
	}
	// Intentionally ignore request cancellation. A real runner must SIGKILL the
	// process. Removing the control releases the barrier for in-process tests.
	for coordinatorCrashRecoveryPaused(r.ID) {
		time.Sleep(10 * time.Millisecond)
	}
}
