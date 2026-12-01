//go:build !txncrashtest

package server

import (
	"net/http/httptest"
	"testing"
)

func TestCrashInspectionAbsentFromOrdinaryBuild(t *testing.T) {
	n := &Node{}
	w := httptest.NewRecorder()
	n.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/_test/txn-snapshot?rangeId=1&snapshot=1&key=a", nil))
	if w.Code != 404 {
		t.Fatalf("test inspection exposed in ordinary build: %d", w.Code)
	}
}
