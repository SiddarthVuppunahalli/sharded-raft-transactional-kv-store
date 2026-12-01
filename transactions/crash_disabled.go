//go:build !txncrashtest

package transactions

// Ordinary builds have no crash configuration, file access or recovery bypass.
func coordinatorCrashPoint(string, Record, uint64) {}
func coordinatorCrashRecoveryPaused(string) bool   { return false }
