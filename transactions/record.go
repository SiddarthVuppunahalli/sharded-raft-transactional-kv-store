package transactions

import (
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

func sameParticipants(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := append([]uint64(nil), a...), append([]uint64(nil), b...)
	sort.Slice(x, func(i, j int) bool { return x[i] < x[j] })
	sort.Slice(y, func(i, j int) bool { return y[i] < y[j] })
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func validateRecord(r Record) error {
	if err := validateBindings(r); err != nil {
		return err
	}
	if (r.OwnerToken == "") != (r.LeaseExpires == 0) || len(r.OwnerToken) > 128 {
		return fmt.Errorf("invalid journal ownership lease")
	}
	if r.ID == "" || r.Start == 0 || len(r.Participants) == 0 || len(r.Hash) != 64 || r.Hash != strings.ToLower(r.Hash) {
		return fmt.Errorf("invalid journal record")
	}
	if _, err := hex.DecodeString(r.Hash); err != nil {
		return fmt.Errorf("invalid journal request hash")
	}
	participants := map[uint64]bool{}
	for _, id := range r.Participants {
		if id == 0 || participants[id] {
			return fmt.Errorf("invalid journal participants")
		}
		participants[id] = true
	}
	seen := map[uint64]bool{}
	for _, id := range r.Acknowledged {
		if !participants[id] || seen[id] {
			return fmt.Errorf("invalid journal acknowledgments")
		}
		seen[id] = true
	}
	if (r.Status == "PENDING" && r.Commit == 0 && len(r.Acknowledged) == 0) || (r.Status == "ABORTED" && r.Commit == 0) || (r.Status == "COMMITTED" && r.Commit > r.Start) {
		return nil
	}
	return fmt.Errorf("invalid journal status or commit timestamp")
}
