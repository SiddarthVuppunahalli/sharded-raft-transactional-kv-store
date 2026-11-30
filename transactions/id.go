package transactions

import (
	"crypto/rand"
	"encoding/hex"
)

// NewID creates a stable operation ID. Allocate once before retrying the RPC.
func NewID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}
