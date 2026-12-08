package multiraft

import "encoding/json"

// Command is the replicated unit applied to a range state machine.
// Keeping the command envelope independent of raftpb makes the application
// state machine portable across transport implementations.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
	// Snapshot is the metadata-issued timestamp for an internal snapshot read.
	Snapshot uint64 `json:"snapshot,omitempty"`
	// Transaction carries an internal participant operation when Op is "txn".
	Transaction *TransactionCommand `json:"transaction,omitempty"`
	// Split carries the new right-hand range when Op is "split". Key is the
	// split point: keys >= Key move to the new range.
	Split *SplitCommand `json:"split,omitempty"`
	// ReqID lets the proposing node match a committed entry back to the
	// waiting client request. It is opaque to the state machine.
	ReqID string `json:"req_id,omitempty"`
}

// SplitCommand names the range created by a split. Every replica applies the
// split at the same log index, so all of them create the same new group.
type SplitCommand struct {
	NewRangeID uint64 `json:"new_range_id"`
}

func marshalCommand(command Command) ([]byte, error) {
	return json.Marshal(command)
}

func unmarshalCommand(data []byte) (Command, error) {
	var command Command
	err := json.Unmarshal(data, &command)
	return command, err
}
