// Package queryapi defines the SQL read contract shared by the network
// server and the lightweight partition learner without importing a transport.
package queryapi

import "errors"

var (
	ErrNotReady       = errors.New("node is not ready")
	ErrInvalidRequest = errors.New("invalid request")
)

type QueryRequest struct {
	SQL         string `json:"sql"`
	Args        []any  `json:"args,omitempty"`
	Consistency string `json:"consistency,omitempty"`
}

type QueryResponse struct {
	Columns      []string        `json:"columns"`
	Rows         [][]interface{} `json:"rows"`
	AppliedSlot  uint64          `json:"applied_slot"`
	ConsensusTip uint64          `json:"consensus_tip"`
}
