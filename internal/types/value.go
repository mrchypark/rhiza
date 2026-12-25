package types

import (
	"crypto/sha256"
	"encoding/json"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

var sqlBatchMagic = []byte{'Q', 'B', 'A', 'T', byte(sqlpolicy.Version)}
var kvCommandMagic = []byte("QKVC\x00")
var kvBatchMagic = []byte("QKVB\x00")
var notifyCommandMagic = []byte("QNTF\x00")
var graphBatchMagic = []byte{'Q', 'G', 'R', 'B', byte(sqlpolicy.Version)}

const ReadBarrierNonceSize = quepaxa.ReadBarrierNonceSize
const MaxRequestIDBytes = 64
const DefaultIdempotencyWindowSlots = 65_536
const MaxSQLCommandsPerDecidedValue = 64

type MutationKind uint8

const (
	MutationSQL MutationKind = iota + 1
	MutationKV
	MutationNotify
	MutationGraph
)

type MutationStatus string

const (
	MutationCommitted MutationStatus = "committed"
	MutationRejected  MutationStatus = "rejected"

	MutationErrorCodeExecutionFailed     = "execution_failed"
	MutationErrorCodePreconditionFailed  = "precondition_failed"
	MutationErrorCodeResultRetentionFull = "result_retention_full"
	MutationErrorCodeResourceLimit       = "resource_limit"
)

// MutationReceipt is the bounded result retained for idempotent retries.
type MutationReceipt struct {
	Slot             uint64         `json:"slot"`
	Status           MutationStatus `json:"status"`
	ErrorCode        string         `json:"error_code,omitempty"`
	RowsAffected     int64          `json:"rows_affected,omitempty"`
	LastInsertID     int64          `json:"last_insert_id,omitempty"`
	Applied          bool           `json:"applied,omitempty"`
	RetryThroughSlot uint64         `json:"retry_through_slot"`
}

// SQLCommand is one submitter command inside a proposer batch.
type SQLCommand struct {
	RequestID string `json:"request_id"`
	SQL       string `json:"sql,omitempty"`
	Args      []any  `json:"args,omitempty"`
	// WantRows requests bounded rows from a replicated mutation.
	WantRows   bool           `json:"want_rows,omitempty"`
	RequireOne bool           `json:"require_one,omitempty"`
	Statements []SQLStatement `json:"statements,omitempty"`
	Migration  *SQLMigration  `json:"migration,omitempty"`
}

// SQLMigration marks an engine-owned, atomically applied migration command.
type SQLMigration struct {
	Version  int64  `json:"version"`
	Name     string `json:"name"`
	Checksum string `json:"checksum"`
}

// SQLStatement is one statement in a replicated client transaction.
type SQLStatement struct {
	SQL      string `json:"sql"`
	Args     []any  `json:"args,omitempty"`
	WantRows bool   `json:"want_rows,omitempty"`
	// ExpectedRowsAffected requires an exact count from a non-row-returning statement.
	ExpectedRowsAffected *int64 `json:"expected_rows_affected,omitempty"`
	// ExpectedReturnedRows requires an exact count from a WantRows statement.
	ExpectedReturnedRows *int64                  `json:"expected_returned_rows,omitempty"`
	OutputRefs           []SQLStatementOutputRef `json:"output_refs,omitempty"`
}

// SQLStatementOutputRef replaces a null positional argument with a column
// from the single row returned by an earlier statement in the transaction.
type SQLStatementOutputRef struct {
	ArgIndex       int    `json:"arg_index"`
	StatementIndex int    `json:"statement_index"`
	ColumnName     string `json:"column_name,omitempty"`
	ColumnIndex    *int   `json:"column_index,omitempty"`
}

// SQLStatementResult is the deterministic result returned by one statement.
type SQLStatementResult struct {
	RowsAffected int64    `json:"rows_affected,omitempty"`
	LastInsertID int64    `json:"last_insert_id,omitempty"`
	Columns      []string `json:"columns,omitempty"`
	Rows         [][]any  `json:"rows,omitempty"`
}

// SQLCommandResult is retained with the bounded MutationReceipt for retries.
type SQLCommandResult struct {
	Statements []SQLStatementResult `json:"statements"`
	Error      string               `json:"error,omitempty"`
}

// KVCommand is a replicated mutation of the typed key/value store.
type KVCommand struct {
	RequestID        string `json:"request_id"`
	Operation        string `json:"operation"`
	Key              string `json:"key"`
	Value            []byte `json:"value,omitempty"`
	Expected         []byte `json:"expected,omitempty"`
	ExpectedExists   bool   `json:"expected_exists,omitempty"`
	TTLMS            int64  `json:"ttl_ms,omitempty"`
	ExpiresAtUnixMS  int64  `json:"expires_at_unix_ms,omitempty"`
	ObservedAtUnixMS int64  `json:"observed_at_unix_ms,omitempty"`
}

type KVCommandResult struct {
	Applied bool `json:"applied"`
}

type NotifyCommand struct {
	RequestID string `json:"request_id"`
	Topic     string `json:"topic"`
	Payload   []byte `json:"payload"`
}

// GraphCommand is one idempotent, replicated Cypher mutation.
type GraphCommand struct {
	RequestID    string                     `json:"request_id"`
	Cypher       string                     `json:"cypher,omitempty"`
	Args         map[string]any             `json:"args,omitempty"`
	Events       []GraphStreamEvent         `json:"events,omitempty"`
	StreamOffset *GraphStreamOffsetMutation `json:"stream_offset,omitempty"`
	StreamTrim   *GraphStreamTrimMutation   `json:"stream_trim,omitempty"`
}

type GraphStreamOffsetMutation struct {
	Stream   string `json:"stream"`
	Consumer string `json:"consumer"`
	Sequence uint64 `json:"sequence"`
}

type GraphStreamTrimMutation struct {
	Stream          string `json:"stream"`
	ThroughSequence uint64 `json:"through_sequence"`
}

// GraphStreamEvent is published atomically with its GraphCommand.
type GraphStreamEvent struct {
	Stream  string `json:"stream"`
	Kind    string `json:"kind"`
	Payload any    `json:"payload"`
}

// GraphStreamRecord is one cursor-addressable LatticeDB stream record.
type GraphStreamRecord struct {
	Sequence uint64 `json:"sequence"`
	Kind     string `json:"kind"`
	Payload  any    `json:"payload"`
}

type GraphCommandResult struct {
	Columns      []string `json:"columns,omitempty"`
	Rows         [][]any  `json:"rows,omitempty"`
	Error        string   `json:"error,omitempty"`
	AppliedSlot  uint64   `json:"applied_slot,omitempty"`
	ConsensusTip uint64   `json:"consensus_tip,omitempty"`
}

const (
	GraphReachableDirectionOutgoing = "outgoing"
	GraphReachableDirectionIncoming = "incoming"
)

// GraphReachableRequest describes one bounded traversal. Matching nodes are
// both returned and expanded; the start node is never returned.
type GraphReachableRequest struct {
	StartLabel    string `json:"start_label"`
	StartProperty string `json:"start_property"`
	StartValue    any    `json:"start_value"`
	EdgeType      string `json:"edge_type"`
	// Direction is "outgoing" when empty, or "incoming".
	Direction      string         `json:"direction,omitempty"`
	NodeLabel      string         `json:"node_label,omitempty"`
	NodeFilters    map[string]any `json:"node_filters,omitempty"`
	ResultProperty string         `json:"result_property"`
	MaxDepth       uint32         `json:"max_depth"`
	MaxResults     uint           `json:"max_results"`
	// MaxScannedEdges counts fetched edges in the selected direction, including
	// duplicate targets and targets rejected by NodeLabel or NodeFilters.
	MaxScannedEdges uint `json:"max_scanned_edges"`
	// MaxBytes bounds the JSON encoding of Nodes.
	MaxBytes    uint   `json:"max_bytes"`
	Consistency string `json:"consistency,omitempty"`
	// RequireAppliedSlot requires an exact local materializer version.
	RequireAppliedSlot *uint64 `json:"require_applied_slot,omitempty"`
}

type GraphReachableNode struct {
	Value    any    `json:"value"`
	Distance uint32 `json:"distance"`
}

type GraphReachableResult struct {
	Nodes        []GraphReachableNode `json:"nodes"`
	StartFound   bool                 `json:"start_found"`
	ScannedEdges uint                 `json:"scanned_edges"`
	AppliedSlot  uint64               `json:"applied_slot"`
	ConsensusTip uint64               `json:"consensus_tip"`
}

const (
	GraphShortestPathDirectionOutgoing = "outgoing"
	GraphShortestPathDirectionIncoming = "incoming"
	GraphShortestPathDirectionBoth     = "both"
)

// GraphShortestPathRequest describes a bounded bidirectional BFS shortest-path
// search between two uniquely identified nodes in one pinned read snapshot.
type GraphShortestPathRequest struct {
	StartLabel    string   `json:"start_label"`
	StartProperty string   `json:"start_property"`
	StartValue    any      `json:"start_value"`
	EndLabel      string   `json:"end_label"`
	EndProperty   string   `json:"end_property"`
	EndValue      any      `json:"end_value"`
	EdgeTypes     []string `json:"edge_types,omitempty"`
	// Direction is "outgoing" when empty, "incoming", or "both".
	Direction      string `json:"direction,omitempty"`
	ResultProperty string `json:"result_property"`
	MaxHops        uint8  `json:"max_hops"`
	AllPaths       bool   `json:"all_paths,omitempty"`
	// MaxBytes bounds the JSON encoding of Paths.
	MaxBytes    uint   `json:"max_bytes"`
	Consistency string `json:"consistency,omitempty"`
	// RequireAppliedSlot requires an exact local materializer version.
	RequireAppliedSlot *uint64 `json:"require_applied_slot,omitempty"`
}

type GraphShortestPath struct {
	Values []any `json:"values"`
	Hops   uint8 `json:"hops"`
}

type GraphShortestPathResult struct {
	Paths        []GraphShortestPath `json:"paths"`
	StartFound   bool                `json:"start_found"`
	EndFound     bool                `json:"end_found"`
	AppliedSlot  uint64              `json:"applied_slot"`
	ConsensusTip uint64              `json:"consensus_tip"`
}

func BatchEncodedSize(magicBytes int, items [][]byte) int {
	size := magicBytes + 2
	for _, item := range items {
		size += len(item)
	}
	if len(items) > 1 {
		size += len(items) - 1
	}
	return size
}

func FingerprintBatchItem(domain string, item []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write(item)
	var fingerprint [32]byte
	copy(fingerprint[:], h.Sum(nil))
	return fingerprint
}

var sqlFingerprintPrefix = [12]byte{'r', 'h', 'i', 'z', 'a', '/', 's', 'q', 'l', 0, sqlItemTag, 0}

func fingerprintSQLBody(body []byte) [32]byte {
	h := sha256.New()
	h.Write(sqlFingerprintPrefix[:])
	h.Write(body)
	var fingerprint [32]byte
	h.Sum(fingerprint[:0])
	return fingerprint
}

func SQLFingerprint(command SQLCommand) ([32]byte, error) {
	command.RequestID = ""
	item, err := EncodeSQLBatchItem(command)
	if err != nil {
		return [32]byte{}, err
	}
	return FingerprintBatchItem("rhiza/sql", item), nil
}

func GraphFingerprint(command GraphCommand) ([32]byte, error) {
	command.RequestID = ""
	item, err := EncodeGraphBatchItem(command)
	if err != nil {
		return [32]byte{}, err
	}
	return FingerprintBatchItem("rhiza/graph", item), nil
}

func KVFingerprint(command KVCommand) ([32]byte, error) {
	command.RequestID = ""
	command.ExpiresAtUnixMS = 0
	command.ObservedAtUnixMS = 0
	item, err := json.Marshal(command)
	if err != nil {
		return [32]byte{}, err
	}
	return FingerprintBatchItem("rhiza/kv", item), nil
}

func NotifyFingerprint(command NotifyCommand) ([32]byte, error) {
	command.RequestID = ""
	item, err := json.Marshal(command)
	if err != nil {
		return [32]byte{}, err
	}
	return FingerprintBatchItem("rhiza/notify", item), nil
}

func EncodeLeaderSchedule(members []NodeID) ([]byte, error) {
	return quepaxa.EncodeLeaderSchedule(members)
}

func DecodeLeaderSchedule(value []byte) ([]NodeID, bool, error) {
	return quepaxa.DecodeLeaderSchedule(value)
}

func EncodeReadBarrier(nonce [ReadBarrierNonceSize]byte) []byte {
	return quepaxa.EncodeReadBarrier(nonce)
}

func DecodeReadBarrier(value []byte) (bool, error) {
	return quepaxa.DecodeReadBarrier(value)
}

func DecodeCheckpointSeal(value []byte) (quepaxa.CheckpointSeal, bool, error) {
	return quepaxa.DecodeCheckpointSeal(value)
}

func DecodeReconfiguration(value []byte) (bool, error) {
	return quepaxa.DecodeReconfiguration(value)
}

// Proposal is a value proposed for a slot.
type Proposal struct {
	// RequestID is the client's idempotency key.
	RequestID string

	// Payload contains the encoded commands (SQL, Graph, KV).
	Payload []byte
}

// SlotValue is a decided value bound to a specific slot.
type SlotValue = quepaxa.SlotValue

// DecidedValue is the durable value bound to a decided slot.
type DecidedValue = quepaxa.DecidedValue

// Receipt is a recorder's confirmation of a proposal.
type Receipt = quepaxa.Receipt

// ValidateExecutionPolicy rejects unsupported history before any engine changes.
func ValidateExecutionPolicy(value []byte) error {
	_, err := ValidateExecutionPolicyWithSQL(value)
	return err
}

// ValidateExecutionPolicyWithSQL returns the decoded commands for a valid SQL
// batch, or nil for other accepted history. It does not authorize execution.
func ValidateExecutionPolicyWithSQL(value []byte) ([]SQLCommand, error) {
	if commands, ok, err := DecodeSQLBatch(value); ok || err != nil {
		return commands, err
	}
	return nil, validateNonSQLExecutionPolicy(value)
}

func validateNonSQLExecutionPolicy(value []byte) error {
	if _, ok, err := DecodeGraphBatch(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeKVBatch(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeKVCommand(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeNotifyCommand(value); ok || err != nil {
		return err
	}
	if ok, err := DecodeReadBarrier(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeCheckpointSeal(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeLeaderSchedule(value); ok || err != nil {
		return err
	}
	if ok, err := DecodeReconfiguration(value); ok || err != nil {
		return err
	}
	return sqlpolicy.ErrIncompatible
}
