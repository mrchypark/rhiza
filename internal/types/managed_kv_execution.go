package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const MaxManagedKVExecutionBytes = MaxManagedKVOriginalBytes + 128
const MaxManagedKVCommandsPerDecidedValue = 64

var managedKVCommandMagic = []byte("QKVC\x01")
var managedKVBatchMagic = []byte("QKVB\x01")

// ManagedKVExecutionSizeBound validates the original intent and conservatively
// bounds its single-item QKVB1 execution, including first-submit timestamps.
// It is a NEW-pending preflight, not full admission or an exact current-time
// size. Never submit its synthetic metadata, or use this check to discard an
// existing unknown pending write during load or resolution.
func ManagedKVExecutionSizeBound(command KVCommand) (int, error) {
	// Work on the value copy only. The actual encoder owns/validates all seven
	// original fields and retains raw identity bytes and nil/empty blobs.
	command.ObservedAtUnixMS = math.MaxInt64
	command.ExpiresAtUnixMS = 0
	if command.TTLMS > 0 {
		command.ExpiresAtUnixMS = math.MaxInt64
	}
	item, err := EncodeManagedKVBatchItem(command)
	if err != nil {
		return 0, err
	}
	size := len(managedKVBatchMagic) + 2 + len(item)
	if size > quepaxa.MaxReplicatedValueBytes {
		return size, errors.New("managed KV execution exceeds replicated value limit")
	}
	return size, nil
}

// EncodeManagedKVBatchItem validates original intent but retains execution times.
func EncodeManagedKVBatchItem(command KVCommand) ([]byte, error) {
	return encodeKVItem(nil, command, managedItem)
}

func EncodeManagedKVCommand(command KVCommand) ([]byte, error) {
	return encodeKVItem(managedKVCommandMagic, command, managedItem)
}

func decodeManagedKVExecution(raw []byte) (KVCommand, error) {
	return decodeKVItem(raw, managedItem)
}

func DecodeManagedKVCommand(value []byte) (KVCommand, bool, error) {
	if !bytes.HasPrefix(value, managedKVCommandMagic) {
		return KVCommand{}, false, nil
	}
	c, err := decodeManagedKVExecution(value[len(managedKVCommandMagic):])
	return c, true, err
}

func AssembleManagedKVBatch(items [][]byte) ([]byte, error) {
	if len(items) == 0 {
		return nil, errKVFrame
	}
	return assembleKVItems(items, managedItem)
}

func DecodeManagedKVBatch(value []byte) ([]KVCommand, bool, error) {
	return decodeKVItems(value, managedItem)
}

// ManagedKVFingerprint hashes lossless intent in a separate domain. Only this
// projection equates nil and empty blobs; execution preserves both exactly.
func ManagedKVFingerprint(command KVCommand) ([32]byte, error) {
	if err := validateManagedKVOriginal(command); err != nil {
		return [32]byte{}, err
	}
	wire := managedKVOriginalWire(command)
	wire.RequestID = nil
	if len(wire.Value) == 0 {
		wire.Value = nil
	}
	if len(wire.Expected) == 0 {
		wire.Expected = nil
	}
	item, err := json.Marshal(wire)
	if err != nil {
		return [32]byte{}, err
	}
	return FingerprintBatchItem("rhiza/managed-kv/v1", item), nil
}

// ValidateManagedKVExecutionPolicy is the explicit mixed-profile allowlist.
// SQL semantics remain unchanged; legacy KV, Graph and Notify are not admitted.
// The execution limit is the consensus limit, not the codec's parsing ceiling.
func ValidateManagedKVExecutionPolicy(value []byte) error {
	if len(value) == 0 || len(value) > quepaxa.MaxReplicatedValueBytes {
		return sqlpolicy.ErrIncompatible
	}
	if _, ok, err := DecodeSQLBatch(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeManagedKVCommand(value); ok || err != nil {
		return err
	}
	if _, ok, err := DecodeManagedKVBatch(value); ok || err != nil {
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
