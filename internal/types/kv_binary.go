package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// Keep the profile magic for dispatch. The following binary version byte
// rejects old JSON and prevents relabeling an ordinary item as managed.
// Integers and field lengths are big endian. Every field is required.
type kvProfile byte

const (
	ordinaryItem   kvProfile = 0x80
	managedItem    kvProfile = 0x81
	kvBatchVersion byte      = 0x82
	kvNextItem     byte      = 0x83
	notifyVersion  byte      = 0x84
)

var errKVFrame = errors.New("invalid KV execution frame")

// A zero length denotes nil. For all non-nil blobs the length includes
// one extra unit, distinguishing an empty BLOB from SQL NULL.
func appendKVBlob(dst, blob []byte) []byte {
	if blob == nil {
		return binary.BigEndian.AppendUint32(dst, 0)
	}
	return append(binary.BigEndian.AppendUint32(dst, uint32(len(blob))+1), blob...)
}

type kvReader []byte

func (r *kvReader) blob(limit int) ([]byte, error) {
	if len(*r) < 4 {
		return nil, errKVFrame
	}
	n := binary.BigEndian.Uint32(*r)
	*r = (*r)[4:]
	if n == 0 {
		return nil, nil
	}
	n--
	if n > uint32(limit) || uint64(n) > uint64(len(*r)) {
		return nil, errKVFrame
	}
	data := (*r)[:n:n]
	*r = (*r)[n:]
	return data, nil
}

func (r *kvReader) required(limit int) (string, error) {
	data, err := r.blob(limit)
	if err != nil || len(data) == 0 {
		return "", errKVFrame
	}
	return string(data), nil
}

func (profile kvProfile) validate(c KVCommand) error {
	if profile == managedItem {
		return validateManagedKVOriginal(c)
	}
	// As before, ordinary operation semantics are checked by admission/apply,
	// not the structural codec. Its fingerprint requires UTF-8 text identities.
	if len(c.RequestID) == 0 || len(c.RequestID) > MaxRequestIDBytes || len(c.Operation) == 0 || len(c.Operation) > 64 || len(c.Key) == 0 || len(c.Key) > 1024 || c.TTLMS < 0 ||
		!utf8.ValidString(c.RequestID) || !utf8.ValidString(c.Operation) || !utf8.ValidString(c.Key) {
		return errKVFrame
	}
	return nil
}

const kvHeaderBytes = 26    // profile, expected-exists, TTL, observed, expires
const kvLengthBytes = 5 * 4 // request ID, operation, key, value, expected

func encodeKVItem(prefix []byte, c KVCommand, profile kvProfile) ([]byte, error) {
	if err := profile.validate(c); err != nil {
		return nil, err
	}
	size := kvHeaderBytes + kvLengthBytes + len(c.RequestID) + len(c.Operation) + len(c.Key)
	if len(c.Value) > MaxManagedKVExecutionBytes-size || len(c.Expected) > MaxManagedKVExecutionBytes-size-len(c.Value) {
		return nil, errKVFrame
	}
	dst := make([]byte, len(prefix), len(prefix)+size+len(c.Value)+len(c.Expected))
	copy(dst, prefix)
	var exists byte
	if c.ExpectedExists {
		exists = 1
	}
	dst = append(dst, byte(profile), exists)
	dst = binary.BigEndian.AppendUint64(dst, uint64(c.TTLMS))
	dst = binary.BigEndian.AppendUint64(dst, uint64(c.ObservedAtUnixMS))
	dst = binary.BigEndian.AppendUint64(dst, uint64(c.ExpiresAtUnixMS))
	dst = appendKVBlob(dst, []byte(c.RequestID))
	dst = appendKVBlob(dst, []byte(c.Operation))
	dst = appendKVBlob(dst, []byte(c.Key))
	dst = appendKVBlob(dst, c.Value)
	return appendKVBlob(dst, c.Expected), nil
}

// readItem borrows bounded blobs. Only materialized commands detach them;
// assembly validates frames without copying their payloads twice.
func (r *kvReader) readItem(profile kvProfile) (KVCommand, error) {
	raw := *r
	if len(raw) < kvHeaderBytes || raw[0] != byte(profile) || raw[1] > 1 {
		return KVCommand{}, errKVFrame
	}
	c := KVCommand{ExpectedExists: raw[1] == 1, TTLMS: int64(binary.BigEndian.Uint64(raw[2:10])), ObservedAtUnixMS: int64(binary.BigEndian.Uint64(raw[10:18])), ExpiresAtUnixMS: int64(binary.BigEndian.Uint64(raw[18:26]))}
	*r = raw[kvHeaderBytes:]
	var err error
	if c.RequestID, err = r.required(MaxRequestIDBytes); err != nil {
		return KVCommand{}, err
	}
	if c.Operation, err = r.required(64); err != nil {
		return KVCommand{}, err
	}
	if c.Key, err = r.required(1024); err != nil {
		return KVCommand{}, err
	}
	if c.Value, err = r.blob(MaxManagedKVExecutionBytes); err != nil {
		return KVCommand{}, err
	}
	if c.Expected, err = r.blob(MaxManagedKVExecutionBytes); err != nil {
		return KVCommand{}, err
	}
	if len(raw)-len(*r) > MaxManagedKVExecutionBytes {
		return KVCommand{}, errKVFrame
	}
	if err := profile.validate(c); err != nil {
		return KVCommand{}, err
	}
	return c, nil
}

func detachKV(c KVCommand) KVCommand {
	c.Value = bytes.Clone(c.Value)
	c.Expected = bytes.Clone(c.Expected)
	return c
}

func decodeKVItem(item []byte, profile kvProfile) (KVCommand, error) {
	r := kvReader(item)
	c, err := r.readItem(profile)
	if err != nil || len(r) != 0 {
		return KVCommand{}, errKVFrame
	}
	return detachKV(c), nil
}

func EncodeKVCommand(command KVCommand) ([]byte, error) {
	return encodeKVItem(kvCommandMagic, command, ordinaryItem)
}

func DecodeKVCommand(value []byte) (KVCommand, bool, error) {
	if !bytes.HasPrefix(value, kvCommandMagic) {
		return KVCommand{}, false, nil
	}
	c, err := decodeKVItem(value[len(kvCommandMagic):], ordinaryItem)
	return c, true, err
}

func EncodeKVBatchItem(command KVCommand) ([]byte, error) {
	return encodeKVItem(nil, command, ordinaryItem)
}

func AssembleKVBatch(items [][]byte) []byte {
	// The ordinary batcher measures the empty envelope. Invalid non-empty
	// input returns nil, which its dispatch path rejects before proposing.
	data, _ := assembleKVItems(items, ordinaryItem)
	return data
}

func DecodeKVBatch(value []byte) ([]KVCommand, bool, error) {
	return decodeKVItems(value, ordinaryItem)
}

func (profile kvProfile) batch() ([]byte, int) {
	if profile == managedItem {
		return managedKVBatchMagic, MaxManagedKVCommandsPerDecidedValue
	}
	return kvBatchMagic, MaxSQLCommandsPerDecidedValue
}

// Exactly seven envelope bytes and one separator between consecutive
// self-delimiting items, matching network.mutationBatcher's size accounting.
func assembleKVItems(items [][]byte, profile kvProfile) ([]byte, error) {
	magic, limit := profile.batch()
	if len(items) > limit {
		return nil, errKVFrame
	}
	size := len(magic) + 2 + max(0, len(items)-1)
	for _, item := range items {
		r := kvReader(item)
		if _, err := r.readItem(profile); err != nil || len(r) != 0 {
			return nil, errKVFrame
		}
		size += len(item)
	}
	out := make([]byte, len(magic), size)
	copy(out, magic)
	out = append(out, kvBatchVersion, byte(len(items)))
	for i, item := range items {
		if i > 0 {
			out = append(out, kvNextItem)
		}
		out = append(out, item...)
	}
	return out, nil
}

func decodeKVItems(value []byte, profile kvProfile) ([]KVCommand, bool, error) {
	magic, limit := profile.batch()
	if !bytes.HasPrefix(value, magic) {
		return nil, false, nil
	}
	raw := value[len(magic):]
	if len(raw) < 2 || raw[0] != kvBatchVersion {
		return nil, true, errKVFrame
	}
	count := int(raw[1])
	r := kvReader(raw[2:])
	if count == 0 || count > limit || len(r) < count*(kvHeaderBytes+kvLengthBytes) || len(r) > count*(MaxManagedKVExecutionBytes+1)-1 {
		return nil, true, errKVFrame
	}
	commands := make([]KVCommand, count)
	for i := range commands {
		if i > 0 {
			if len(r) == 0 || r[0] != kvNextItem {
				return nil, true, errKVFrame
			}
			r = r[1:]
		}
		c, err := r.readItem(profile)
		if err != nil {
			return nil, true, err
		}
		commands[i] = detachKV(c)
	}
	if len(r) != 0 {
		return nil, true, errKVFrame
	}
	return commands, true, nil
}
