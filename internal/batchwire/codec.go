// Package batchwire encodes the experimental strong SQL batch endpoint.
// Counts, lengths, indexes and slots are minimal unsigned varints; signed
// integers use binary.Varint. Strings are length-prefixed UTF-8, blobs raw
// length-prefixed bytes. Reals preserve finite IEEE-754 bits, little endian.
package batchwire

import (
	"encoding/binary"
	"errors"
	"math"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/materializer"
)

const ContentType = "application/vnd.rhiza.sql-batch.v1+binary"
const requestMagic = "RBQ1"
const responseMagic = "RBS1"

var errInvalid = errors.New("invalid or over-budget SQL batch frame")

const (
	nullTag byte = iota
	falseTag
	trueTag
	intTag
	realTag
	textTag
	blobTag
)

func appendCount(dst []byte, n int) []byte { return binary.AppendUvarint(dst, uint64(n)) }

func appendString(dst []byte, s string) []byte {
	return append(appendCount(dst, len(s)), s...)
}

func appendUnsigned(dst []byte, n uint64) ([]byte, error) {
	if n > math.MaxInt64 {
		return nil, errInvalid
	}
	return binary.AppendVarint(append(dst, intTag), int64(n)), nil
}

// The caller checks the variable-size budget before copying payload bytes.
func appendCell(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, nullTag), nil
	case bool:
		if v {
			return append(dst, trueTag), nil
		}
		return append(dst, falseTag), nil
	case int:
		return binary.AppendVarint(append(dst, intTag), int64(v)), nil
	case int8:
		return binary.AppendVarint(append(dst, intTag), int64(v)), nil
	case int16:
		return binary.AppendVarint(append(dst, intTag), int64(v)), nil
	case int32:
		return binary.AppendVarint(append(dst, intTag), int64(v)), nil
	case int64:
		return binary.AppendVarint(append(dst, intTag), v), nil
	case uint:
		return appendUnsigned(dst, uint64(v))
	case uint8:
		return appendUnsigned(dst, uint64(v))
	case uint16:
		return appendUnsigned(dst, uint64(v))
	case uint32:
		return appendUnsigned(dst, uint64(v))
	case uint64:
		return appendUnsigned(dst, v)
	case float32:
		return appendCell(dst, float64(v))
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, errInvalid
		}
		return binary.LittleEndian.AppendUint64(append(dst, realTag), math.Float64bits(v)), nil
	case string:
		if !utf8.ValidString(v) {
			return nil, errInvalid
		}
		return appendString(append(dst, textTag), v), nil
	case []byte:
		return append(appendCount(append(dst, blobTag), len(v)), v...), nil
	default:
		return nil, errInvalid
	}
}

type decoder struct{ rest []byte }

func start(data []byte, magic string) (*decoder, error) {
	if len(data) > materializer.ExperimentalBatchWireBytes || len(data) < len(magic) || string(data[:len(magic)]) != magic {
		return nil, errInvalid
	}
	return &decoder{data[len(magic):]}, nil
}

func (d *decoder) number() (uint64, error) {
	n, k := binary.Uvarint(d.rest)
	if k <= 0 || k > 1 && d.rest[k-1] == 0 {
		return 0, errInvalid
	}
	d.rest = d.rest[k:]
	return n, nil
}

// Each counted entry occupies at least one byte, even for a null or "".
func (d *decoder) count(limit int) (int, error) {
	n, err := d.number()
	if err != nil || limit < 0 || n > uint64(limit) || n > uint64(len(d.rest)) {
		return 0, errInvalid
	}
	return int(n), nil
}

func (d *decoder) payload(limit int) ([]byte, error) {
	n, err := d.count(limit)
	if err != nil {
		return nil, err
	}
	v := d.rest[:n:n]
	d.rest = d.rest[n:]
	return v, nil
}

func (d *decoder) text(limit int) (string, error) {
	v, err := d.payload(limit)
	if err != nil || !utf8.Valid(v) {
		return "", errInvalid
	}
	return string(v), nil
}

// Blob slices borrow the frame until the complete request has been validated.
// For responses the caller copies them before returning.
func (d *decoder) cell(limit int) (any, error) {
	if len(d.rest) == 0 {
		return nil, errInvalid
	}
	tag := d.rest[0]
	d.rest = d.rest[1:]
	switch tag {
	case nullTag:
		return nil, nil
	case trueTag:
		return true, nil
	case falseTag:
		return false, nil
	case intTag:
		n, k := binary.Varint(d.rest)
		if k <= 0 || k > 1 && d.rest[k-1] == 0 {
			return nil, errInvalid
		}
		d.rest = d.rest[k:]
		return n, nil
	case realTag:
		if len(d.rest) < 8 {
			return nil, errInvalid
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(d.rest))
		d.rest = d.rest[8:]
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, errInvalid
		}
		return v, nil
	case textTag:
		return d.text(min(limit, materializer.MaxCellBytes))
	case blobTag:
		return d.payload(min(limit, materializer.MaxCellBytes))
	default:
		return nil, errInvalid
	}
}

func payloadSize(v any) int {
	switch x := v.(type) {
	case string:
		return len(x)
	case []byte:
		return len(x)
	default:
		return 0
	}
}
