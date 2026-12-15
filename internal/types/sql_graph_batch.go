package types

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

var errCommandWire = errors.New("invalid binary SQL or graph command")

// The zero format byte cannot begin a legacy JSON array. A one-byte count
// and a zero between self-delimiting items preserve the mutation batcher's
// envelope and incremental size accounting (also for assemble(nil)).
func assembleCommandBatch(magic []byte, items [][]byte) []byte {
	if len(items) > MaxSQLCommandsPerDecidedValue {
		return append(bytes.Clone(magic), 0, 0)
	}
	dst := make([]byte, 0, BatchEncodedSize(len(magic), items))
	dst = append(dst, magic...)
	dst = append(dst, 0, byte(len(items)))
	for i, item := range items {
		if i != 0 {
			dst = append(dst, 0)
		}
		dst = append(dst, item...)
	}
	return dst
}

func encodeCommandBatch[T any](magic []byte, commands []T, encode func(T) ([]byte, error)) ([]byte, error) {
	if len(commands) == 0 || len(commands) > MaxSQLCommandsPerDecidedValue {
		return nil, errCommandWire
	}
	items := make([][]byte, len(commands))
	for i, c := range commands {
		item, err := encode(c)
		if err != nil {
			return nil, err
		}
		items[i] = item
	}
	return assembleCommandBatch(magic, items), nil
}

func decodeCommandBatch[T any](magic, value []byte, decode func(*commandReader) T) ([]T, bool, error) {
	if !bytes.HasPrefix(value, magic[:4]) {
		return nil, false, nil
	}
	if !bytes.HasPrefix(value, magic) || len(value) < len(magic)+2 || value[len(magic)] != 0 {
		return nil, true, sqlpolicy.ErrIncompatible
	}
	r := commandReader{data: value[len(magic)+1:]}
	n := int(r.byte())
	if n < 1 || n > MaxSQLCommandsPerDecidedValue || n > len(r.data) {
		return nil, true, errCommandWire
	}
	out := make([]T, n)
	for i := range out {
		if i != 0 && r.byte() != 0 {
			return nil, true, errCommandWire
		}
		out[i] = decode(&r)
		if r.err != nil {
			return nil, true, r.err
		}
	}
	if len(r.data) != 0 {
		return nil, true, errCommandWire
	}
	return out, true, nil
}

type commandWriter struct {
	data  []byte
	err   error
	nodes int
}

func (w *commandWriter) byte(b byte)     { w.data = append(w.data, b) }
func (w *commandWriter) number(n uint64) { w.data = binary.AppendUvarint(w.data, n) }
func (w *commandWriter) integer(n int64) { w.data = binary.AppendVarint(w.data, n) }
func (w *commandWriter) text(s string)   { w.number(uint64(len(s))); w.data = append(w.data, s...) }
func (w *commandWriter) flag(v bool) {
	if v {
		w.byte(1)
	} else {
		w.byte(0)
	}
}
func (w *commandWriter) count(n, limit int) bool {
	if w.err != nil || n > limit {
		w.err = errCommandWire
		return false
	}
	w.number(uint64(n))
	return true
}

type commandReader struct {
	data  []byte
	err   error
	nodes int
}

func (r *commandReader) byte() byte {
	if len(r.data) == 0 || r.err != nil {
		r.err = errCommandWire
		return 0
	}
	b := r.data[0]
	r.data = r.data[1:]
	return b
}
func (r *commandReader) flag() bool {
	b := r.byte()
	if b > 1 {
		r.err = errCommandWire
	}
	return b == 1
}
func (r *commandReader) number() uint64 {
	if r.err != nil {
		return 0
	}
	n, k := binary.Uvarint(r.data)
	if k <= 0 || k > 1 && r.data[k-1] == 0 {
		r.err = errCommandWire
		return 0
	}
	r.data = r.data[k:]
	return n
}
func (r *commandReader) integer() int64 {
	n := r.number()
	v := int64(n >> 1)
	if n&1 != 0 {
		return ^v
	}
	return v
}
func (r *commandReader) index() int {
	v := r.integer()
	if int64(int(v)) != v {
		r.err = errCommandWire
		return 0
	}
	return int(v)
}
func (r *commandReader) count(limit, minBytes int) int {
	n := r.number()
	if n > uint64(limit) || n > uint64(len(r.data)/minBytes) {
		r.err = errCommandWire
		return 0
	}
	return int(n)
}
func (r *commandReader) raw() []byte {
	n := r.count(len(r.data), 1)
	b := r.data[:n]
	r.data = r.data[n:]
	return b
}
func (r *commandReader) text() string { return string(r.raw()) }
