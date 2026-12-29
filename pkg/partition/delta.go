package partition

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
)

const (
	deltaType           = "application/vnd.rhiza.partition-delta-v1"
	baseHeader          = "X-Rhiza-Base"
	digestHeader        = "X-Rhiza-Digest"
	macHeader           = "X-Rhiza-MAC"
	copyFlag     uint32 = 1 << 31
)

// Each endpoint retains only its latest complete wire image. A missed base
// (including after a restart) needs neither a log nor a second source read.
type baseline struct {
	body   []byte
	digest string
	// Only the sender indexes rows. Never retain the caller's mutable slices.
	starts                   []int
	source, partition, table string
	columns                  []string
	slot                     uint64
	rows                     int
}

func checksum(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func signature(token, nonce, base, kind, digest string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(token))
	fmt.Fprintf(mac, "partition-v1\n%s\n%s\n%s\n%s\n", nonce, base, kind, digest)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func pack(s Snapshot) (*baseline, error) {
	return packLimited(s, Limits{MaxRows: 1_000_000, MaxBytes: maxSnapshotBytes}, false)
}

func packLimited(s Snapshot, limits Limits, paged bool) (*baseline, error) {
	if len(s.Rows) > limits.MaxRows {
		return nil, errInvalidSnapshot
	}
	var starts []int
	// Bound the row index (and the temporary lookup table) independent of
	// the payload limit. Larger tables are still available by full transfer.
	if len(s.Rows) > 0 && (paged || len(s.Rows) <= 65536) {
		starts = make([]int, len(s.Rows))
	}
	body, err := encodeRows(s, starts, limits.MaxBytes)
	if err != nil {
		return nil, err
	}
	return &baseline{body: body, digest: checksum(body), starts: starts, source: s.SourceID, partition: s.Partition, table: s.Table, columns: slices.Clone(s.Columns), slot: s.Slot, rows: len(s.Rows)}, nil
}

func (b *baseline) row(i int) []byte {
	end := len(b.body)
	if i+1 < len(b.starts) {
		end = b.starts[i+1]
	}
	return b.body[b.starts[i]:end]
}

// A delta starts with the exact base digest. Each run is a length followed
// by literal bytes, or (high bit set) a byte offset into that immutable base.
// Copy whole matching rows, not keys: duplicates and arbitrary order are legal.
func delta(prev, next *baseline) []byte {
	if len(prev.starts) > 65536 || len(next.starts) > 65536 {
		return nil
	}
	return indexedDelta(prev, next, nil)
}

func indexedDelta(prev, next *baseline, index map[string]int) []byte {
	if prev.source != next.source || prev.partition != next.partition || prev.table != next.table ||
		!slices.Equal(prev.columns, next.columns) || next.slot < prev.slot ||
		len(prev.starts) == 0 || len(next.starts) == 0 {
		return nil
	}
	if index == nil {
		index = indexRows(prev)
	}
	out := []byte(prev.digest)
	literal := func(b []byte) {
		if len(b) > 0 {
			out = binary.BigEndian.AppendUint32(out, uint32(len(b)))
			out = append(out, b...)
		}
	}
	start := 0
	for i := 0; i < len(next.starts); {
		j, match := index[string(next.row(i))]
		if !match {
			i++
			continue
		}
		literal(next.body[start:next.starts[i]])
		from, length := prev.starts[j], 0
		for i < len(next.starts) && j < len(prev.starts) && bytes.Equal(next.row(i), prev.row(j)) {
			length += len(next.row(i))
			i++
			j++
		}
		out = binary.BigEndian.AppendUint32(out, copyFlag|uint32(length))
		out = binary.BigEndian.AppendUint32(out, uint32(from))
		start = len(next.body)
		if i < len(next.starts) {
			start = next.starts[i]
		}
		if len(out) >= len(next.body) {
			return nil
		}
	}
	literal(next.body[start:])
	if len(out) >= len(next.body) {
		return nil
	}
	return out
}

func expand(prev *baseline, b []byte) ([]byte, error) {
	return expandLimited(prev, b, maxSnapshotBytes)
}

func expandLimited(prev *baseline, b []byte, maxBytes int) ([]byte, error) {
	if prev == nil || len(prev.digest) != sha256.Size*2 || !bytes.HasPrefix(b, []byte(prev.digest)) || len(b) > maxBytes {
		return nil, errInvalidSnapshot
	}
	b = b[len(prev.digest):]
	var result []byte
	for len(b) >= 4 {
		tag := binary.BigEndian.Uint32(b)
		b = b[4:]
		n := int(tag &^ copyFlag)
		if n == 0 || n > maxBytes-len(result) {
			return nil, errInvalidSnapshot
		}
		if tag&copyFlag != 0 {
			if len(b) < 4 {
				return nil, errInvalidSnapshot
			}
			start := int(binary.BigEndian.Uint32(b))
			b = b[4:]
			if start < 0 || start > len(prev.body)-n {
				return nil, errInvalidSnapshot
			}
			result = append(result, prev.body[start:start+n]...)
		} else {
			if len(b) < n {
				return nil, errInvalidSnapshot
			}
			result = append(result, b[:n]...)
			b = b[n:]
		}
	}
	if len(b) != 0 || len(result) == 0 {
		return nil, errInvalidSnapshot
	}
	return result, nil
}
