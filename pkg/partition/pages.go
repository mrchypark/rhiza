package partition

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/klauspost/compress/s2"
)

// Limits bounds an entire canonical snapshot and its uncompressed pages.
// Zero values default to 1M rows (subject to the 1M-cell bound), 16 MiB,
// 4096 rows per page and 16 MiB per page. Rows never span pages.
type Limits struct{ MaxRows, MaxBytes, PageRows, PageBytes int }

type limitsKey struct{}

// WithLimits opts into framed snapshots. Configure both the handler request
// context (in trusted middleware) and the receiving Source context. No HTTP
// request field can raise the server's limits. The entire snapshot is still
// materialized; paging does not create independent SQL reads.
func WithLimits(ctx context.Context, limits Limits) context.Context {
	return context.WithValue(ctx, limitsKey{}, limits)
}

func pageLimits(ctx context.Context) (Limits, bool, error) {
	l, ok := ctx.Value(limitsKey{}).(Limits)
	if l.MaxRows == 0 {
		l.MaxRows = 1_000_000
	}
	if l.MaxBytes == 0 {
		l.MaxBytes = maxSnapshotBytes
	}
	if l.PageRows == 0 {
		l.PageRows = min(l.MaxRows, 4096)
	}
	if l.PageBytes == 0 {
		l.PageBytes = min(l.MaxBytes, maxSnapshotBytes)
	}
	if l.MaxBytes < 1 || l.MaxBytes > 64<<20 || l.MaxRows < 1 || l.MaxRows > 1_000_000 ||
		l.PageBytes < 1 || l.PageBytes > maxSnapshotBytes || l.PageRows < 1 || l.PageRows > 1_000_000 {
		return Limits{}, false, errInvalidSnapshot
	}
	return l, ok, nil
}

// These request fields are signed once per page. Bound them before doing
// any source work, including the feed's long poll.
func validPageHeaders(h http.Header) bool {
	nonce := h.Get("X-Rhiza-Nonce")
	if len(h.Values("X-Rhiza-Nonce")) != 1 || len(nonce) == 0 || len(nonce) > 64 {
		return false
	}
	if values := h.Values(baseHeader); len(values) != 0 {
		if len(values) != 1 || len(values[0]) != 64 {
			return false
		}
		_, err := hex.DecodeString(values[0])
		return err == nil
	}
	return true
}

func indexRows(b *baseline) map[string]int {
	index := make(map[string]int, len(b.starts))
	for i := range b.starts {
		index[string(b.row(i))] = i
	}
	return index
}

const (
	pagesType = "application/vnd.rhiza.partition-pages-v1"
	pageLast  = 1
	pageDelta = 2
	pageS2    = 4
)

// The fixed header carries flags and payload length. The MAC also binds
// position, terminal flag, request, prior image and final canonical digest.
func pageMAC(key, nonce, base, digest string, pos int, flags byte, payload []byte) string {
	return signature(key, nonce, base, fmt.Sprintf("%s;%d;%d", pagesType, pos, flags), digest, payload)
}

func writePages(w http.ResponseWriter, key, nonce, base string, prev, next *baseline, l Limits) {
	if len(next.body) > l.MaxBytes || next.rows > l.MaxRows {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	// A legacy cache entry may omit its large row index. Rebuild it from
	// the same bytes, never from a second (potentially newer) source read.
	if len(next.starts) != next.rows {
		s, err := decodeRows(next.body, l, nil)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		next, err = packLimited(s, l, true)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
	}
	var index map[string]int
	if prev != nil && base == prev.digest && len(prev.starts) <= 65536 {
		index = indexRows(prev)
	}
	w.Header().Set("Content-Type", pagesType)
	w.Header().Set("X-Rhiza-Nonce", nonce)
	w.Header().Set(digestHeader, next.digest)
	w.Header().Set(slotHeader, fmt.Sprint(next.slot))
	w.Header().Set("ETag", "\""+next.digest+"\"")
	end := len(next.body)
	if len(next.starts) > 0 {
		end = next.starts[0]
	}
	for pos, first, start := 0, 0, 0; start < len(next.body); pos++ {
		last := first
		for last < len(next.starts) && last-first < l.PageRows {
			candidate := len(next.body)
			if last+1 < len(next.starts) {
				candidate = next.starts[last+1]
			}
			if candidate-start > l.PageBytes {
				break
			}
			end = candidate
			last++
		}
		if end <= start || end-start > l.PageBytes {
			if pos == 0 {
				w.WriteHeader(http.StatusInternalServerError)
			}
			return
		}
		chunk := *next
		chunk.body = next.body[start:end]
		flags := byte(0)
		if end == len(next.body) {
			flags |= pageLast
		}
		payload := chunk.body
		if index != nil && last > first {
			chunk.starts = make([]int, last-first)
			for i := range chunk.starts {
				chunk.starts[i] = next.starts[first+i] - start
			}
			if diff := indexedDelta(prev, &chunk, index); diff != nil {
				flags |= pageDelta
				payload = diff
			}
		}
		wire, coding := adaptiveBlock(payload)
		if coding != "" {
			flags |= pageS2
		}
		header := binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(wire)))
		header = append(header, pageMAC(key, nonce, base, next.digest, pos, flags, wire)...)
		if _, err := w.Write(header); err != nil {
			return
		}
		if _, err := w.Write(wire); err != nil {
			return
		}
		start, first = end, last
	}
}

func pageReadError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errInvalidSnapshot
}

func readPages(resp *http.Response, key, nonce, base string, prev *baseline, l Limits) (Snapshot, *baseline, error) {
	var zero Snapshot
	digest := resp.Header.Get(digestHeader)
	if resp.Header.Get("Content-Type") != pagesType || resp.Header.Get("X-Rhiza-Nonce") != nonce || len(resp.Header.Values("Content-Encoding")) != 0 || len(digest) != 64 {
		return zero, nil, errInvalidSnapshot
	}
	var body []byte
	var ends []int
	for pos := 0; pos <= l.MaxRows; pos++ {
		var header [69]byte
		if _, err := io.ReadFull(resp.Body, header[:]); err != nil {
			return zero, nil, pageReadError(err)
		}
		flags := header[0]
		n := int(binary.BigEndian.Uint32(header[1:5]))
		bound := min(l.PageBytes, l.MaxBytes-len(body))
		if flags&^(pageLast|pageDelta|pageS2) != 0 || n <= 0 || n > bound {
			return zero, nil, errInvalidSnapshot
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(resp.Body, buf); err != nil {
			return zero, nil, pageReadError(err)
		}
		expected := pageMAC(key, nonce, base, digest, pos, flags, buf)
		if subtle.ConstantTimeCompare(header[5:], []byte(expected)) != 1 {
			return zero, nil, errInvalidSnapshot
		}
		if flags&pageS2 != 0 {
			size, err := s2.DecodedLen(buf)
			if err != nil || size > bound {
				return zero, nil, errInvalidSnapshot
			}
			buf, err = decodeBlock(buf)
			if err != nil {
				return zero, nil, err
			}
		}
		if flags&pageDelta != 0 {
			var err error
			buf, err = expandLimited(prev, buf, bound)
			if err != nil {
				return zero, nil, err
			}
		}
		body = append(body, buf...)
		ends = append(ends, len(body))
		if flags&pageLast != 0 {
			if _, err := io.ReadFull(resp.Body, header[:1]); err != io.EOF {
				return zero, nil, pageReadError(err)
			}
			if checksum(body) != digest {
				return zero, nil, errInvalidSnapshot
			}
			s, err := decodeRows(body, l, ends)
			if err != nil {
				return zero, nil, err
			}
			return s, &baseline{body: bytes.Clone(body), digest: digest, slot: s.Slot, rows: len(s.Rows)}, nil
		}
	}
	return zero, nil, errInvalidSnapshot
}
