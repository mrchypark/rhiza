package partition

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/s2"
)

const maxSnapshotBytes = 16 << 20
const snapshotType = "application/vnd.rhiza.partition-v1"

var errInvalidSnapshot = errors.New("invalid partition encoding")

func encode(s Snapshot) ([]byte, error) {
	return encodeRows(s, nil, maxSnapshotBytes)
}

func encodeRows(s Snapshot, starts []int, maxBytes int) ([]byte, error) {
	if len(s.Columns) == 0 || len(s.Columns) > 999 || len(s.Rows) > 1_000_000/len(s.Columns) {
		return nil, errInvalidSnapshot
	}
	p := slices.Index(s.Columns, "partition_id")
	if p < 0 || s.Partition == "" || s.SourceID == "" || s.Table == "" {
		return nil, errInvalidSnapshot
	}
	b := []byte("RHP1")
	push := func(p []byte) bool {
		if len(p) > maxBytes-len(b)-4 {
			return false
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
		return true
	}
	for _, x := range []string{s.SourceID, s.Partition, s.Table} {
		if !push([]byte(x)) {
			return nil, errInvalidSnapshot
		}
	}
	b = binary.BigEndian.AppendUint64(b, s.Slot)
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.Columns)))
	for _, x := range s.Columns {
		if !push([]byte(x)) {
			return nil, errInvalidSnapshot
		}
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.Rows)))
	for i, row := range s.Rows {
		if starts != nil {
			starts[i] = len(b)
		}
		if len(row) != len(s.Columns) || row[p] != s.Partition {
			return nil, errInvalidSnapshot
		}
		for _, x := range row {
			switch a := x.(type) {
			case nil:
				b = append(b, 0)
			case int64:
				b = binary.BigEndian.AppendUint64(append(b, 1), uint64(a))
			case float64:
				b = binary.BigEndian.AppendUint64(append(b, 2), math.Float64bits(a))
			case string:
				b = append(b, 3)
				if !push([]byte(a)) {
					return nil, errInvalidSnapshot
				}
			case []byte:
				b = append(b, 4)
				if !push(a) {
					return nil, errInvalidSnapshot
				}
			default:
				return nil, errInvalidSnapshot
			}
		}
	}
	if len(b) > maxBytes {
		return nil, errInvalidSnapshot
	}
	return b, nil
}

func decode(data []byte) (Snapshot, error) {
	return decodeRows(data, Limits{MaxBytes: maxSnapshotBytes, MaxRows: 1_000_000}, nil)
}

func decodeRows(data []byte, limits Limits, pages []int) (Snapshot, error) {
	var zero Snapshot
	if len(data) > limits.MaxBytes || !bytes.HasPrefix(data, []byte("RHP1")) {
		return zero, errInvalidSnapshot
	}
	r := bytes.NewBuffer(data[4:])
	bad := false
	take := func(n int) []byte {
		if n < 0 || n > r.Len() {
			bad = true
			return nil
		}
		return r.Next(n)
	}
	size := func() int {
		b := take(4)
		if bad {
			return 0
		}
		return int(binary.BigEndian.Uint32(b))
	}
	number := func() uint64 {
		b := take(8)
		if bad {
			return 0
		}
		return binary.BigEndian.Uint64(b)
	}
	field := func() string { return string(take(size())) }
	s := Snapshot{SourceID: field(), Partition: field(), Table: field(), Slot: number()}
	n := size()
	if bad || n <= 0 || n > 999 {
		return zero, errInvalidSnapshot
	}
	s.Columns = make([]string, n)
	for i := range s.Columns {
		s.Columns[i] = field()
	}
	count := size()
	if bad || count < 0 || count > limits.MaxRows || count > 1_000_000/n || count*n > r.Len() {
		return zero, errInvalidSnapshot
	}
	s.Rows = make([][]any, count)
	pageRows := 0
	for i := range s.Rows {
		if len(pages) != 0 {
			offset := len(data) - r.Len()
			if pages[0] == offset {
				pages = pages[1:]
				pageRows = 0
			}
			pageRows++
			if len(pages) == 0 || pages[0] < offset || pageRows > limits.PageRows {
				return zero, errInvalidSnapshot
			}
		}
		row := make([]any, n)
		for j := range row {
			tag, err := r.ReadByte()
			if err != nil {
				return zero, errInvalidSnapshot
			}
			switch tag {
			case 0:
			case 1:
				row[j] = int64(number())
			case 2:
				row[j] = math.Float64frombits(number())
			case 3:
				row[j] = field()
			case 4:
				row[j] = take(size())
			default:
				return zero, errInvalidSnapshot
			}
			if bad {
				return zero, errInvalidSnapshot
			}
		}
		s.Rows[i] = row
	}
	if r.Len() != 0 || len(pages) > 1 {
		return zero, errInvalidSnapshot
	}
	return s, nil
}

const blockCoding = "x-rhiza-s2"

// Probe disjoint regions before allocating a full encoding buffer for large
// bodies. A missed opportunity only changes wire size, never decoded bytes.
func worthEncoding(body []byte) bool {
	const sample = 4096
	if len(body) < 3*sample {
		return len(body) >= 1024
	}
	for _, start := range [...]int{0, (len(body) - sample) / 2, len(body) - sample} {
		if n := s2.EstimateBlockSize(body[start : start+sample]); n > 0 && n+64 < sample {
			return true
		}
	}
	return false
}

func adaptiveBlock(body []byte) ([]byte, string) {
	if worthEncoding(body) {
		block := s2.Encode(nil, body)
		if len(block)+64 < len(body) {
			return block, blockCoding
		}
	}
	return body, ""
}

func decodeBlock(block []byte) ([]byte, error) {
	n, err := s2.DecodedLen(block)
	if err != nil || n > maxSnapshotBytes || n <= len(block) {
		return nil, errInvalidSnapshot
	}
	body, err := s2.Decode(nil, block)
	if err != nil {
		return nil, errInvalidSnapshot
	}
	return body, nil
}

// SnapshotHandler binds one bearer token to one fixed source. Mount on a
// trusted HTTPS listener. The caller cannot supply a table or partition.
func SnapshotHandler(token string, source Source) http.Handler {
	var prior atomic.Pointer[baseline]
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/partition" || r.URL.RawQuery != "" || r.URL.ForceQuery {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if token == "" || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if source == nil {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		limits, paged, err := pageLimits(r.Context())
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if paged && !validPageHeaders(r.Header) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s, err := source(r.Context())
		if err != nil {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next, err := packLimited(s, limits, paged)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		base := r.Header.Get(baseHeader)
		nonce := r.Header.Get("X-Rhiza-Nonce")
		if paged {
			writePages(w, token, nonce, base, prior.Swap(next), next, limits)
			return
		}
		kind, body := snapshotType, next.body
		if prev := prior.Swap(next); prev != nil && base == prev.digest {
			if diff := delta(prev, next); diff != nil {
				kind, body = deltaType, diff
			}
		}
		w.Header().Set("Content-Type", kind)
		if values := r.Header.Values("Accept-Encoding"); len(values) == 1 && values[0] == blockCoding {
			var coding string
			body, coding = adaptiveBlock(body)
			if coding != "" {
				w.Header().Set("Content-Encoding", coding)
				kind += ";" + coding
			}
		}
		w.Header().Set("X-Rhiza-Nonce", nonce)
		w.Header().Set(digestHeader, next.digest)
		w.Header().Set(macHeader, signature(token, nonce, base, kind, next.digest, body))
		w.Write(body)
	})
}

// RemoteSource accepts an exact /partition endpoint. Use HTTPS in production;
// plaintext HTTP is for isolated tests only. The endpoint must be trusted.
func RemoteSource(endpoint, token string) (Source, error) {
	return remoteSource(endpoint, token, false)
}

func remoteSource(endpoint, token string, guarded bool) (Source, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || u.EscapedPath() != "/partition" || (u.Scheme != "https" && u.Scheme != "http") || token == "" || strings.ContainsAny(token, " \r\n\t") {
		return nil, errors.New("invalid partition endpoint or token")
	}
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var prior atomic.Pointer[baseline]
	if guarded {
		// A pooled connection can stay pinned to a sealed Service endpoint.
		client.Transport = &http.Transport{DisableKeepAlives: true}
	}
	return func(ctx context.Context) (Snapshot, error) {
		limits, paged, err := pageLimits(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return Snapshot{}, err
		}
		nonce := rand.Text()
		prev := prior.Load()
		if prev != nil {
			req.Header.Set(baseHeader, prev.digest)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept-Encoding", blockCoding)
		req.Header.Set("Cache-Control", "no-store, no-cache")
		req.Header.Set("X-Rhiza-Nonce", nonce)
		resp, err := client.Do(req)
		if err != nil {
			return Snapshot{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			if resp.StatusCode == http.StatusServiceUnavailable {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				client.CloseIdleConnections()
			}
			return Snapshot{}, fmt.Errorf("partition HTTP status %d", resp.StatusCode)
		}
		kind := resp.Header.Get("Content-Type")
		if paged {
			s, next, err := readPages(resp, token, nonce, req.Header.Get(baseHeader), prev, limits)
			if ctx.Err() != nil {
				return Snapshot{}, ctx.Err()
			}
			if err == nil {
				prior.Store(next)
			}
			return s, err
		}
		if (kind != snapshotType && kind != deltaType) || resp.Header.Get("X-Rhiza-Nonce") != nonce || resp.ContentLength > maxSnapshotBytes {
			return Snapshot{}, errInvalidSnapshot
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
		if err != nil {
			return Snapshot{}, err
		}
		digest := resp.Header.Get(digestHeader)
		signedKind := kind
		codings := resp.Header.Values("Content-Encoding")
		if len(codings) > 0 {
			if len(codings) != 1 || codings[0] != blockCoding {
				return Snapshot{}, errInvalidSnapshot
			}
			signedKind += ";" + blockCoding
		}
		mac := signature(token, nonce, req.Header.Get(baseHeader), signedKind, digest, body)
		if len(body) > maxSnapshotBytes || subtle.ConstantTimeCompare([]byte(mac), []byte(resp.Header.Get(macHeader))) != 1 {
			return Snapshot{}, errInvalidSnapshot
		}
		if len(codings) > 0 {
			body, err = decodeBlock(body)
			if err != nil {
				return Snapshot{}, err
			}
		}
		if kind == deltaType {
			body, err = expand(prev, body)
			if err != nil {
				return Snapshot{}, err
			}
		}
		if checksum(body) != digest {
			return Snapshot{}, errInvalidSnapshot
		}
		s, err := decode(body)
		if err != nil {
			return Snapshot{}, err
		}
		// BLOB cells returned by decode alias body. Keep a private baseline.
		prior.Store(&baseline{body: bytes.Clone(body), digest: digest})
		return s, nil
	}, nil
}
