package partition

import (
	"bytes"
	"context"
	"encoding/binary"
	pseudorand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/quick"
)

func TestEncodingProbe(t *testing.T) {
	noise := make([]byte, 128<<10)
	stream := pseudorand.NewChaCha8([32]byte{})
	stream.Read(noise)
	if worthEncoding(noise) {
		t.Fatal("incompressible body passed probe")
	}
	wire, coding := adaptiveBlock(noise)
	if coding != "" || &wire[0] != &noise[0] {
		t.Fatal("expected original raw buffer")
	}
	for _, start := range []int{0, len(noise)/2 - 2048, len(noise) - 4096} {
		mixed := bytes.Clone(noise)
		clear(mixed[start : start+4096])
		if !worthEncoding(mixed) {
			t.Fatal("missed compressible sample", start)
		}
	}
}

func TestAdaptiveBlock(t *testing.T) {
	noise := make([]byte, 8192)
	stream := pseudorand.NewChaCha8([32]byte{1})
	stream.Read(noise)
	for _, raw := range [][]byte{noise, make([]byte, 1023)} {
		if got, c := adaptiveBlock(raw); c != "" || !bytes.Equal(got, raw) {
			t.Fatal("unexpected compression")
		}
	}
	block, c := adaptiveBlock(make([]byte, 8192))
	if c != blockCoding {
		t.Fatal("missing coding")
	}
	for _, bad := range [][]byte{nil, {255}, binary.AppendUvarint(nil, maxSnapshotBytes+1), block[:len(block)-1]} {
		if _, err := decodeBlock(bad); err == nil {
			t.Fatal("accepted malformed block")
		}
	}
}

func TestBlockNegotiation(t *testing.T) {
	h := SnapshotHandler("secret", func(context.Context) (Snapshot, error) { return manyRows(1), nil })
	for _, accept := range []string{"", "gzip", blockCoding + ";q=0"} {
		r := httptest.NewRequest(http.MethodGet, "/partition", nil)
		r.Header.Set("Authorization", "Bearer secret")
		if accept != "" {
			r.Header.Set("Accept-Encoding", accept)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || w.Header().Get("Content-Encoding") != "" || !bytes.HasPrefix(w.Body.Bytes(), []byte("RHP1")) {
			t.Fatal(accept)
		}
	}
}

func TestCompressedDelta(t *testing.T) {
	var calls atomic.Uint64
	second := manyRows(2)
	second.Rows[42][2] = make([]byte, 8192)
	h := SnapshotHandler("secret", func(context.Context) (Snapshot, error) {
		if calls.Add(1) == 1 {
			return manyRows(1), nil
		}
		return second, nil
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
		if w.Header().Get("Content-Encoding") != blockCoding || (calls.Load() == 2 && w.Header().Get("Content-Type") != deltaType) {
			t.Error("expected negotiated compressed snapshot then delta")
		}
	}))
	defer srv.Close()
	remote, err := RemoteSource(srv.URL+"/partition", "secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []Snapshot{manyRows(1), second} {
		got, err := remote(t.Context())
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatal("roundtrip", err)
		}
	}
}

func BenchmarkPartitionWire(b *testing.B) {
	base, err := pack(manyRows(1))
	if err != nil {
		b.Fatal(err)
	}
	changed := manyRows(2)
	changed.Rows[42][2] = make([]byte, 8192)
	next, err := pack(changed)
	if err != nil {
		b.Fatal(err)
	}
	noise := make([]byte, len(next.body))
	stream := pseudorand.NewChaCha8([32]byte{2})
	stream.Read(noise)
	for name, raw := range map[string][]byte{"snapshot": next.body, "delta": delta(base, next), "noise": noise} {
		if len(raw) == 0 {
			b.Fatal(name)
		}
		for _, mode := range []string{"raw", "adaptive"} {
			b.Run(name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(raw)))
				var wireBytes int
				for b.Loop() {
					body, coding := raw, ""
					if mode == "adaptive" {
						body, coding = adaptiveBlock(raw)
					}
					wireBytes = len(body)
					mac := signature("secret", "nonce", base.digest, name+coding, next.digest, body)
					if mac != signature("secret", "nonce", base.digest, name+coding, next.digest, body) {
						b.Fatal("MAC")
					}
					if coding != "" {
						decoded, err := decodeBlock(body)
						if err != nil || !bytes.Equal(decoded, raw) {
							b.Fatal("roundtrip", err)
						}
					}
				}
				b.ReportMetric(float64(wireBytes), "wire-B/op")
			})
		}
	}
}

func TestAdaptiveBlockRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(raw []byte) bool {
		if len(raw) > 64<<10 {
			raw = raw[:64<<10]
		}
		body, coding := adaptiveBlock(raw)
		if coding == "" {
			return bytes.Equal(body, raw)
		}
		if coding != blockCoding {
			return false
		}
		decoded, err := decodeBlock(body)
		return err == nil && bytes.Equal(decoded, raw)
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func FuzzDecodeBlock(f *testing.F) {
	block, _ := adaptiveBlock(make([]byte, 8192))
	f.Add([]byte(nil))
	f.Add([]byte{255})
	f.Add(binary.AppendUvarint(nil, maxSnapshotBytes+1))
	f.Add(block)
	f.Add(block[:len(block)-1])
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := decodeBlock(data)
		if err != nil {
			return
		}
		if len(decoded) > maxSnapshotBytes {
			t.Fatalf("decoded length %d exceeds maxSnapshotBytes %d", len(decoded), maxSnapshotBytes)
		}
	})
}
