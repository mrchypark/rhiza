package network

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

func TestKVHTTPMutationOwnership(t *testing.T) {
	for _, managed := range []bool{false, true} {
		for _, value := range [][]byte{nil, {}, {1}, make([]byte, 1, 4096)} {
			borrowed := admittedKVValue(value, managed, false)
			owned := admittedKVValue(value, managed, true)
			wantNil := value == nil || (!managed && len(value) == 0)
			if (borrowed == nil) != wantNil || (owned == nil) != wantNil || !bytes.Equal(value, owned) || !bytes.Equal(value, borrowed) {
				t.Fatalf("changed normalization: managed=%t value=%#v", managed, value)
			}
			if len(value) > 0 && (&borrowed[0] == &value[0] || (&owned[0] == &value[0]) != (cap(value) == 1)) {
				t.Fatalf("unexpected ownership: managed=%t cap=%d", managed, cap(value))
			}
		}
	}
}

func TestKVHTTPPutReplay(t *testing.T) {
	for _, policy := range []sqlpolicy.MaterializationPolicy{7, 8} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			s, _, core := managedKVRealServer(t, policy)
			for i, value := range [][]byte{nil, {}, {0, 255}, make([]byte, 64<<10), make([]byte, 128<<10)} {
				id := fmt.Sprint("put-", i)
				expected := value[:0]
				body, err := json.Marshal(map[string]any{"request_id": id, "key": id, "value": value, "expected": expected})
				if err != nil {
					t.Fatal(err)
				}
				w := httptest.NewRecorder()
				before := core.Tip()
				s.handleKVPut(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)))
				req := KVMutationRequest{RequestID: id, Key: id, Value: value, Expected: expected}
				// The replicated limit includes the envelope, not just the value.
				if len(value) == 128<<10 {
					_, err := s.KVPut(t.Context(), req)
					if w.Code != 400 || !errors.Is(err, ErrInvalidRequest) || core.Tip() != before {
						t.Fatalf("oversized put: HTTP %d, public %v", w.Code, err)
					}
					continue
				}
				if w.Code != 200 {
					t.Fatalf("put %s: %d %s", id, w.Code, w.Body)
				}
				tip := core.Tip()
				replay, err := s.KVPut(t.Context(), req)
				var original KVMutationResponse
				if err != nil || json.Unmarshal(w.Body.Bytes(), &original) != nil || original != replay || core.Tip() != tip {
					t.Fatalf("replay %s: %v", id, err)
				}
				req.Value = []byte("changed")
				if _, err := s.KVPut(t.Context(), req); !errors.Is(err, ErrRequestConflict) || core.Tip() != tip {
					t.Fatalf("conflict: %v", err)
				}
			}
		})
	}
}

type kvStripeContext struct {
	context.Context
	onWait func()
}

func (c *kvStripeContext) Done() <-chan struct{} {
	if f := c.onWait; f != nil {
		c.onWait = nil
		f()
	}
	return c.Context.Done()
}

func TestKVHTTPPutAdmission(t *testing.T) {
	s, _, core := managedKVRealServer(t, 8)
	req := KVMutationRequest{RequestID: "public", Key: "key", Value: []byte("abc")}
	// lockRequest evaluates Done after detaching the caller's bytes.
	ctx := &kvStripeContext{Context: t.Context(), onWait: func() { req.Value[0] = 'x' }}
	if _, err := s.KVPut(ctx, req); err != nil {
		t.Fatal(err)
	}
	got, err := s.KVGet(t.Context(), KVGetRequest{Key: req.Key})
	if err != nil || string(got.Value) != "abc" || string(req.Value) != "xbc" {
		t.Fatalf("public buffer retained: %v %v", got, err)
	}
	tip := core.Tip()
	req.RequestID = "blocked"
	unlock, err := s.lockRequest(t.Context(), req.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	base, cancel := context.WithCancel(t.Context())
	defer cancel()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(&kvStripeContext{Context: base, onWait: cancel}, http.MethodPost, "/", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.handleKVPut(w, r)
	unlock()
	if base.Err() == nil || w.Code == 200 || core.Tip() != tip || s.mutationAdmission != (mutationAdmission{}) {
		t.Fatalf("canceled put: %d %+v", w.Code, s.mutationAdmission)
	}
	for _, raw := range [][]byte{append(body, '{'), append([]byte("{\"unknown\":1,"), body[1:]...)} {
		w := httptest.NewRecorder()
		s.handleKVPut(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw)))
		if w.Code != 400 || core.Tip() != tip {
			t.Fatalf("invalid put: %d", w.Code)
		}
	}
}

// Measures decode and value normalization only, before replicated frame limits.
func BenchmarkKVHTTPMutationOwnership(b *testing.B) {
	for _, size := range []int{32, 64 << 10, 128 << 10} {
		body, err := json.Marshal(KVMutationRequest{RequestID: "id", Key: "k", Value: make([]byte, size)})
		if err != nil {
			b.Fatal(err)
		}
		for _, mode := range []string{"borrowed", "owned"} {
			b.Run(fmt.Sprintf("%d/%s", size, mode), func(b *testing.B) {
				owned := mode == "owned"
				b.ReportAllocs()
				b.SetBytes(int64(size))
				for b.Loop() {
					var req KVMutationRequest
					r := &http.Request{Body: io.NopCloser(bytes.NewReader(body))}
					if err := decodeJSON(nil, r, &req); err != nil {
						b.Fatal(err)
					}
					value := admittedKVValue(req.Value, false, owned)
					if len(value) != size || (&value[0] == &req.Value[0]) != owned {
						b.Fatal("wrong ownership")
					}
				}
			})
		}
	}
}
