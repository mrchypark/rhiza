//go:build cgo

package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestKVMutationDispatch(t *testing.T) {
	handle := openConfig(t, rhiza.Config{Local: true, NodeID: "ffi-kv-dispatch", DataDir: t.TempDir()})
	for _, test := range []struct {
		operation string
		request   rhiza.KVMutationRequest
		found     bool
		value     string
	}{
		{"kv_put", rhiza.KVMutationRequest{RequestID: "put", Key: "key", Value: []byte("first")}, true, "first"},
		{"kv_cas", rhiza.KVMutationRequest{RequestID: "cas-miss", Key: "key", ExpectedExists: true, Expected: []byte("wrong"), Value: []byte("ignored")}, true, "first"},
		{"kv_cas", rhiza.KVMutationRequest{RequestID: "cas-match", Key: "key", ExpectedExists: true, Expected: []byte("first"), Value: []byte("second")}, true, "second"},
		{"kv_delete", rhiza.KVMutationRequest{RequestID: "delete", Key: "key"}, false, ""},
	} {
		t.Run(test.request.RequestID, func(t *testing.T) {
			requireData(t, call(t, handle, test.operation, test.request))
			var got struct {
				Found bool   `json:"found"`
				Value []byte `json:"value"`
			}
			if err := json.Unmarshal(requireData(t, call(t, handle, "kv_get", map[string]any{"key": "key"})), &got); err != nil {
				t.Fatal(err)
			}
			if got.Found != test.found || !bytes.Equal(got.Value, []byte(test.value)) {
				t.Fatalf("mutation route: found=%t value=%q, want found=%t value=%q", got.Found, got.Value, test.found, test.value)
			}
		})
	}
	for _, operation := range []string{"kv_put", "kv_delete", "kv_cas"} {
		t.Run(operation+"-unknown-field", func(t *testing.T) {
			input, err := json.Marshal(map[string]any{"operation": operation, "request": map[string]any{"request_id": "invalid", "key": "key", "unknown": true}})
			if err != nil {
				t.Fatal(err)
			}
			if code := responseErrorCode(t, goCall(handle, input, 0)); code != "invalid_request" {
				t.Fatalf("strict decode code=%q", code)
			}
		})
	}
}
