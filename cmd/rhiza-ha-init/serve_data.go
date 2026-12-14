package main

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"net/http"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// All calls go through the managed Host, never the underlying private node.
func registerManagedData(mux *http.ServeMux, host *managedsql.Host) {
	mux.HandleFunc("POST /kv/get", managedData("kv", func(ctx context.Context, req struct {
		Key         string `json:"key"`
		Consistency string `json:"consistency"`
	}) (network.KVGetResponse, error) {
		return host.KVGet(ctx, network.KVGetRequest(req))
	}))
	for _, op := range []string{"put", "cas", "delete"} {
		mux.HandleFunc("POST /kv/"+op, managedData("kv", func(ctx context.Context, req network.KVMutationRequest) (network.KVMutationResponse, error) {
			return host.KVMutate(ctx, op, req)
		}))
	}
	mux.HandleFunc("POST /graph/execute", managedData("graph", host.GraphExecute))
	mux.HandleFunc("POST /graph/query", managedData("graph", host.GraphQuery))
	mux.HandleFunc("POST /graph/reachable", managedData("graph", host.GraphReachable))
	mux.HandleFunc("POST /graph/changes", managedData("graph", host.GraphChanges))
	mux.HandleFunc("POST /graph/streams/read", managedData("graph", host.GraphStreamRead))
	mux.HandleFunc("POST /graph/streams/offset", managedData("graph", host.GraphStreamOffset))
	mux.HandleFunc("PUT /graph/streams/offset", managedData("graph", host.SetGraphStreamOffset))
	mux.HandleFunc("POST /graph/streams/trim", managedData("graph", host.TrimGraphStream))

	mux.HandleFunc("POST /request/status", managedData("request-status", host.RequestStatus))
	mux.HandleFunc("POST /request/recover", managedData("request-recover", func(ctx context.Context, selector network.RequestStatusRequest) (any, error) {
		result, err := host.RecoverRequest(ctx, selector)
		if err != nil {
			return nil, err
		}
		if result.Kind != selector.Kind || string(result.RequestID) != selector.RequestID {
			return nil, network.ErrCommitUnknown
		}
		// Return exactly the original operation's result, not a second envelope.
		switch result.Kind {
		case "sql":
			if result.SQL != nil {
				return result.SQL, nil
			}
		case "kv":
			if result.KV != nil {
				return result.KV, nil
			}
		case "graph":
			if result.Graph != nil {
				return result.Graph, nil
			}
		}
		return nil, network.ErrCommitUnknown
	}))
}

// Match the node decoder's UseNumber semantics for dynamic Graph arguments
// and stream payloads without relaxing strict name and Unicode validation.
var managedNumbers = jsonv2.WithUnmarshalers(jsonv2.UnmarshalFunc(func(raw []byte, v *any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d.Decode(v)
}))

func managedData[In, Out any](operation string, call func(context.Context, In) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req *In
		// Reject duplicate fields and malformed Unicode before an ID or key
		// can be silently replaced by the JSON decoder.
		body := http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes)
		if err := jsonv2.UnmarshalRead(body, &req, managedNumbers, jsonv2.RejectUnknownMembers(true)); err != nil || req == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if selector, ok := any(req).(*network.RequestStatusRequest); ok {
			if selector.RequestID == "" || (selector.Kind != "sql" && selector.Kind != "kv" && selector.Kind != "graph") {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
		}
		result, err := call(r.Context(), *req)
		if err != nil {
			managedOperationUnavailable(w, operation, err)
			return
		}
		payload, err := json.Marshal(result)
		if err != nil {
			managedOperationUnavailable(w, operation, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(append(payload, '\n'))
	}
}
