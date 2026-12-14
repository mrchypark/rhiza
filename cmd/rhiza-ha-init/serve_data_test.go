package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

func dataPost[T any](t *testing.T, s *httptest.Server, route string, body any) T {
	t.Helper()
	code, raw := managedHTTPPost(t, s, route, body)
	var out T
	if code != 200 || json.Unmarshal(raw, &out) != nil {
		t.Fatalf("%s status=%d response=%s", route, code, raw)
	}
	return out
}

func verifyHTTPReceipt(t *testing.T, s *httptest.Server, kind, id string, ack types.MutationReceipt) {
	t.Helper()
	if ack.Slot == 0 || ack.Status != types.MutationCommitted {
		t.Fatalf("mutation %s: %+v", id, ack)
	}
	selector := network.RequestStatusRequest{Kind: kind, RequestID: id}
	status := dataPost[network.RequestStatusResponse](t, s, "/request/status", selector)
	if status.Receipt == nil || *status.Receipt != ack {
		t.Fatalf("status mismatch: %+v", status)
	}
	recovered := dataPost[types.MutationReceipt](t, s, "/request/recover", selector)
	if recovered != ack {
		t.Fatalf("recovery changed receipt: %+v", recovered)
	}
}

func TestManagedHTTPKV(t *testing.T) {
	_, _, s, _, _ := managedHTTPQuorum(t)
	v := []byte{0, 255, 128}
	ack := dataPost[types.MutationReceipt](t, s, "/kv/put", network.KVMutationRequest{RequestID: "put", Key: "k", Value: v})
	verifyHTTPReceipt(t, s, "kv", "put", ack)
	read := func() network.KVGetResponse {
		return dataPost[network.KVGetResponse](t, s, "/kv/get", map[string]string{"key": "k", "consistency": "linearizable"})
	}
	if got := read(); !got.Found || !bytes.Equal(got.Value, v) {
		t.Fatal("binary read mismatch")
	}
	cas := dataPost[types.MutationReceipt](t, s, "/kv/cas", network.KVMutationRequest{RequestID: "cas", Key: "k", ExpectedExists: true, Expected: v, Value: []byte("new")})
	if !cas.Applied || string(read().Value) != "new" {
		t.Fatal("cas not applied")
	}
	miss := dataPost[map[string]json.RawMessage](t, s, "/kv/cas", network.KVMutationRequest{RequestID: "miss", Key: "k", ExpectedExists: true, Expected: v, Value: []byte("wrong")})
	if _, ok := miss["applied"]; ok || string(read().Value) != "new" {
		t.Fatalf("CAS mismatch: %s", miss["applied"])
	}
	del := dataPost[types.MutationReceipt](t, s, "/kv/delete", network.KVMutationRequest{RequestID: "del", Key: "k"})
	if !del.Applied || read().Found {
		t.Fatal("delete not applied")
	}
	if code, _ := managedHTTPPost(t, s, "/graph/execute", types.GraphCommand{RequestID: "disabled", Cypher: "CREATE (:Item)"}); code != 503 {
		t.Fatalf("non-graph protocol: %d", code)
	}
	if code, raw := managedHTTPPost(t, s, "/request/recover", network.RequestStatusRequest{Kind: "kv", RequestID: "missing"}); code != 503 || string(raw) != "operation unavailable\n" {
		t.Fatalf("missing request: %d %s", code, raw)
	}
}

func TestManagedHTTPGraph(t *testing.T) {
	_, _, s, _, _ := managedHTTPQuorumProtocol(t, sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol)
	cmd := types.GraphCommand{RequestID: "node", Cypher: "CREATE (:Item {key:'a'})", Events: []types.GraphStreamEvent{{Stream: "events", Kind: "added", Payload: "a"}}}
	ack := dataPost[types.MutationReceipt](t, s, "/graph/execute", cmd)
	verifyHTTPReceipt(t, s, "graph", "node", ack)
	const large = "9007199254740993"
	write := types.GraphCommand{RequestID: "large", Cypher: "CREATE (:Big {n:$n})", Args: map[string]any{"n": json.Number(large)}, Events: []types.GraphStreamEvent{{Stream: "numbers", Kind: "add", Payload: json.Number(large)}}}
	if got := dataPost[types.MutationReceipt](t, s, "/graph/execute", write); got.Status != types.MutationCommitted {
		t.Fatalf("large integer: %+v", got)
	}
	numbers := dataPost[struct{ Rows [][]json.Number }](t, s, "/graph/query", network.GraphQueryRequest{Cypher: "MATCH (n:Big) RETURN n.n", Consistency: "linearizable"})
	records := dataPost[struct {
		Records []struct{ Payload json.Number }
	}](t, s, "/graph/streams/read", network.GraphStreamReadRequest{Stream: "numbers", Consistency: "linearizable"})
	if len(numbers.Rows) != 1 || len(numbers.Rows[0]) != 1 || numbers.Rows[0][0] != large || len(records.Records) != 1 || records.Records[0].Payload != large {
		t.Fatalf("integer roundtrip: %+v %+v", numbers, records)
	}
	rows := dataPost[types.GraphCommandResult](t, s, "/graph/query", network.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n.key", Consistency: "linearizable"})
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != "a" {
		t.Fatalf("readback: %+v", rows)
	}
	for _, command := range []types.GraphCommand{
		{RequestID: "second", Cypher: "CREATE (:Item {key:'b'})"},
		{RequestID: "edge", Cypher: "MATCH (a:Item {key:'a'}), (b:Item {key:'b'}) CREATE (a)-[:REL]->(b)"},
	} {
		if result := dataPost[types.MutationReceipt](t, s, "/graph/execute", command); result.Status != types.MutationCommitted {
			t.Fatalf("create graph: %+v", result)
		}
	}
	traversal := types.GraphReachableRequest{StartLabel: "Item", StartProperty: "key", StartValue: "a", EdgeType: "REL", NodeLabel: "Item", ResultProperty: "key", MaxDepth: 2, MaxResults: 10, MaxScannedEdges: 10, MaxBytes: 1024, Consistency: "linearizable"}
	reached := dataPost[types.GraphReachableResult](t, s, "/graph/reachable", traversal)
	if !reached.StartFound || len(reached.Nodes) != 1 || reached.Nodes[0].Value != "b" || reached.Nodes[0].Distance != 1 {
		t.Fatalf("unindexed traversal: %+v", reached)
	}
	edges := dataPost[types.GraphCommandResult](t, s, "/graph/query", network.GraphQueryRequest{Cypher: "MATCH (a:Item)-[:REL]->(b:Item) RETURN b.key", Consistency: "linearizable"})
	if len(edges.Rows) != 1 || len(edges.Rows[0]) != 1 || edges.Rows[0][0] != "b" {
		t.Fatalf("unexpected edges: %+v", edges)
	}
	changes := dataPost[network.GraphStreamReadResponse](t, s, "/graph/changes", network.GraphStreamReadRequest{Consistency: "linearizable"})
	if changes.AppliedSlot < ack.Slot {
		t.Fatal("changes behind mutation")
	}
	stream := network.GraphStreamReadRequest{Stream: "events", Consistency: "linearizable"}
	events := dataPost[network.GraphStreamReadResponse](t, s, "/graph/streams/read", stream)
	if len(events.Records) != 1 || events.Records[0].Payload != "a" {
		t.Fatalf("events %+v", events)
	}
	seq := events.Records[0].Sequence
	offset := network.GraphStreamOffsetRequest{Stream: "events", Consumer: "c", RequestID: "set", Sequence: seq}
	code, raw := managedHTTPRequest(t, s, http.MethodPut, "/graph/streams/offset", offset)
	var receipt types.MutationReceipt
	if code != 200 || json.Unmarshal(raw, &receipt) != nil || receipt.Status != types.MutationCommitted {
		t.Fatalf("offset write: %d %s", code, raw)
	}
	got := dataPost[network.GraphStreamOffsetResponse](t, s, "/graph/streams/offset", network.GraphStreamOffsetRequest{Stream: "events", Consumer: "c", Consistency: "linearizable"})
	if !got.Found || got.Sequence != seq {
		t.Fatal("offset mismatch")
	}
	trim := dataPost[types.MutationReceipt](t, s, "/graph/streams/trim", network.GraphStreamTrimRequest{Stream: "events", RequestID: "trim", ThroughSequence: seq})
	if trim.Status != types.MutationCommitted || len(dataPost[network.GraphStreamReadResponse](t, s, "/graph/streams/read", stream).Records) != 0 {
		t.Fatal("trim failed")
	}
}

func TestManagedHTTPReachableTwoHops(t *testing.T) {
	const protocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	commands := []types.GraphCommand{
		{RequestID: "g-1", Cypher: "CREATE (:Item {n:9})"},
		{RequestID: "g-root", Cypher: "CREATE (:Item {n:8})"},
		{RequestID: "g-edge1", Cypher: "MATCH (a:Item {n:8}), (b:Item {n:9}) CREATE (a)-[:REL]->(b)"},
		{RequestID: "g-2", Cypher: "CREATE (:Item {n:10})"},
		{RequestID: "g-edge2", Cypher: "MATCH (a:Item {n:9}), (b:Item {n:10}) CREATE (a)-[:REL]->(b)"},
	}
	check := func(t *testing.T, s *httptest.Server, slot uint64, hops int) {
		t.Helper()
		for _, direction := range []string{"", "incoming"} {
			req := types.GraphReachableRequest{StartLabel: "Item", StartProperty: "n", StartValue: 8, EdgeType: "REL", NodeLabel: "Item", ResultProperty: "n", MaxDepth: 2, MaxResults: 10, MaxScannedEdges: 10, MaxBytes: 1024, Consistency: "linearizable", Direction: direction}
			got := dataPost[types.GraphReachableResult](t, s, "/graph/reachable", req)
			want := hops
			if direction == "incoming" {
				want = 0
			}
			if !got.StartFound || got.AppliedSlot < slot || len(got.Nodes) != want || int(got.ScannedEdges) != want {
				t.Fatalf("traversal %+v", got)
			}
			for i, n := range got.Nodes {
				if n.Value != float64(9+i) || int(n.Distance) != i+1 {
					t.Fatalf("unexpected hop %+v", n)
				}
			}
		}
	}
	t.Run("live", func(t *testing.T) {
		_, _, s, _, _ := managedHTTPQuorumProtocol(t, protocol)
		dataPost[types.MutationReceipt](t, s, "/kv/put", network.KVMutationRequest{RequestID: "kv-1", Key: "k", Value: []byte{1, 2}})
		for i, cmd := range commands {
			if i == 3 {
				ack := dataPost[types.MutationReceipt](t, s, "/kv/cas", network.KVMutationRequest{RequestID: "kv-2", Key: "k", ExpectedExists: true, Expected: []byte{1, 2}, Value: []byte{3}})
				if !ack.Applied {
					t.Fatal("CAS failed")
				}
			}
			ack := dataPost[types.MutationReceipt](t, s, "/graph/execute", cmd)
			if !ack.Applied || ack.Status != types.MutationCommitted {
				t.Fatalf("%s: %+v", cmd.RequestID, ack)
			}
			if i >= 2 {
				check(t, s, ack.Slot, i/2)
			}
		}
	})
	// Isolate the native SQLite/graph pair installation from consensus. The
	// cut binding here is a fixture, not generation authority or an ACK.
	t.Run("installed-pair", func(t *testing.T) {
		ctx := t.Context()
		source, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		apply := func(m *materializer.Materializer, i int) {
			data, err := types.EncodeManagedGraphExecution(commands[i])
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ctx, uint64(i+1), data); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 3 {
			apply(source, i)
		}
		files, tip, cleanup, err := source.CheckpointFilesAt(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		for i, f := range files {
			data, err := os.ReadFile(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			files[i].ExpectedLength = uint64(len(data))
			files[i].ExpectedSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
		}
		history, err := source.ManagedGraphHistory(ctx)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256([]byte(t.Name()))
		cut := materializer.ManagedGraphInstallCut{BindingHash: h, WALBindingHash: h, ConfigID: 1, CheckpointSlot: tip, CheckpointRoot: h, CheckpointStateHash: h, CheckpointPrefixHash: h, CertifiedTip: tip, CertifiedPrefixHash: h, ExpectedGraphHistory: history, IdempotencyWindow: 1024}
		m, err := materializer.OpenManagedGraphFromVerifiedPair(ctx, filepath.Join(t.TempDir(), "sqlite.db"), 1, materializer.ManagedGraphInstall{ApplicationProtocol: protocol, Cut: cut, Files: files})
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		s := httptest.NewServer(managedData("graph", func(ctx context.Context, r types.GraphReachableRequest) (types.GraphReachableResult, error) {
			result, err := m.GraphReachable(ctx, r)
			if err != nil {
				t.Errorf("restored traversal: %v", err)
			}
			return result, err
		}))
		defer s.Close()
		check(t, s, 3, 1)
		apply(m, 3)
		check(t, s, 4, 1) // Three Item nodes, but still a single edge.
		apply(m, 4)
		check(t, s, 5, 2)
	})
}

func TestManagedHTTPGraphNumbers(t *testing.T) {
	const n = "9007199254740993"
	command := types.GraphCommand{RequestID: "large", Cypher: "CREATE (:Item {n:$n})", Args: map[string]any{"n": json.Number(n)}, Events: []types.GraphStreamEvent{{Stream: "events", Kind: "add", Payload: json.Number(n)}}}
	body, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	h := managedData("graph", func(_ context.Context, got types.GraphCommand) (any, error) {
		if got.Args["n"] != json.Number(n) || got.Events[0].Payload != json.Number(n) {
			t.Errorf("lost precision: %+v", got)
		}
		return math.NaN(), nil
	})
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest("POST", "/graph/execute", bytes.NewReader(body)))
	if w.Code != 503 || w.Body.String() != "operation unavailable\n" {
		t.Fatalf("marshal failure: %d %s", w.Code, w.Body.String())
	}
}

func TestManagedHTTPDataBoundary(t *testing.T) {
	h, err := managedHandler(&managedsql.Host{}, "secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, body string }{
		{"/kv/put", "{\"key\":\"x\",\"value\":\"!\"}"},
		{"/kv/put", "{\"request_id\":\"\xff\"}"},
		{"/kv/get", "null"},
		{"/graph/query", "{\"args\":{\"a\":{\"x\":1,\"x\":2}}}"},
		{"/graph/query", "{\"args\":{\"a\":\"\\ud800\"}}"},
		{"/graph/query", strings.Repeat(" ", network.MaxRequestBodyBytes) + "{}"},
		{"/request/recover", "{\"kind\":\"kv\",\"request_id\":\"x\",\"sql\":\"bad\"}"},
		{"/request/status", "{\"kind\":\"kv\",\"kind\":\"sql\",\"request_id\":\"x\"}"},
		{"/request/recover", "{}"},
		{"/request/recover", "{} {}"},
	} {
		for auth, want := range map[string]int{"": 401, "Bearer secret": 400} {
			req := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", auth)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != want {
				t.Errorf("%s got %d want %d", tc.path, w.Code, want)
			}
		}
	}
}
