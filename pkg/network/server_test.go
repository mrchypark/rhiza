package network

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type unavailableTransport struct{}

type flushSignalWriter struct {
	header  http.Header
	flushed chan struct{}
	once    sync.Once
}

func (w *flushSignalWriter) Header() http.Header             { return w.header }
func (*flushSignalWriter) Write(payload []byte) (int, error) { return len(payload), nil }
func (*flushSignalWriter) WriteHeader(int)                   {}
func (w *flushSignalWriter) Flush()                          { w.once.Do(func() { close(w.flushed) }) }

func checkNotifyStreamHeaders(header http.Header) error {
	for name, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"X-Accel-Buffering": "no",
	} {
		if got := header.Get(name); got != want {
			return fmt.Errorf("successful stream %s=%q, want %q", name, got, want)
		}
	}
	return nil
}

func (unavailableTransport) SendRecord(context.Context, quepaxa.NodeID, quepaxa.RecordRequest) (quepaxa.Summary, error) {
	return quepaxa.Summary{}, errors.New("unavailable")
}

func (unavailableTransport) SendDecision(context.Context, quepaxa.Decision) error {
	return errors.New("unavailable")
}

func (unavailableTransport) ReadTip(context.Context, quepaxa.NodeID) (quepaxa.Slot, error) {
	return 0, errors.New("unavailable")
}
func (unavailableTransport) StageValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash, []byte) error {
	return errors.New("unavailable")
}
func (unavailableTransport) FetchValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash) ([]byte, error) {
	return nil, errors.New("unavailable")
}

type retryLearnerTransport struct {
	sendCalls int
	sendErr   error
}

func (t *retryLearnerTransport) SendRecord(_ context.Context, to quepaxa.NodeID, request quepaxa.RecordRequest) (quepaxa.Summary, error) {
	proposal := request.Proposal
	return quepaxa.Summary{RecorderID: to, Step: request.Step, FirstCurrent: &proposal}, nil
}
func (t *retryLearnerTransport) SendDecision(context.Context, quepaxa.Decision) error {
	t.sendCalls++
	return t.sendErr
}
func (*retryLearnerTransport) ReadTip(context.Context, quepaxa.NodeID) (quepaxa.Slot, error) {
	return 0, nil
}
func (*retryLearnerTransport) StageValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash, []byte) error {
	return nil
}
func (*retryLearnerTransport) FetchValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash) ([]byte, error) {
	return nil, errors.New("value unavailable")
}

func mustCore(t testing.TB, nodeID quepaxa.NodeID, members []quepaxa.Member, wal *qlog.WAL, transport quepaxa.Transport) *quepaxa.Core {
	t.Helper()
	if wal == nil {
		var err error
		wal, err = qlog.Open(t.TempDir() + "/qlog")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
	}
	if len(members) > 1 && transport == nil {
		transport = unavailableTransport{}
	}
	core, err := quepaxa.New(quepaxa.Config{
		NodeID: nodeID, Cluster: quepaxa.Cluster{Members: members}, WAL: wal, Transport: transport,
	})
	if err != nil {
		t.Fatal(err)
	}
	return core
}

// testMember builds a member whose published key matches the private token a
// test process would run with. Membership itself never carries the token.
func testMember(clusterID types.ClusterID, id quepaxa.NodeID, token string) quepaxa.Member {
	return quepaxa.Member{ID: id, PublicKey: quepaxa.PublicKey(PeerPublicKey(clusterID, id, token))}
}

// adminTransport builds a non-voting client that authenticates only the
// read-only sync path with the cluster admin token.
func adminTransport(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, adminToken string) *Transport {
	transport := NewTransport(clusterID, localID, config, "")
	transport.adminToken = adminToken
	return transport
}

func TestLocalProposerAppliesAlreadyDecidedValue(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "schema", SQL: "CREATE TABLE applied (id INTEGER)"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(context.Background(), value); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil)
	if _, err := server.proposeLocal(context.Background(), value); err != nil {
		t.Fatal(err)
	}
	if material.Tip() != 1 {
		t.Fatalf("material tip=%d, want 1", material.Tip())
	}
}

func TestExecuteRetryResolvesCommitUnknownAfterLearnerFailure(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}
	transport := &retryLearnerTransport{sendErr: errors.New("learners unavailable")}
	core := mustCore(t, "n1", members, nil, transport)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	req := ExecuteRequest{RequestID: "schema-retry", SQL: "CREATE TABLE retried (id INTEGER)"}
	if _, err := server.Execute(context.Background(), req); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("first proposal error=%v, want commit unknown", err)
	} else {
		var unknown *CommitUnknownError
		if !errors.As(err, &unknown) || unknown.Slot != 1 || unknown.RequestID != req.RequestID {
			t.Fatalf("commit unknown detail=%#v", unknown)
		}
	}
	transport.sendErr = nil
	response, err := server.Execute(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if response.Slot != 1 || transport.sendCalls != 2 || material.Tip() != 1 {
		t.Fatalf("slot=%d SendDecision calls=%d material tip=%d, want 1, 2, 1", response.Slot, transport.sendCalls, material.Tip())
	}
}

func TestHTTPAdapterDoesNotExposePeerRPC(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	server := NewServer(mustCore(t, "n1", members, nil, nil), nil, "cluster", true, nil)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/internal/decisions?from=1", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("status=%d, want 404", response.Code)
	}
}

func TestDurabilityFailureIsRetryableWithSameRequestID(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	server.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error {
		return errors.New("bucket unavailable")
	})
	req := ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE durable (id INTEGER)"}
	if _, err := server.Execute(context.Background(), req); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("error=%v, want ErrCommitUnknown", err)
	} else {
		var unknown *CommitUnknownError
		if !errors.As(err, &unknown) || unknown.Slot == 0 || unknown.RequestID != req.RequestID {
			t.Fatalf("commit unknown detail=%#v", unknown)
		}
		status, statusErr := server.RequestStatus(context.Background(), RequestStatusRequest{Kind: "sql", RequestID: req.RequestID})
		if statusErr != nil || status.State != "committed" {
			t.Fatalf("status=%+v err=%v", status, statusErr)
		}
	}

	// A committed request status does not prove object-store durability.
	if response, err := server.Execute(context.Background(), req); !errors.Is(err, ErrDurabilityUnavailable) || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("retry after committed status: response=%+v err=%v, want durability unavailable and commit unknown", response, err)
	}
	server.SetDurabilityBarrier(nil)
	response, err := server.Execute(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if response.Slot == 0 {
		t.Fatal("retry returned no slot")
	}
}

func TestCachedReceiptsWaitForDurabilityBeforeAcknowledging(t *testing.T) {
	tests := []struct {
		name    string
		request string
		call    func(*Server, context.Context) (uint64, error)
	}{
		{
			name: "sql", request: "durable-sql",
			call: func(server *Server, ctx context.Context) (uint64, error) {
				response, err := server.Execute(ctx, ExecuteRequest{RequestID: "durable-sql", SQL: "CREATE TABLE durable_receipt (id INTEGER)"})
				return response.Slot, err
			},
		},
		{
			name: "graph", request: "durable-graph",
			call: func(server *Server, ctx context.Context) (uint64, error) {
				response, err := server.GraphExecute(ctx, types.GraphCommand{RequestID: "durable-graph", Cypher: "CREATE (:DurableReceipt)"})
				return response.Slot, err
			},
		},
		{
			name: "kv", request: "durable-kv",
			call: func(server *Server, ctx context.Context) (uint64, error) {
				response, err := server.KVPut(ctx, KVMutationRequest{RequestID: "durable-kv", Key: "receipt", Value: []byte("value")})
				return response.Slot, err
			},
		},
		{
			name: "notify", request: "durable-notify",
			call: func(server *Server, ctx context.Context) (uint64, error) {
				receipt, err := server.NotifyPublish(ctx, types.NotifyCommand{RequestID: "durable-notify", Topic: "receipt", Payload: []byte("value")})
				return receipt.Slot, err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			members := []quepaxa.Member{{ID: "n1"}}
			core := mustCore(t, "n1", members, nil, nil)
			material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer material.Close()
			server := NewServer(core, material, "cluster", true, nil)
			defer server.Close()
			var unavailable atomic.Bool
			unavailable.Store(true)
			var barrierCalls atomic.Uint64
			var barrierSlot atomic.Uint64
			server.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
				barrierCalls.Add(1)
				barrierSlot.Store(uint64(slot))
				if err := ctx.Err(); err != nil {
					return err
				}
				if unavailable.Load() {
					return errors.New("bucket unavailable")
				}
				return nil
			})

			if _, err := test.call(server, context.Background()); !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("first call error=%v, want commit unknown", err)
			}
			if barrierCalls.Load() != 1 || barrierSlot.Load() != 1 {
				t.Fatalf("first barrier calls=%d slot=%d, want 1/1", barrierCalls.Load(), barrierSlot.Load())
			}
			if slot, err := test.call(server, context.Background()); !errors.Is(err, ErrDurabilityUnavailable) || !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("cached receipt slot=%d error=%v, want durability unavailable", slot, err)
			} else {
				var unknown *CommitUnknownError
				if !errors.As(err, &unknown) || unknown.Slot != 1 || unknown.RequestID != test.request {
					t.Fatalf("cached receipt commit unknown=%#v", unknown)
				}
			}
			if barrierCalls.Load() != 2 || barrierSlot.Load() != 1 {
				t.Fatalf("cached barrier calls=%d slot=%d, want 2/1", barrierCalls.Load(), barrierSlot.Load())
			}
			if tip := core.Tip(); tip != 1 {
				t.Fatalf("cached retry advanced consensus tip to %d", tip)
			}

			unavailable.Store(false)
			slot, err := test.call(server, context.Background())
			if err != nil || slot != 1 {
				t.Fatalf("durable retry slot=%d err=%v, want slot 1", slot, err)
			}
			if barrierCalls.Load() != 3 || barrierSlot.Load() != 1 {
				t.Fatalf("recovered barrier calls=%d slot=%d, want 3/1", barrierCalls.Load(), barrierSlot.Load())
			}
			if tip := core.Tip(); tip != 1 {
				t.Fatalf("recovered retry advanced consensus tip to %d", tip)
			}
		})
	}
}

func TestLinearizableQueryUsesReadIndexWithoutConsumingSlots(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	if _, _, err := core.Propose(context.Background(), policySQL(t, "CREATE TABLE barrier_read (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil)
	body := []byte(`{"sql":"SELECT COUNT(*) FROM barrier_read","consistency":"linearizable"}`)
	res := httptest.NewRecorder()
	server.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/sql/query", bytes.NewReader(body)))
	if res.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", res.Code, res.Body.String())
	}
	if material.Tip() != 1 {
		t.Fatalf("material tip=%d, want write at 1", material.Tip())
	}
	res = httptest.NewRecorder()
	server.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/sql/query", bytes.NewReader(body)))
	if res.Code != http.StatusOK || material.Tip() != 1 {
		t.Fatalf("second read consumed a consensus slot: status=%d tip=%d", res.Code, material.Tip())
	}

	res = httptest.NewRecorder()
	server.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/sql/query", bytes.NewReader([]byte(`{"sql":"SELECT 1","consistency":"eventual"}`))))
	if res.Code != http.StatusBadRequest {
		t.Fatalf("invalid consistency status=%d, want 400", res.Code)
	}
}

func TestLinearizableQueryFailsClosedWithoutQuorum(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)

	for consistency, want := range map[string]int{"local": http.StatusOK, "linearizable": http.StatusServiceUnavailable} {
		body := []byte(`{"sql":"SELECT 1","consistency":"` + consistency + `"}`)
		res := httptest.NewRecorder()
		server.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/sql/query", bytes.NewReader(body)))
		if res.Code != want {
			t.Fatalf("%s read status=%d, want %d: %s", consistency, res.Code, want, res.Body.String())
		}
	}
}

func TestHTTPBodyLimitIsIndependentFromConsensusLimit(t *testing.T) {
	base := []byte(`{"sql":"SELECT 1"}`)
	for _, test := range []struct {
		name string
		size int
		ok   bool
	}{
		{name: "at limit", size: MaxRequestBodyBytes, ok: true},
		{name: "over limit", size: MaxRequestBodyBytes + 1, ok: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := append(append([]byte(nil), base...), bytes.Repeat([]byte(" "), test.size-len(base))...)
			var request QueryRequest
			err := decodeJSON(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/sql/query", bytes.NewReader(body)), &request)
			if (err == nil) != test.ok {
				t.Fatalf("decode error=%v, want ok=%v", err, test.ok)
			}
		})
	}
}

func BenchmarkServerQuery(b *testing.B) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(b, "n1", members, nil, nil)
	material, err := materializer.Open(b.TempDir()+"/db.sqlite", 4)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = material.Close() })
	server := NewServer(core, material, "cluster", true, nil)
	b.Cleanup(server.Close)
	for _, consistency := range []string{"local", "linearizable"} {
		b.Run(consistency, func(b *testing.B) {
			request := QueryRequest{SQL: "SELECT 1", Consistency: consistency}
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := server.Query(context.Background(), request); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func TestReadyAllowsIntentionalCommitApplyGap(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	if _, _, err := core.Propose(context.Background(), policySQL(t, "CREATE TABLE pending (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil, func() bool { return true })
	res := httptest.NewRecorder()
	server.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("ready status=%d body=%s", res.Code, res.Body.String())
	}
}

func TestConcurrentApplyDecisionsRemainOrdered(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	if _, _, err := core.Propose(context.Background(), policySQL(t, "CREATE TABLE concurrent_apply (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 64; i++ {
		if _, _, err := core.Propose(context.Background(), policySQL(t, "INSERT INTO concurrent_apply VALUES (1)")); err != nil {
			t.Fatal(err)
		}
	}
	server := NewServer(core, material, "cluster", true, nil)

	start := make(chan struct{})
	errs := make(chan error, 32)
	var wg sync.WaitGroup
	for i := 0; i < cap(errs); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- server.applyDecisions(context.Background(), 64)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if material.Tip() != 64 {
		t.Fatalf("material tip=%d, want 64", material.Tip())
	}
}

func TestQuiesceTimeoutKeepsAdmissionClosedUntilDrain(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()

	server.proposalWG.Add(1)
	var drain sync.Once
	defer func() { drain.Do(server.proposalWG.Done) }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if resume, err := server.Quiesce(ctx); resume != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("quiesce timeout error=%v", err)
	}
	value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "after-timeout", SQL: "CREATE TABLE quiesce_timeout (id INTEGER)"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.propose(context.Background(), value); !errors.Is(err, ErrNotReady) {
		t.Fatalf("proposal during timed-out drain error=%v, want %v", err, ErrNotReady)
	}

	drain.Do(server.proposalWG.Done)
	deadline := time.Now().Add(time.Second)
	for {
		server.proposeMu.Lock()
		quiescing := server.quiescing
		server.proposeMu.Unlock()
		if !quiescing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("admission stayed closed after proposal drain")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := server.propose(context.Background(), value); err != nil {
		t.Fatalf("proposal after drain error=%v", err)
	}
}

func TestCatchUpCompactionTriggersHandler(t *testing.T) {
	member := testMember("cluster", "n1", "secret")
	source := mustCore(t, member.ID, []quepaxa.Member{member}, nil, nil)
	source.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
	if _, _, err := source.Propose(context.Background(), []byte("state")); err != nil {
		t.Fatal(err)
	}
	prefix, ok := source.PrefixHash(1)
	if !ok {
		t.Fatal("missing checkpoint prefix")
	}
	order, following, err := source.CheckpointLeaderOrders(1)
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{ConfigID: source.ConfigID(), Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: prefix, NextLeaderOrder: order, FollowingLeaderOrder: following}
	if err := source.PrepareCheckpoint(context.Background(), seal); err != nil {
		t.Fatal(err)
	}
	sealed, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := source.Propose(context.Background(), sealed); err != nil {
		t.Fatal(err)
	}
	if err := source.CompactThrough(1, seal.RootHash); err != nil {
		t.Fatal(err)
	}
	sourceServer := NewServer(source, nil, "cluster", true, nil)
	defer sourceServer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer, err := StartPeerServer(ctx, "127.0.0.1:0", sourceServer, []quepaxa.Member{member}, "secret", "admin-secret")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	member.PeerURL = "quic://" + peer.Addr()
	target := mustCore(t, member.ID, []quepaxa.Member{member}, nil, nil)
	transport := NewTransport("cluster", member.ID, &quepaxa.Cluster{Members: []quepaxa.Member{member}}, "secret")
	defer transport.Close()
	server := NewServer(target, nil, "cluster", true, transport)
	defer server.Close()
	called := make(chan struct{}, 1)
	server.SetCompactedHandler(func() { called <- struct{}{} })
	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()
	if err := server.catchUpFrom(callCtx, member.ID, 1, true); !errors.Is(err, ErrNotReady) {
		t.Fatalf("catch-up error=%v, want %v", err, ErrNotReady)
	}
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("compacted handler was not called")
	}
}

func TestFetchDecisionsWithRetryPreservesTerminalCompaction(t *testing.T) {
	calls := 0
	got, err := fetchDecisionsWithRetry(context.Background(), func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (DecisionsResponse, error) {
		calls++
		if calls == 1 {
			return DecisionsResponse{}, quepaxa.ErrCompacted
		}
		return DecisionsResponse{}, context.DeadlineExceeded
	}, "source", 1)
	if !errors.Is(err, quepaxa.ErrCompacted) {
		t.Fatalf("fetch error = %v, want terminal %v", err, quepaxa.ErrCompacted)
	}
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 after terminal compaction", calls)
	}
	if len(got.Decisions) != 0 {
		t.Fatalf("unexpected decisions after compaction: %d", len(got.Decisions))
	}
}

func TestFetchDecisionsWithRetryRetriesTransientError(t *testing.T) {
	calls := 0
	want := DecisionsResponse{Tip: 1}
	got, err := fetchDecisionsWithRetry(context.Background(), func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (DecisionsResponse, error) {
		calls++
		if calls == 1 {
			return DecisionsResponse{}, errors.New("temporary transport error")
		}
		return want, nil
	}, "source", 1)
	if err != nil {
		t.Fatalf("fetch error = %v, want nil", err)
	}
	if calls != 2 {
		t.Fatalf("fetch calls = %d, want 2", calls)
	}
	if got.Tip != want.Tip {
		t.Fatalf("response tip = %d, want %d", got.Tip, want.Tip)
	}
}

func TestFetchDecisionsWithRetryHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	_, err := fetchDecisionsWithRetry(ctx, func(ctx context.Context, _ quepaxa.NodeID, _ quepaxa.Slot, _ int) (DecisionsResponse, error) {
		calls++
		return DecisionsResponse{}, ctx.Err()
	}, "source", 1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("fetch error = %v, want %v", err, context.Canceled)
	}
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 after cancellation", calls)
	}
}

func TestCatchUpFetchCompactionTriggersHandler(t *testing.T) {
	server := &Server{}
	calls := 0
	server.SetCompactedHandler(func() { calls++ })
	if err := server.handleCatchUpFetchError(quepaxa.ErrCompacted); !errors.Is(err, ErrNotReady) {
		t.Fatalf("catch-up error = %v, want %v", err, ErrNotReady)
	}
	if calls != 1 {
		t.Fatalf("compacted handler calls = %d, want 1", calls)
	}

	if err := server.handleCatchUpFetchError(context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout error = %v, want %v", err, context.DeadlineExceeded)
	}
	if calls != 1 {
		t.Fatalf("compacted handler calls after timeout = %d, want 1", calls)
	}
}

func TestAcceptFromPersistsReturnedCertifiedDecision(t *testing.T) {
	member := quepaxa.Member{ID: "n1"}
	members := []quepaxa.Member{member}
	source := mustCore(t, member.ID, members, nil, nil)
	slot, _, err := source.Propose(context.Background(), []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	decision, ok := source.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing certified decision")
	}
	dir := t.TempDir() + "/target-qlog"
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	target := mustCore(t, member.ID, members, wal, nil)
	server := NewServer(target, nil, "cluster", true, nil)
	if err := server.acceptFrom(context.Background(), member.ID, decision); err != nil {
		t.Fatal(err)
	}
	if target.Tip() != decision.Slot {
		t.Fatalf("tip=%d, want %d", target.Tip(), decision.Slot)
	}
	server.Close()
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recovered := mustCore(t, member.ID, members, reopened, nil)
	if got, ok := recovered.CertifiedValue(decision.Slot); !ok || !bytes.Equal(got.Value, decision.Value) {
		t.Fatalf("recovered decision=(%v, %q), want (%v, %q)", ok, got.Value, true, decision.Value)
	}
}

func TestSQLAndKVAPIEndToEnd(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, wal, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	request := func(path, body string) *httptest.ResponseRecorder {
		res := httptest.NewRecorder()
		server.ServeHTTP(res, httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body)))
		return res
	}

	res := request("/sql/transaction", `{"request_id":"sql-1","statements":[{"sql":"CREATE TABLE api (id INTEGER PRIMARY KEY, name TEXT)"},{"sql":"CREATE TABLE api_copy (id INTEGER, name TEXT)"},{"sql":"CREATE TABLE api_blob (payload BLOB)"},{"sql":"INSERT INTO api(name) VALUES (?)","args":["bound"]}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"status":"committed"`)) {
		t.Fatalf("SQL status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/query", `{"sql":"SELECT name FROM api WHERE id = ?","args":[1],"consistency":"local"}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"bound"`)) {
		t.Fatalf("query status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/query", `{"sql":"SELECT typeof(?), hex(?)","args":[{"$rhiza_blob":"AQID"},{"$rhiza_blob":"AQID"}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[["blob","010203"]]`)) {
		t.Fatalf("blob query status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/execute-returning", `{"request_id":"sql-returning","sql":"INSERT INTO api(name) VALUES (?) RETURNING id, name","args":["returned"]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[[2,"returned"]]`)) {
		t.Fatalf("returning status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/execute-returning", `{"request_id":"sql-blob","sql":"INSERT INTO api_blob VALUES (?) RETURNING payload","args":[{"$rhiza_blob":"AQID"}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[["AQID"]]`)) {
		t.Fatalf("blob returning status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/transaction", `{"request_id":"sql-refs","statements":[{"sql":"INSERT INTO api(name) VALUES (?) RETURNING id, name","args":["linked"],"want_rows":true},{"sql":"INSERT INTO api_copy VALUES (?, ?)","args":[null,null],"output_refs":[{"arg_index":0,"statement_index":0,"column_name":"id"},{"arg_index":1,"statement_index":0,"column_name":"name"}]}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[[3,"linked"]]`)) {
		t.Fatalf("output refs status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/query", `{"sql":"SELECT id, name FROM api_copy"}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[[3,"linked"]]`)) {
		t.Fatalf("output refs query status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/transaction", `{"request_id":"sql-precondition","statements":[{"sql":"UPDATE api SET name = 'never' WHERE id = 999","expected_rows_affected":1},{"sql":"INSERT INTO api_copy VALUES (999, 'never')"}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"status":"rejected"`)) || !bytes.Contains(res.Body.Bytes(), []byte(`"error_code":"precondition_failed"`)) {
		t.Fatalf("precondition status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/transaction", `{"request_id":"sql-precondition","statements":[{"sql":"UPDATE api SET name = 'never' WHERE id = 999","expected_rows_affected":1},{"sql":"INSERT INTO api_copy VALUES (999, 'never')"}]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"error_code":"precondition_failed"`)) {
		t.Fatalf("precondition retry status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/transaction", `{"request_id":"sql-precondition","statements":[{"sql":"UPDATE api SET name = 'never' WHERE id = 999","expected_rows_affected":0},{"sql":"INSERT INTO api_copy VALUES (999, 'never')"}]}`)
	if res.Code != http.StatusConflict || !bytes.Contains(res.Body.Bytes(), []byte(`"code":"request_conflict"`)) {
		t.Fatalf("changed precondition status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/query", `{"sql":"SELECT COUNT(*) FROM api_copy WHERE id = 999"}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[[0]]`)) {
		t.Fatalf("precondition rollback status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/sql/execute-returning-one", `{"request_id":"sql-returning-one","sql":"INSERT INTO api(name) VALUES (?) RETURNING id, name","args":["one"]}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"rows":[[4,"one"]]`)) {
		t.Fatalf("returning one status=%d body=%s", res.Code, res.Body.String())
	}

	res = request("/kv/put", `{"request_id":"kv-1","key":"key","value":"dmFsdWU="}`)
	if res.Code != http.StatusOK {
		t.Fatalf("put status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/kv/get", `{"key":"key","consistency":"linearizable"}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"dmFsdWU="`)) {
		t.Fatalf("get status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/kv/cas", `{"request_id":"kv-2","key":"key","expected":"dmFsdWU=","expected_exists":true,"value":"bmV3"}`)
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"applied":true`)) {
		t.Fatalf("cas status=%d body=%s", res.Code, res.Body.String())
	}
	res = request("/kv/put", `{"request_id":"kv-3","key":"short","value":"eA==","ttl_ms":1}`)
	if res.Code != http.StatusOK {
		t.Fatalf("TTL put status=%d body=%s", res.Code, res.Body.String())
	}
	deadline := time.Now().Add(time.Second)
	for {
		res = request("/kv/get", `{"key":"short"}`)
		if res.Code == http.StatusOK && bytes.Contains(res.Body.Bytes(), []byte(`"found":false`)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("TTL get status=%d body=%s", res.Code, res.Body.String())
		}
		time.Sleep(time.Millisecond)
	}

	res = request("/sql/query", `{}`)
	var apiError ErrorResponse
	if err := json.Unmarshal(res.Body.Bytes(), &apiError); err != nil || res.Code != http.StatusBadRequest || apiError.Code != "invalid_request" || apiError.Error == "" {
		t.Fatalf("error status=%d body=%s decode=%v", res.Code, res.Body.String(), err)
	}
	res = httptest.NewRecorder()
	server.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/sql/query", nil))
	if res.Code != http.StatusMethodNotAllowed || res.Header().Get("Allow") != http.MethodPost || !bytes.Contains(res.Body.Bytes(), []byte(`"code":"method_not_allowed"`)) {
		t.Fatalf("method status=%d allow=%q body=%s", res.Code, res.Header().Get("Allow"), res.Body.String())
	}
}

func TestKVRetryPreservesFirstAdmissionAndRejectsChangedIntent(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()

	req := KVMutationRequest{RequestID: "retry", Key: "key", Value: []byte("value"), TTLMS: 60_000}
	first, err := server.KVPut(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	second, err := server.KVPut(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("retry changed result: first=%+v second=%+v", first, second)
	}
	req.Value = []byte("different")
	if _, err := server.KVPut(context.Background(), req); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed request error=%v, want conflict", err)
	}
}

func TestKVMutateRejectsInvalidOperationAndTTLOverflowBeforeConsensus(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()

	request := KVMutationRequest{RequestID: "invalid", Key: "key", Value: []byte("value")}
	if _, err := server.KVMutate(context.Background(), "bogus", request); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid operation error=%v", err)
	}
	request.RequestID = "overflow"
	request.TTLMS = math.MaxInt64
	if _, err := server.KVPut(context.Background(), request); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("overflow TTL error=%v", err)
	}
	if core.Tip() != 0 {
		t.Fatalf("invalid requests advanced consensus tip to %d", core.Tip())
	}
	request.RequestID = "valid"
	request.TTLMS = 0
	if _, err := server.KVPut(context.Background(), request); err != nil {
		t.Fatalf("valid request after rejection: %v", err)
	}
}

func TestValidateReplicatedMutationAcceptsReadBarrier(t *testing.T) {
	var nonce [types.ReadBarrierNonceSize]byte
	nonce[0] = 1
	if err := validateReplicatedMutation(types.EncodeReadBarrier(nonce)); err != nil {
		t.Fatalf("read barrier rejected: %v", err)
	}
	if err := validateReplicatedMutation([]byte("unknown-control")); err == nil {
		t.Fatal("unknown control accepted")
	}
}

func TestCancelledKVRequestStillMaterializes(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	barrier := make(chan struct{})
	entered := make(chan struct{})
	server.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		select {
		case <-entered:
		default:
			close(entered)
		}
		select {
		case <-barrier:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := server.KVPut(ctx, KVMutationRequest{RequestID: "cancelled", Key: "key", Value: []byte("value")})
		result <- err
	}()
	<-entered
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller error=%v, want canceled", err)
	}
	close(barrier)

	deadline := time.Now().Add(5 * time.Second)
	for {
		receipt, found, err := material.MutationReceipt(context.Background(), types.MutationKV, "cancelled")
		if err != nil {
			t.Fatal(err)
		}
		if found {
			if receipt.Status != types.MutationCommitted || !receipt.Applied {
				t.Fatalf("receipt=%+v", receipt)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cancelled request was not materialized")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLocalProposalAdmissionRejectsBeyondBackgroundLimit(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	release := make(chan struct{})
	entered := make(chan struct{}, maxLocalProposals)
	server.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	errs := make(chan error, maxLocalProposals)
	for i := range maxLocalProposals {
		go func(i int) {
			var nonce [types.ReadBarrierNonceSize]byte
			nonce[0] = byte(i + 1)
			_, err := server.propose(context.Background(), types.EncodeReadBarrier(nonce))
			errs <- err
		}(i)
	}
	for range maxLocalProposals {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("background operations did not reach durability barrier")
		}
	}
	if _, err := server.propose(context.Background(), types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{255})); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("overflow error=%v, want ErrOverloaded", err)
	}
	close(release)
	for range maxLocalProposals {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestLocalProposalAdmissionSharedWithCheckpointBarrierAndKV(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	release := make(chan struct{})
	var releaseOnce sync.Once
	openGate := func() { releaseOnce.Do(func() { close(release) }) }
	defer openGate()
	entered := make(chan struct{}, maxLocalProposals)
	server.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	results := make(chan error, maxLocalProposals)
	for i := range maxLocalProposals - 1 {
		go func(i int) {
			var nonce [types.ReadBarrierNonceSize]byte
			nonce[0] = byte(i + 1)
			_, err := server.propose(ctx, types.EncodeReadBarrier(nonce))
			results <- err
		}(i)
	}
	for range maxLocalProposals - 1 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("read barriers did not reach durability gate:", ctx.Err())
		}
	}
	go func() {
		var nonce [types.ReadBarrierNonceSize]byte
		nonce[0] = byte(maxLocalProposals)
		_, err := server.ProposeCheckpointBarrier(ctx, types.EncodeReadBarrier(nonce))
		results <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("checkpoint barrier did not reach durability gate:", ctx.Err())
	}
	if gotLocal, gotOperations := len(server.localCap), len(server.operationCap); gotLocal != maxLocalProposals || gotOperations != maxLocalProposals {
		t.Fatalf("held permits local=%d operations=%d, want %d each", gotLocal, gotOperations, maxLocalProposals)
	}
	req := KVMutationRequest{RequestID: "same-request-after-capacity", Key: "shared-capacity", Value: []byte("durable-value")}
	commands := []types.KVCommand{
		{RequestID: req.RequestID, Operation: "put", Key: req.Key, Value: req.Value},
		{RequestID: "second-rejected-item", Operation: "put", Key: "second-key", Value: []byte("second-value")},
	}
	items := make([]*batchItem, len(commands))
	encoded := make([][]byte, len(commands))
	var leases []*mutationLease
	defer func() {
		for _, lease := range leases {
			lease.releaseCaller()
			lease.releaseWorker()
		}
	}()
	for i, command := range commands {
		charge, err := mutationCharge(command)
		if err != nil {
			t.Fatal(err)
		}
		lease, err := server.admitMutation(charge)
		if err != nil {
			t.Fatal(err)
		}
		leases = append(leases, lease)
		encoded[i], err = types.EncodeKVBatchItem(command)
		if err != nil {
			t.Fatal(err)
		}
		if !lease.transfer() {
			t.Fatal("KV batch item lease did not transfer")
		}
		items[i] = &batchItem{ctx: ctx, requestID: command.RequestID, result: make(chan batchResult, 1), lease: lease}
	}
	tipBeforeRejectedBatch := core.Tip()
	server.kvBatcher.execute(items, types.AssembleKVBatch(encoded))
	for i, item := range items {
		result := <-item.result
		if result.slot != 0 || !errors.Is(result.err, ErrOverloaded) || errors.Is(result.err, ErrCommitUnknown) {
			t.Fatalf("batch item %d slot=%d error=%v, want typed slot-zero overload", i, result.slot, result.err)
		}
		if _, ok := result.err.(proposalAdmissionOverload); !ok {
			t.Fatalf("batch item %d error=%T, want direct pre-admission type", i, result.err)
		}
		if receipt, found, err := material.MutationReceipt(ctx, types.MutationKV, commands[i].RequestID); err != nil || found {
			t.Fatalf("batch item %d receipt=%+v found=%t err=%v, want absent", i, receipt, found, err)
		}
	}
	if core.Tip() != tipBeforeRejectedBatch {
		t.Fatalf("rejected batch advanced tip from %d to %d", tipBeforeRejectedBatch, core.Tip())
	}
	server.mutationMu.Lock()
	admittedCount, admittedBytes := server.mutationAdmission.count, server.mutationAdmission.bytes
	server.mutationMu.Unlock()
	if admittedCount != 0 || admittedBytes != 0 {
		t.Fatalf("rejected batch retained mutation leases: count=%d bytes=%d", admittedCount, admittedBytes)
	}
	if _, err := server.KVPut(ctx, req); !errors.Is(err, ErrOverloaded) || errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("pre-admission KVPut error=%v, want overload without unknown commit", err)
	} else {
		if _, ok := err.(proposalAdmissionOverload); !ok {
			t.Fatalf("pre-admission KVPut error=%T %v, want direct typed refusal", err, err)
		}
	}
	if receipt, found, err := material.MutationReceipt(ctx, types.MutationKV, req.RequestID); err != nil || found {
		t.Fatalf("pre-admission receipt=%+v found=%t err=%v, want absent", receipt, found, err)
	}
	if gotLocal, gotOperations := len(server.localCap), len(server.operationCap); gotLocal != maxLocalProposals || gotOperations != maxLocalProposals {
		t.Fatalf("rejected PUT changed held permits: local=%d operations=%d", gotLocal, gotOperations)
	}
	openGate()
	for range maxLocalProposals {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal("held proposal:", err)
			}
		case <-ctx.Done():
			t.Fatal("held proposals did not drain:", ctx.Err())
		}
	}
	if gotLocal, gotOperations := len(server.localCap), len(server.operationCap); gotLocal != 0 || gotOperations != 0 {
		t.Fatalf("drained permits local=%d operations=%d, want zero", gotLocal, gotOperations)
	}
	receipt, err := server.KVPut(ctx, req)
	if err != nil || !receipt.Applied || receipt.Slot == 0 {
		t.Fatalf("same-ID retry receipt=%+v err=%v, want one durable applied receipt", receipt, err)
	}
	stored, found, err := material.MutationReceipt(ctx, types.MutationKV, req.RequestID)
	if err != nil || !found || stored != receipt.MutationReceipt {
		t.Fatalf("stored receipt=%+v found=%t err=%v, want %+v", stored, found, err, receipt.MutationReceipt)
	}
	got, err := server.KVGet(ctx, KVGetRequest{Key: req.Key})
	if err != nil || !got.Found || !bytes.Equal(got.Value, req.Value) {
		t.Fatalf("durable value=%+v err=%v, want %q", got, err, req.Value)
	}
	if duplicate, err := server.KVPut(ctx, req); err != nil || duplicate.MutationReceipt != receipt.MutationReceipt || core.Tip() != quepaxa.Slot(receipt.Slot) {
		t.Fatalf("same-ID receipt=%+v err=%v tip=%d, want stable slot %d", duplicate, err, core.Tip(), receipt.Slot)
	}
	server.mutationMu.Lock()
	admittedCount, admittedBytes = server.mutationAdmission.count, server.mutationAdmission.bytes
	server.mutationMu.Unlock()
	if admittedCount != 0 || admittedBytes != 0 {
		t.Fatalf("completed PUT retained mutation leases: count=%d bytes=%d", admittedCount, admittedBytes)
	}
}

func TestInternalBatchAdmissionWaitsForReleaseWithoutChangingDirectRefusal(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server.proposeMu.Lock()
	for range cap(server.localCap) {
		server.localCap <- struct{}{}
		server.operationCap <- struct{}{}
	}
	server.proposalWG.Add(1)
	server.proposeMu.Unlock()
	var heldRelease sync.Once
	releaseHeld := func() { heldRelease.Do(server.releaseProposalAttempt) }
	defer func() {
		releaseHeld()
		server.proposeMu.Lock()
		for len(server.localCap) > 0 {
			<-server.localCap
			<-server.operationCap
		}
		server.proposeMu.Unlock()
	}()
	value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{91})
	if slot, err := server.propose(ctx, value); slot != 0 || !errors.Is(err, ErrOverloaded) {
		t.Fatalf("direct admission slot=%d err=%v, want immediate overload", slot, err)
	}
	type outcome struct {
		slot quepaxa.Slot
		err  error
	}
	result := make(chan outcome, 1)
	go func() {
		slot, err := server.kvBatcher.propose(ctx, value)
		result <- outcome{slot, err}
	}()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		server.proposeMu.Lock()
		waiting := server.admissionWaiters
		server.proposeMu.Unlock()
		if waiting == 1 {
			break
		}
		select {
		case got := <-result:
			t.Fatalf("batch returned before release: %+v", got)
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("batch did not wait:", ctx.Err())
		}
	}
	releaseHeld()
	select {
	case got := <-result:
		if got.err != nil || got.slot == 0 {
			t.Fatalf("batch admission after release: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("batch did not complete:", ctx.Err())
	}
	server.proposeMu.Lock()
	waiting := server.admissionWaiters
	server.proposeMu.Unlock()
	if waiting != 0 {
		t.Fatalf("admission waiters=%d, want zero", waiting)
	}
	server.proposeMu.Lock()
	for len(server.localCap) < cap(server.localCap) {
		server.localCap <- struct{}{}
		server.operationCap <- struct{}{}
	}
	server.proposeMu.Unlock()
	if slot, err := server.proposeBatch(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{92}), 20*time.Millisecond, 5*time.Second); slot != 0 {
		t.Fatalf("expired admission slot=%d err=%v", slot, err)
	} else if _, ok := err.(proposalAdmissionOverload); !ok {
		t.Fatalf("expired admission error=%T %v, want direct pre-admission overload", err, err)
	}
	cancelCtx, stop := context.WithCancel(ctx)
	canceled := make(chan outcome, 1)
	go func() {
		slot, err := server.proposeBatch(cancelCtx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{93}), 2*time.Second, 5*time.Second)
		canceled <- outcome{slot, err}
	}()
	for {
		server.proposeMu.Lock()
		waiting := server.admissionWaiters
		server.proposeMu.Unlock()
		if waiting == 1 {
			break
		}
		select {
		case got := <-canceled:
			t.Fatalf("cancelable admission returned early: %+v", got)
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("cancelable admission did not wait:", ctx.Err())
		}
	}
	stop()
	select {
	case got := <-canceled:
		if got.slot != 0 || !errors.Is(got.err, context.Canceled) || errors.Is(got.err, ErrCommitUnknown) {
			t.Fatalf("canceled admission=%+v, want unaccepted cancellation", got)
		}
	case <-ctx.Done():
		t.Fatal("cancelable admission did not stop:", ctx.Err())
	}
	closed := make(chan outcome, 1)
	go func() {
		slot, err := server.proposeBatch(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{94}), 2*time.Second, 5*time.Second)
		closed <- outcome{slot, err}
	}()
	for {
		server.proposeMu.Lock()
		waiting := server.admissionWaiters
		server.proposeMu.Unlock()
		if waiting == 1 {
			break
		}
		select {
		case got := <-closed:
			t.Fatalf("closing admission returned early: %+v", got)
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("closing admission did not wait:", ctx.Err())
		}
	}
	server.Close()
	select {
	case got := <-closed:
		if got.slot != 0 || !errors.Is(got.err, ErrNotReady) {
			t.Fatalf("closed admission=%+v, want ErrNotReady", got)
		}
	case <-ctx.Done():
		t.Fatal("closed admission did not stop:", ctx.Err())
	}
}

func waitForAdmissionWaiters(t *testing.T, ctx context.Context, server *Server, want int) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		server.proposeMu.Lock()
		got := server.admissionWaiters
		server.proposeMu.Unlock()
		if got == want {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("admission waiters=%d, want %d: %v", got, want, ctx.Err())
		}
	}
}

func TestInternalBatchAdmissionByteReleaseAndQuiesce(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server.proposeMu.Lock()
	server.localB = maxInflightEncodedByte
	server.proposeMu.Unlock()
	type outcome struct {
		slot quepaxa.Slot
		err  error
	}
	result := make(chan outcome, 1)
	go func() {
		slot, err := server.proposeBatch(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{95}), 2*time.Second, 5*time.Second)
		result <- outcome{slot, err}
	}()
	waitForAdmissionWaiters(t, ctx, server, 1)
	server.proposeMu.Lock()
	server.localB = 0
	server.signalAdmissionLocked(false)
	server.proposeMu.Unlock()
	select {
	case got := <-result:
		if got.err != nil || got.slot == 0 {
			t.Fatalf("byte release admission=%+v", got)
		}
	case <-ctx.Done():
		t.Fatal("byte release did not resume:", ctx.Err())
	}
	server.proposeMu.Lock()
	for range cap(server.localCap) {
		server.localCap <- struct{}{}
		server.operationCap <- struct{}{}
	}
	server.proposeMu.Unlock()
	defer func() {
		server.proposeMu.Lock()
		for len(server.localCap) > 0 {
			<-server.localCap
			<-server.operationCap
		}
		server.proposeMu.Unlock()
	}()
	go func() {
		slot, err := server.proposeBatch(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{96}), 2*time.Second, 5*time.Second)
		result <- outcome{slot, err}
	}()
	waitForAdmissionWaiters(t, ctx, server, 1)
	unquiesce, err := server.Quiesce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unquiesce()
	select {
	case got := <-result:
		if got.slot != 0 || !errors.Is(got.err, ErrNotReady) {
			t.Fatalf("quiesce-invalidated admission=%+v, want ErrNotReady", got)
		}
	case <-ctx.Done():
		t.Fatal("quiesce did not invalidate waiter:", ctx.Err())
	}
}

func TestInternalBatchAdmissionDoesNotWakeOnRegistrationAndJoinsInflight(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	entered := make(chan struct{}, 2)
	server.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	server.proposeMu.Lock()
	for range cap(server.localCap) {
		server.localCap <- struct{}{}
		server.operationCap <- struct{}{}
	}
	server.proposeMu.Unlock()
	defer func() {
		releaseOnce.Do(func() { close(release) })
		server.proposalWG.Wait()
		server.proposeMu.Lock()
		for len(server.localCap) > 0 {
			<-server.localCap
			<-server.operationCap
		}
		server.proposeMu.Unlock()
	}()
	type outcome struct {
		slot quepaxa.Slot
		err  error
	}
	valueA := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{101})
	valueB := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{102})
	waitA, waitB, direct := make(chan outcome, 1), make(chan outcome, 1), make(chan outcome, 1)
	go func() {
		slot, err := server.proposeBatch(ctx, valueA, 2*time.Second, 5*time.Second)
		waitA <- outcome{slot, err}
	}()
	go func() {
		slot, err := server.proposeBatch(ctx, valueB, 2*time.Second, 5*time.Second)
		waitB <- outcome{slot, err}
	}()
	waitForAdmissionWaiters(t, ctx, server, 2)
	server.proposeMu.Lock()
	changed := server.admissionChanged
	<-server.localCap
	<-server.operationCap
	server.proposeMu.Unlock()
	go func() {
		slot, err := server.propose(ctx, valueA)
		direct <- outcome{slot, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("direct proposal did not reach durability:", ctx.Err())
	}
	server.proposeMu.Lock()
	waiting := server.admissionWaiters
	server.proposeMu.Unlock()
	select {
	case <-changed:
		t.Fatal("new registration woke capacity waiters")
	default:
	}
	if waiting != 2 {
		t.Fatalf("waiters after registration=%d, want 2", waiting)
	}
	server.proposeMu.Lock()
	<-server.localCap
	<-server.operationCap
	server.signalAdmissionLocked(false)
	server.proposeMu.Unlock()
	waitForAdmissionWaiters(t, ctx, server, 0)
	releaseOnce.Do(func() { close(release) })
	var first, joined, second outcome
	select {
	case first = <-direct:
	case <-ctx.Done():
		t.Fatal("direct proposal did not finish:", ctx.Err())
	}
	select {
	case joined = <-waitA:
	case <-ctx.Done():
		t.Fatal("same-hash waiter did not join:", ctx.Err())
	}
	select {
	case second = <-waitB:
	case <-ctx.Done():
		t.Fatal("second waiter did not finish:", ctx.Err())
	}
	if first.err != nil || joined.err != nil || second.err != nil || first.slot == 0 || joined.slot != first.slot || second.slot == 0 {
		t.Fatalf("direct=%+v same-hash=%+v other=%+v", first, joined, second)
	}
}

func TestInternalBatchAdmissionTaggedObserverAndDirectControlIsolation(t *testing.T) {
	if !localtesthooks.Enabled {
		t.Skip("observer is compiled out")
	}
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var events []localtesthooks.BatchAdmissionEvent
	restore := localtesthooks.SetBatchAdmission(func(event localtesthooks.BatchAdmissionEvent) {
		events = append(events, event)
	})
	defer restore()
	if slot, err := server.propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{111})); err != nil || slot == 0 {
		t.Fatalf("direct proposal slot=%d err=%v", slot, err)
	}
	if len(events) != 0 {
		t.Fatalf("direct/control path emitted %d batch events", len(events))
	}
	batchCallbacks := []func(context.Context, []byte) (quepaxa.Slot, error){server.kvBatcher.propose, server.sqlBatcher.propose, server.graphBatcher.propose}
	for i, propose := range batchCallbacks {
		if slot, err := propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(112 + i)})); err != nil || slot == 0 {
			t.Fatalf("internal batch %d proposal slot=%d err=%v", i, slot, err)
		}
	}
	if len(events) != len(batchCallbacks) {
		t.Fatalf("accepted event count=%d, want %d", len(events), len(batchCallbacks))
	}
	for i, event := range events {
		if event.Reason != localtesthooks.BatchAdmissionAccepted || !event.Durable || event.AcceptedToDurableNanos < 0 {
			t.Fatalf("batch %d accepted event=%+v", i, event)
		}
	}
	if slot, err := server.proposeBatch(ctx, make([]byte, maxInflightEncodedByte+1), 2*time.Second, 5*time.Second); slot != 0 {
		t.Fatalf("static byte rejection slot=%d err=%v", slot, err)
	} else if _, ok := err.(proposalAdmissionOverload); !ok {
		t.Fatalf("static byte rejection error=%T %v", err, err)
	}
	if len(events) != len(batchCallbacks)+1 || events[len(events)-1].Reason != localtesthooks.BatchAdmissionByteRejected {
		t.Fatalf("byte rejection aggregate=%+v", events)
	}
	server.proposeMu.Lock()
	for range cap(server.localCap) {
		server.localCap <- struct{}{}
		server.operationCap <- struct{}{}
	}
	server.proposeMu.Unlock()
	defer func() {
		server.proposeMu.Lock()
		for len(server.localCap) > 0 {
			<-server.localCap
			<-server.operationCap
		}
		server.proposeMu.Unlock()
	}()
	if slot, err := server.proposeBatch(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{113}), 20*time.Millisecond, 5*time.Second); slot != 0 {
		t.Fatalf("expired internal batch slot=%d err=%v", slot, err)
	} else if _, ok := err.(proposalAdmissionOverload); !ok {
		t.Fatalf("expired internal batch error=%T %v", err, err)
	}
	last := len(events) - 1
	if len(events) != len(batchCallbacks)+2 || events[last].Reason != localtesthooks.BatchAdmissionWaitBudgetExhausted || !events[last].Waited || events[last].Durable {
		t.Fatalf("expired aggregate=%+v", events)
	}
	server.proposeMu.Lock()
	for len(server.localCap) > 0 {
		<-server.localCap
		<-server.operationCap
	}
	server.proposeMu.Unlock()
	server.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error {
		return errors.New("test durability failure")
	})
	if _, err := server.kvBatcher.propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{114})); err == nil {
		t.Fatal("non-durable batch unexpectedly succeeded")
	}
	server.SetDurabilityBarrier(nil)
	if len(events) != len(batchCallbacks)+3 || events[len(events)-1].Reason != localtesthooks.BatchAdmissionAccepted || events[len(events)-1].Durable || events[len(events)-1].AcceptedToDurableNanos != 0 {
		t.Fatalf("non-durable aggregate=%+v", events)
	}
}

func TestProposeWithLeaseMarksOnlyPreAdmissionCapacityRejections(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*Server)
	}{
		{
			name: "encoded-byte-budget",
			setup: func(server *Server) {
				server.proposeMu.Lock()
				server.localB = maxInflightEncodedByte
				server.proposeMu.Unlock()
			},
		},
		{
			name: "local-proposal-permits",
			setup: func(server *Server) {
				for range cap(server.localCap) {
					server.localCap <- struct{}{}
				}
			},
		},
		{
			name: "operation-permits",
			setup: func(server *Server) {
				for range cap(server.operationCap) {
					server.operationCap <- struct{}{}
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
			material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer material.Close()
			server := NewServer(core, material, "cluster", true, nil)
			defer server.Close()
			test.setup(server)

			_, err = server.ProposeControl(context.Background(), types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1}))
			var admissionErr proposalAdmissionOverload
			if !errors.As(err, &admissionErr) || !errors.Is(err, ErrOverloaded) || err.Error() != ErrOverloaded.Error() {
				t.Fatalf("error=%v; want typed pre-admission overload with public sentinel text", err)
			}
		})
	}
}

func TestServerCloseCancelsAndWaitsForInflightMutation(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	entered := make(chan struct{})
	server.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	})
	result := make(chan error, 1)
	go func() {
		_, err := server.KVPut(context.Background(), KVMutationRequest{RequestID: "shutdown", Key: "key", Value: []byte("value")})
		result <- err
	}()
	<-entered
	closed := make(chan struct{})
	go func() {
		server.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("server close did not wait for and cancel mutation")
	}
	if err := <-result; !errors.Is(err, ErrNotReady) && !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("mutation error=%v, want not ready or commit unknown", err)
	}
}

func TestNotifyRetryIsIdempotentAndChangedPayloadConflicts(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()
	ch, cancel, err := server.NotifySubscribe("topic")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	command := types.NotifyCommand{RequestID: "notify", Topic: "topic", Payload: []byte("one")}
	first, err := server.NotifyPublish(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	second, err := server.NotifyPublish(context.Background(), command)
	if err != nil || first != second {
		t.Fatalf("retry receipt=%+v want=%+v err=%v", second, first, err)
	}
	if got := <-ch; !bytes.Equal(got, command.Payload) {
		t.Fatalf("payload=%q", got)
	}
	select {
	case duplicate := <-ch:
		t.Fatalf("duplicate publish=%q", duplicate)
	default:
	}
	command.Payload = []byte("two")
	if _, err := server.NotifyPublish(context.Background(), command); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed notification error=%v, want conflict", err)
	}
}

func TestNotifyStreamStopsWhenMaterializerCloses(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil)
	t.Cleanup(server.Close)

	w := &flushSignalWriter{header: make(http.Header), flushed: make(chan struct{})}
	done := make(chan struct{})
	requestCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/notify/subscribe?topic=topic", nil).WithContext(requestCtx))
		close(done)
	}()
	select {
	case <-w.flushed:
	case <-time.After(time.Second):
		t.Fatal("notification stream did not flush headers")
	}
	if err := material.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notification stream did not stop after materializer close")
	}
	if err := checkNotifyStreamHeaders(w.Header()); err != nil {
		t.Fatal(err)
	}
}

func TestNotifyStreamHeaderCheckRejectsWrongValue(t *testing.T) {
	header := http.Header{
		"Content-Type":      {"text/event-stream"},
		"Cache-Control":     {"no-cache"},
		"X-Accel-Buffering": {"no"},
	}
	if err := checkNotifyStreamHeaders(header); err != nil {
		t.Fatal(err)
	}
	header.Set("X-Accel-Buffering", "yes")
	if err := checkNotifyStreamHeaders(header); err == nil {
		t.Fatal("accepted a wrong X-Accel-Buffering value")
	}
}

func TestNotifySubscribeAdmissionFailureIsJSONWithoutSSEHeaders(t *testing.T) {
	members := []quepaxa.Member{{ID: "n1"}}
	core := mustCore(t, "n1", members, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := material.Close(); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil)
	defer server.Close()

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/notify/subscribe?topic=topic", nil))
	response := recorder.Result()
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
	if got := response.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type=%q, want application/json", got)
	}
	for _, header := range []string{"Cache-Control", "X-Accel-Buffering"} {
		if got := response.Header.Get(header); got != "" {
			t.Fatalf("admission failure leaked %s=%q", header, got)
		}
	}
	var body ErrorResponse
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body.Code != "overloaded" {
		t.Fatalf("error code=%q, want overloaded", body.Code)
	}
}

func TestReplicaStatusEndpoint(t *testing.T) {
	server := NewServer(nil, nil, "cluster", false, nil)
	t.Cleanup(server.Close)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/replica/status", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("voter status code=%d", response.Code)
	}
	server.SetReplicaStatus(func() ReplicaStatus {
		return ReplicaStatus{Mode: "learner", AppliedSlot: 7, SourceTip: 9, LagSlots: 2, Source: "peer:n2"}
	})
	response = httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/replica/status", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"lag_slots":2`) {
		t.Fatalf("replica status code=%d body=%s", response.Code, response.Body.String())
	}
}

func TestReplicatedMutationRejectsTooManySQLCommands(t *testing.T) {
	commands := make([]types.SQLCommand, types.MaxSQLCommandsPerDecidedValue+1)
	for i := range commands {
		commands[i] = types.SQLCommand{RequestID: fmt.Sprint(i), SQL: "SELECT 1"}
	}
	if _, err := types.EncodeSQLBatch(commands); err == nil {
		t.Fatal("encoded SQL batch above the per-value command limit")
	}
	const limit = types.MaxSQLCommandsPerDecidedValue
	value, err := types.EncodeSQLBatch(commands[:limit])
	if err != nil {
		t.Fatal(err)
	}
	if err := validateReplicatedMutation(value); err != nil {
		t.Fatalf("rejected SQL batch at the command limit: %v", err)
	}
	// Bypass only the encoder's count check: QBAT + policy byte, zero
	// format byte, one-byte count, then zero-separated binary items.
	if len(value) < 7 || value[5] != 0 || value[6] != limit {
		t.Fatal("unexpected SQL batch framing")
	}
	extra, err := types.EncodeSQLBatchItem(commands[limit])
	if err != nil {
		t.Fatal(err)
	}
	value[6]++
	value = append(append(value, 0), extra...)
	if len(value) > quepaxa.MaxReplicatedValueBytes {
		t.Fatal("fixture also exceeds the replicated byte limit")
	}
	if err := validateReplicatedMutation(value); err == nil {
		t.Fatal("admitted SQL batch above the per-value command limit")
	}
}

func policySQL(t testing.TB, query string) []byte {
	t.Helper()
	value, err := types.EncodeSQLBatch([]types.SQLCommand{{SQL: query}})
	if err != nil {
		t.Fatal(err)
	}
	return value
}
