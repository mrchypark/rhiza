package network

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

func newTestQUICPeerCluster(t testing.TB, count int) (
	cluster quepaxa.Cluster,
	cores map[quepaxa.NodeID]*quepaxa.Core,
	servers map[quepaxa.NodeID]*Server,
	materials map[quepaxa.NodeID]*materializer.Materializer,
	wals map[quepaxa.NodeID]*qlog.WAL,
	transports map[quepaxa.NodeID]*Transport,
	peerServers map[quepaxa.NodeID]*PeerServer,
) {
	t.Helper()
	clusterID := types.ClusterID("m4-test")
	cores = make(map[quepaxa.NodeID]*quepaxa.Core, count)
	servers = make(map[quepaxa.NodeID]*Server, count)
	materials = make(map[quepaxa.NodeID]*materializer.Materializer, count)
	wals = make(map[quepaxa.NodeID]*qlog.WAL, count)
	transports = make(map[quepaxa.NodeID]*Transport, count)
	peerServers = make(map[quepaxa.NodeID]*PeerServer, count)

	conns := make([]net.PacketConn, 0, count)
	tokens := make(map[quepaxa.NodeID]string, count)
	for i := range count {
		id := quepaxa.NodeID(fmt.Sprintf("n%d", i+1))
		tok := fmt.Sprintf("m4-token-%s", id)
		tokens[id] = tok
		m := testMember(clusterID, id, tok)
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		m.PeerURL = "quic://" + conn.LocalAddr().String()
		cluster.Members = append(cluster.Members, m)
	}
	cluster.ConfigID = 1

	root := t.TempDir()
	listeners := make([]*quic.Transport, 0, count)
	for _, member := range cluster.Members {
		tr := NewTransport(clusterID, member.ID, &cluster, tokens[member.ID])
		transports[member.ID] = tr
		dir := filepath.Join(root, string(member.ID))
		wal, err := qlog.Open(filepath.Join(dir, "qlog"))
		if err != nil {
			t.Fatal(err)
		}
		wals[member.ID] = wal
		core, err := quepaxa.New(quepaxa.Config{NodeID: member.ID, Cluster: cluster, WAL: wal, Transport: tr})
		if err != nil {
			t.Fatal(err)
		}
		tr.BindCore(core)
		mat, err := materializer.Open(filepath.Join(dir, "sqlite.db"), 4)
		if err != nil {
			t.Fatal(err)
		}
		materials[member.ID] = mat
		srv := NewServer(core, mat, clusterID, true, tr)
		cores[member.ID] = core
		servers[member.ID] = srv
	}
	for i, member := range cluster.Members {
		listener := &quic.Transport{Conn: conns[i]}
		listeners = append(listeners, listener)
		ps, err := StartPeerServerOnTransport(context.Background(), listener, servers[member.ID], cluster.Members, tokens[member.ID], "m4-admin")
		if err != nil {
			t.Fatal(err)
		}
		peerServers[member.ID] = ps
	}
	t.Cleanup(func() {
		for _, ps := range peerServers {
			_ = ps.Close()
		}
		for _, srv := range servers {
			srv.Close()
		}
		for _, tr := range transports {
			_ = tr.Close()
		}
		for _, l := range listeners {
			_ = l.Close()
		}
		for _, c := range conns {
			_ = c.Close()
		}
		for _, mat := range materials {
			_ = mat.Close()
		}
		for _, wal := range wals {
			_ = wal.Close()
		}
	})
	return cluster, cores, servers, materials, wals, transports, peerServers
}

func startSpyLearnedPeer(t *testing.T, clusterID types.ClusterID, nodeID quepaxa.NodeID, token string, handler func(*peerfb.RequestT) (*peerfb.ResponseT, uint16, error)) (string, func()) {
	t.Helper()
	cert, err := peerCertificate(clusterID, nodeID, token)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{peerALPN},
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequestClientCert,
	}, newPeerQUICConfig(peerIdleTimeout()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept(ctx)
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c *quic.Conn) {
				defer wg.Done()
				defer c.CloseWithError(0, "done")
				for {
					stream, err := c.AcceptStream(ctx)
					if err != nil {
						return
					}
					wg.Add(1)
					go func(st *quic.Stream) {
						defer wg.Done()
						defer st.CancelRead(0)
						data, err := readPeerFrame(st)
						if err != nil {
							return
						}
						req, err := decodePeerRequest(data)
						if err != nil {
							return
						}
						resp, errCode, hErr := handler(req)
						if resp == nil {
							resp = &peerfb.ResponseT{}
						}
						if hErr != nil {
							resp.Error = hErr.Error()
							resp.ErrorCode = errCode
						}
						_ = writeFramedPeerMessage(st, encodePeerResponseFrame(resp))
						_ = st.Close()
					}(stream)
				}
			}(conn)
		}
	}()
	return listener.Addr().String(), func() {
		cancel()
		_ = listener.Close()
		wg.Wait()
	}
}

type hashRefCertTransport struct {
	mu          sync.Mutex
	cores       map[quepaxa.NodeID]*quepaxa.Core
	allowRecord map[quepaxa.NodeID]bool
}

func (t *hashRefCertTransport) SendRecord(ctx context.Context, id quepaxa.NodeID, r quepaxa.RecordRequest) (quepaxa.Summary, error) {
	t.mu.Lock()
	c := t.cores[id]
	allow := t.allowRecord[id]
	t.mu.Unlock()
	if !allow || c == nil {
		return quepaxa.Summary{}, quepaxa.ErrQuorumUnavailable
	}
	return c.Record(ctx, r)
}
func (t *hashRefCertTransport) SendDecision(context.Context, quepaxa.Decision) error { return nil }
func (t *hashRefCertTransport) ReadTip(context.Context, quepaxa.NodeID) (quepaxa.Slot, error) {
	return 0, nil
}
func (t *hashRefCertTransport) StageValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash, []byte) error {
	return nil
}
func (t *hashRefCertTransport) FetchValue(context.Context, quepaxa.NodeID, quepaxa.ValueHash) ([]byte, error) {
	return nil, errors.New("unavailable")
}

func TestOperationLearnedHashRefHitAndMissFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const clusterID = types.ClusterID("m4-hashref")

	m1 := testMember(clusterID, "n1", "tok1")
	m2 := testMember(clusterID, "n2", "tok2")
	m3 := testMember(clusterID, "n3", "tok3")

	wal2, err := qlog.Open(t.TempDir() + "/wal2")
	if err != nil {
		t.Fatal(err)
	}
	defer wal2.Close()
	mat2, err := materializer.Open(t.TempDir()+"/mat2.db", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat2.Close()

	var n2Mu sync.Mutex
	var n2SeenValueLens []int

	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{m1, m2, m3}}
	allowCheckpoint := func(context.Context, quepaxa.CheckpointSeal) error { return nil }
	core2, err := quepaxa.New(quepaxa.Config{
		NodeID: "n2", Cluster: cluster, WAL: wal2, Transport: unavailableTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	core2.SetCheckpointValidator(allowCheckpoint)
	srv2 := NewServer(core2, mat2, clusterID, true, nil)
	defer srv2.Close()
	ps2 := &PeerServer{server: srv2, members: map[quepaxa.NodeID]quepaxa.Member{"n1": m1, "n2": m2, "n3": m3}}

	addr2, stop2 := startSpyLearnedPeer(t, clusterID, "n2", "tok2", func(req *peerfb.RequestT) (*peerfb.ResponseT, uint16, error) {
		if req.Operation == peerfb.OperationLearned && req.Decision != nil && req.Decision.Proposal != nil {
			n2Mu.Lock()
			n2SeenValueLens = append(n2SeenValueLens, len(req.Decision.Proposal.Value))
			n2Mu.Unlock()
		}
		resp, err := ps2.handle(ctx, m1.PublicKey[:], req)
		if errors.Is(err, errPeerValueMissing) {
			return nil, peerErrorValueMissing, err
		}
		return resp, 0, err
	})
	defer stop2()

	// n3 spy fails OperationLearned so SendDecision must obtain quorum via n2.
	addr3, stop3 := startSpyLearnedPeer(t, clusterID, "n3", "tok3", func(req *peerfb.RequestT) (*peerfb.ResponseT, uint16, error) {
		return nil, peerErrorQuorum, quepaxa.ErrQuorumUnavailable
	})
	defer stop3()

	cluster.Members[1].PeerURL = "quic://" + addr2
	cluster.Members[2].PeerURL = "quic://" + addr3

	tr1 := NewTransport(clusterID, "n1", &cluster, "tok1")
	defer tr1.Close()

	wal1, err := qlog.Open(t.TempDir() + "/wal1")
	if err != nil {
		t.Fatal(err)
	}
	defer wal1.Close()
	tempWal2, err := qlog.Open(t.TempDir() + "/tempwal2")
	if err != nil {
		t.Fatal(err)
	}
	defer tempWal2.Close()
	tempCore2, err := quepaxa.New(quepaxa.Config{NodeID: "n2", Cluster: cluster, WAL: tempWal2, Transport: unavailableTransport{}})
	if err != nil {
		t.Fatal(err)
	}
	tempWal3, err := qlog.Open(t.TempDir() + "/tempwal3")
	if err != nil {
		t.Fatal(err)
	}
	defer tempWal3.Close()
	tempCore3, err := quepaxa.New(quepaxa.Config{NodeID: "n3", Cluster: cluster, WAL: tempWal3, Transport: unavailableTransport{}})
	if err != nil {
		t.Fatal(err)
	}

	certTr := &hashRefCertTransport{
		cores:       map[quepaxa.NodeID]*quepaxa.Core{"n2": core2, "n3": tempCore3},
		allowRecord: map[quepaxa.NodeID]bool{"n2": true},
	}
	core1, err := quepaxa.New(quepaxa.Config{
		NodeID: "n1", Cluster: cluster, WAL: wal1, Transport: certTr,
	})
	if err != nil {
		t.Fatal(err)
	}
	core1.SetCheckpointValidator(allowCheckpoint)

	certify := func(payload []byte) quepaxa.Decision {
		t.Helper()
		slot, _, err := core1.ProposeCertified(ctx, payload)
		if err != nil {
			t.Fatalf("ProposeCertified: %v", err)
		}
		cv, ok := core1.CertifiedValue(slot)
		if !ok {
			t.Fatal("missing certified value")
		}
		_, dec, err := quepaxa.DecodeCertificate(cv.Certificate)
		if err != nil {
			t.Fatalf("DecodeCertificate: %v", err)
		}
		dec.Proposal.Value = cv.Value
		return dec
	}

	// Case 1: n2 recorded slot 1 -> HydrateLocalValue hits -> SendDecision sends hash-ref (0 bytes) to n2.
	item1, err := types.EncodeKVBatchItem(types.KVCommand{RequestID: "hr-1", Operation: "put", Key: "k1", Value: bytes.Repeat([]byte("a"), 2048)})
	if err != nil {
		t.Fatal(err)
	}
	decision1 := certify(types.AssembleKVBatch([][]byte{item1}))
	if err := tr1.SendDecision(ctx, decision1); err != nil {
		t.Fatalf("SendDecision hash-ref hit: %v", err)
	}
	n2Mu.Lock()
	gotN2 := append([]int(nil), n2SeenValueLens...)
	n2SeenValueLens = nil
	n2Mu.Unlock()
	if len(gotN2) != 1 || gotN2[0] != 0 {
		t.Fatalf("n2 recorder expected 1 hash-ref Learned (len=0), got %v", gotN2)
	}
	deadline := time.Now().Add(3 * time.Second)
	for mat2.Tip() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if core2.Tip() != 1 || mat2.Tip() != 1 {
		t.Fatalf("n2 did not hydrate/apply slot 1: coreTip=%d matTip=%d", core2.Tip(), mat2.Tip())
	}

	// Case 2: Cache miss on n2 -> peerErrorValueMissing -> lazy full-frame retry succeeds.
	certTr.mu.Lock()
	certTr.cores["n2"] = tempCore2
	certTr.mu.Unlock()
	item2, err := types.EncodeKVBatchItem(types.KVCommand{RequestID: "hr-2", Operation: "put", Key: "k2", Value: bytes.Repeat([]byte("b"), 2048)})
	if err != nil {
		t.Fatal(err)
	}
	payload2 := types.AssembleKVBatch([][]byte{item2})
	decision2 := certify(payload2)
	if err := tr1.SendDecision(ctx, decision2); err != nil {
		t.Fatalf("SendDecision miss fallback: %v", err)
	}
	n2Mu.Lock()
	gotN2 = append([]int(nil), n2SeenValueLens...)
	n2SeenValueLens = nil
	n2Mu.Unlock()
	if len(gotN2) != 2 || gotN2[0] != 0 || gotN2[1] != len(payload2) {
		t.Fatalf("n2 miss fallback expected [0, %d], got %v", len(payload2), gotN2)
	}
	if core2.Tip() != 2 {
		t.Fatalf("n2 core tip=%d, want 2 after fallback", core2.Tip())
	}

	// Case 2b: Non-recorder peer (n2 NOT in Summaries) receives full payload directly on first attempt.
	certTr.mu.Lock()
	certTr.allowRecord = map[quepaxa.NodeID]bool{"n3": true}
	certTr.mu.Unlock()
	item2b, err := types.EncodeKVBatchItem(types.KVCommand{RequestID: "hr-2b", Operation: "put", Key: "k2b", Value: bytes.Repeat([]byte("c"), 1024)})
	if err != nil {
		t.Fatal(err)
	}
	payload2b := types.AssembleKVBatch([][]byte{item2b})
	decision2b := certify(payload2b)
	if err := tr1.SendDecision(ctx, decision2b); err != nil {
		t.Fatalf("SendDecision non-recorder: %v", err)
	}
	n2Mu.Lock()
	gotN2 = append([]int(nil), n2SeenValueLens...)
	n2SeenValueLens = nil
	n2Mu.Unlock()
	if len(gotN2) != 1 || gotN2[0] != len(payload2b) {
		t.Fatalf("non-recorder n2 expected [%d], got %v", len(payload2b), gotN2)
	}
	if core2.Tip() != 3 {
		t.Fatalf("n2 core tip=%d, want 3 after non-recorder", core2.Tip())
	}

	// Case 3: Control slot (CheckpointSeal) skips hash-ref even when n2 is a recorder.
	certTr.mu.Lock()
	certTr.cores["n2"] = core2
	certTr.allowRecord = map[quepaxa.NodeID]bool{"n2": true}
	certTr.mu.Unlock()
	prefix3, ok := core1.PrefixHash(3)
	if !ok {
		t.Fatal("missing prefix hash for slot 3")
	}
	nextOrder, followingOrder, err := core1.CheckpointLeaderOrders(3)
	if err != nil {
		t.Fatalf("CheckpointLeaderOrders: %v", err)
	}
	seal := quepaxa.CheckpointSeal{
		ConfigID: core1.ConfigID(), Index: 3, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: prefix3,
		NextLeaderOrder: nextOrder, FollowingLeaderOrder: followingOrder,
	}
	if err := core1.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatalf("core1.PrepareCheckpoint: %v", err)
	}
	if err := core2.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatalf("core2.PrepareCheckpoint: %v", err)
	}
	sealBytes, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	decision3 := certify(sealBytes)
	if err := tr1.SendDecision(ctx, decision3); err != nil {
		t.Fatalf("SendDecision checkpoint seal: %v", err)
	}
	n2Mu.Lock()
	gotN2 = append([]int(nil), n2SeenValueLens...)
	n2Mu.Unlock()
	if len(gotN2) != 1 || gotN2[0] != len(sealBytes) {
		t.Fatalf("control decision should skip hash-ref: got %v, want [%d]", gotN2, len(sealBytes))
	}
}

func TestMutationBatcherDualLaneAndAsyncPipelining(t *testing.T) {
	t.Run("non-hol-blocking-and-lane-isolation", func(t *testing.T) {
		beforeAckEntered := make(chan struct{})
		beforeAckRelease := make(chan struct{})
		var mixedErr atomic.Bool
		b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
			cmds, ok, err := types.DecodeSQLBatch(value)
			if err != nil || !ok {
				mixedErr.Store(true)
				return 0, fmt.Errorf("bad batch: %v", err)
			}
			hasAsync, hasSync := false, false
			for _, cmd := range cmds {
				if len(cmd.RequestID) > 0 && cmd.RequestID[0] == 'a' {
					hasAsync = true
				} else {
					hasSync = true
				}
			}
			if hasAsync && hasSync {
				mixedErr.Store(true)
			}
			if hasSync {
				select {
				case <-beforeAckEntered:
				default:
					close(beforeAckEntered)
				}
				select {
				case <-beforeAckRelease:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}
			return 1, nil
		}, nil)
		b.enableAsyncPipeline()
		defer b.Close()

		syncDone := make(chan error, 1)
		go func() {
			_, err := b.submit(WithBeforeAckWrite(context.Background()), types.SQLCommand{RequestID: "sync-1", SQL: "SELECT 1"})
			syncDone <- err
		}()
		select {
		case <-beforeAckEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("before-ack batch did not enter propose")
		}

		// Async writes must complete while before-ack is blocked!
		for i := range 8 {
			ctx, cancel := context.WithTimeout(WithAsyncWrite(context.Background()), 2*time.Second)
			_, err := b.submit(ctx, types.SQLCommand{RequestID: fmt.Sprintf("async-%d", i), SQL: "SELECT 1"})
			cancel()
			if err != nil {
				t.Fatalf("async write %d blocked behind before-ack: %v", i, err)
			}
		}
		if mixedErr.Load() {
			t.Fatal("batcher mixed async and before-ack items in the same batch")
		}
		close(beforeAckRelease)
		if err := <-syncDone; err != nil {
			t.Fatalf("before-ack write failed: %v", err)
		}
	})

	t.Run("8-inflight-async-pipelining", func(t *testing.T) {
		var active atomic.Int32
		var peak atomic.Int32
		entered := make(chan struct{}, maxInflightBatches)
		allEight := make(chan struct{})
		release := make(chan struct{})
		b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
			entered <- struct{}{}
			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			if cur == maxInflightBatches {
				select {
				case <-allEight:
				default:
					close(allEight)
				}
			}
			defer active.Add(-1)
			select {
			case <-release:
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}, nil)
		b.enableAsyncPipeline()
		defer b.Close()

		var wg sync.WaitGroup
		errs := make(chan error, maxInflightBatches)
		for i := range maxInflightBatches {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, err := b.submit(WithAsyncWrite(context.Background()), types.SQLCommand{
					RequestID: fmt.Sprintf("pipe-%d", idx),
					SQL:       "INSERT INTO t VALUES (?)",
					Args:      []any{idx},
				})
				errs <- err
			}(i)
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatalf("worker %d did not enter propose", i)
			}
		}
		select {
		case <-allEight:
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatalf("async batcher did not pipeline %d concurrent batches; peak=%d", maxInflightBatches, peak.Load())
		}
		close(release)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("pipelined async write failed: %v", err)
			}
		}
	})

	t.Run("multi-item-async-burst-never-waits-5ms-for-completed-or-before-ack", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			dispatched := make(chan []byte, 8)
			release := make(chan struct{})
			b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
				dispatched <- value
				select {
				case <-release:
					return 1, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}, nil)
			b.enableAsyncPipeline()
			defer b.Close()

			submit := func(ctx context.Context, id string) <-chan error {
				ch := make(chan error, 1)
				go func() {
					_, err := b.submit(ctx, types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
					ch <- err
				}()
				return ch
			}

			// 1. Block a BeforeAck batch inside propose.
			ba := submit(WithBeforeAckWrite(context.Background()), "ba-block")
			synctest.Wait()
			<-dispatched

			// 2. Submit one async batch (#1) and block it inside propose too (inflightAsync == 1).
			a1 := submit(WithAsyncWrite(context.Background()), "a1-solo")
			synctest.Wait()
			<-dispatched

			// 3. Submit a multi-item async burst (#2) while both BeforeAck and async #1 are blocked.
			// With inflightAsync > 0, collectionDemand returns (true, nil): b.run waits <= maxAdaptiveLinger (250us)
			// to coalesce the burst, NEVER waiting 5ms (maxOldestQueueAge) on b.completed!
			start := time.Now()
			a2 := submit(WithAsyncWrite(context.Background()), "a2-1")
			a3 := submit(WithAsyncWrite(context.Background()), "a2-2")
			synctest.Wait()
			time.Sleep(maxAdaptiveLinger)
			synctest.Wait()
			select {
			case batch2 := <-dispatched:
				if elapsed := time.Since(start); elapsed >= maxOldestQueueAge {
					t.Fatalf("multi-item async burst waited %v (>= %v) on b.completed/BeforeAck", elapsed, maxOldestQueueAge)
				}
				if cmds, ok, err := types.DecodeSQLBatch(batch2); err != nil || !ok || len(cmds) != 2 {
					t.Fatalf("unexpected second async burst: cmds=%v err=%v", cmds, err)
				}
			default:
				t.Fatalf("multi-item async burst stalled past maxAdaptiveLinger (%v)", maxAdaptiveLinger)
			}

			close(release)
			for _, ch := range []<-chan error{ba, a1, a2, a3} {
				if err := <-ch; err != nil {
					t.Fatalf("submit err: %v", err)
				}
			}
		})
	})

	t.Run("fair-alternation-prevents-before-ack-starvation", func(t *testing.T) {
		var sawSync atomic.Bool
		releaseWorkers := make(chan struct{})
		gate := make(chan struct{}, 1)
		b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
			cmds, ok, err := types.DecodeSQLBatch(value)
			if err == nil && ok {
				for _, cmd := range cmds {
					if cmd.RequestID == "sync-priority" {
						sawSync.Store(true)
					}
				}
			}
			gate <- struct{}{}
			time.Sleep(2 * time.Millisecond)
			<-gate
			return 1, nil
		}, nil)
		b.enableAsyncPipeline()
		defer b.Close()
		defer close(releaseWorkers)

		b.singleton = func(c types.SQLCommand) bool { return c.Migration != nil }

		// Pre-populate asyncInput with many separate singletons so asyncInput is always non-empty.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var asyncWG sync.WaitGroup
		for i := range 32 {
			asyncWG.Add(1)
			go func(idx int) {
				defer asyncWG.Done()
				_, _ = b.submit(WithAsyncWrite(ctx), types.SQLCommand{
					RequestID: fmt.Sprintf("a-%d", idx),
					SQL:       "SELECT 1",
					Migration: &types.SQLMigration{Version: int64(idx + 1), Name: "m", Checksum: "c"},
				})
			}(i)
		}
		time.Sleep(5 * time.Millisecond)
		syncCtx, syncCancel := context.WithTimeout(WithBeforeAckWrite(context.Background()), 2*time.Second)
		defer syncCancel()
		if _, err := b.submit(syncCtx, types.SQLCommand{RequestID: "sync-priority", SQL: "SELECT 1"}); err != nil {
			t.Fatalf("before-ack starved behind async queue: %v", err)
		}
		if !sawSync.Load() {
			t.Fatal("before-ack item was not dispatched")
		}
		asyncWG.Wait()
	})

	t.Run("close-drains-both-lanes", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
			return 0, ErrNotReady
		}, nil)
		b.enableAsyncPipeline()

		var released atomic.Int32
		submit := func(ctx context.Context, id string) <-chan error {
			ch := make(chan error, 1)
			lease := &mutationLease{release: func() { released.Add(1) }}
			go func() {
				_, err := b.submit(ctx, types.SQLCommand{RequestID: id, SQL: "SELECT 1"}, lease)
				ch <- err
			}()
			return ch
		}
		// Fill all 8 workers so subsequent items queue in input and asyncInput.
		var inflightChans []<-chan error
		for i := range maxInflightBatches {
			inflightChans = append(inflightChans, submit(WithAsyncWrite(context.Background()), fmt.Sprintf("w-%d", i)))
			time.Sleep(500 * time.Microsecond)
		}
		<-entered
		time.Sleep(5 * time.Millisecond)

		queuedSync := submit(WithBeforeAckWrite(context.Background()), "q-sync")
		queuedAsync := submit(WithAsyncWrite(context.Background()), "q-async")
		time.Sleep(5 * time.Millisecond)

		closeDone := make(chan struct{})
		go func() {
			b.Close()
			close(closeDone)
		}()
		if err := <-queuedSync; !errors.Is(err, ErrNotReady) {
			t.Fatalf("queued sync err=%v, want ErrNotReady", err)
		}
		if err := <-queuedAsync; !errors.Is(err, ErrNotReady) {
			t.Fatalf("queued async err=%v, want ErrNotReady", err)
		}
		close(release)
		<-closeDone
		for _, ch := range inflightChans {
			<-ch
		}
		b.budgetMu.Lock()
		qn, qb := b.queuedN, b.queuedByte
		b.budgetMu.Unlock()
		if qn != 0 || qb != 0 || released.Load() != int32(maxInflightBatches+2) {
			t.Fatalf("leak after Close: queuedN=%d queuedByte=%d released=%d", qn, qb, released.Load())
		}
	})
}

func TestQUICFastPathAndPooling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	members := []quepaxa.Member{testMember("cluster", "n1", "secret1"), testMember("cluster", "n2", "secret2")}
	core := mustCore(t, "n1", members, nil, nil)
	mat, err := materializer.Open(t.TempDir()+"/state.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	srv := NewServer(core, mat, "cluster", true, nil)
	defer srv.Close()
	srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })
	peer, err := StartPeerServer(ctx, "127.0.0.1:0", srv, members, "secret1", "admin")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	members[0].PeerURL = "quic://" + peer.Addr()

	tr := NewTransport("cluster", "n2", &quepaxa.Cluster{Members: members}, "secret2")
	defer tr.Close()

	// Sequential warm-up + concurrent fast-path reads.
	if _, err := tr.ReadTip(ctx, "n1"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if _, err := tr.ReadTip(context.Background(), "n1"); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	pc := tr.peers["n1"]
	h := pc.fast.Load()
	if h == nil || h.refs.Load() != 0 || h.retired.Load() {
		t.Fatalf("unexpected fast handle state: %+v", h)
	}
	if tr.connectionsCreated.Load() != 1 || tr.connectionsReused.Load() < 80 || tr.connectionRequests.Load() != 0 {
		t.Fatalf("created=%d reused=%d active_reqs=%d", tr.connectionsCreated.Load(), tr.connectionsReused.Load(), tr.connectionRequests.Load())
	}

	// Simulate an active stream during invalidateHandle: must stay open until releaseHandle drops refs to 0.
	_, h2, _, err := tr.connectionDiagnosticHandle(ctx, "n1")
	if err != nil || h2 != h {
		t.Fatalf("connectionDiagnosticHandle err=%v same=%t", err, h2 == h)
	}
	tr.invalidateHandle("n1", h)
	if h.conn.Context().Err() != nil {
		t.Fatal("invalidated handle closed while ref was held")
	}
	tr.releaseHandle("n1", h)
	select {
	case <-h.conn.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("invalidated handle did not close after last release")
	}
}

func TestArchiveBacklogCheckHookAndBypass(t *testing.T) {
	ctx := context.Background()
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	mat, err := materializer.Open(t.TempDir()+"/state.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	srv := NewServer(core, mat, "cluster", true, nil)
	defer srv.Close()
	srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })

	// Seed table & KV key before installing backlog check.
	if _, err := srv.Execute(ctx, ExecuteRequest{RequestID: "init-sql", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.KVPut(ctx, KVMutationRequest{RequestID: "init-kv", Key: "k", Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}

	var checkCalls atomic.Int32
	srv.SetArchiveBacklogCheck(func(context.Context) error {
		checkCalls.Add(1)
		return ErrOverloaded
	})

	// Foreground async/default mutations must be rejected by backlog check.
	if _, err := srv.Execute(ctx, ExecuteRequest{RequestID: "blocked-sql", SQL: "INSERT INTO items VALUES(1)"}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("Execute err=%v, want ErrOverloaded", err)
	}
	if _, err := srv.KVPut(ctx, KVMutationRequest{RequestID: "blocked-kv", Key: "k2", Value: []byte("v2")}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("KVPut err=%v, want ErrOverloaded", err)
	}
	if _, err := srv.GraphExecute(ctx, types.GraphCommand{RequestID: "blocked-graph", Cypher: "CREATE (:Node)"}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("GraphExecute err=%v, want ErrOverloaded", err)
	}
	if _, err := srv.NotifyPublish(ctx, types.NotifyCommand{RequestID: "blocked-notify", Topic: "t", Payload: []byte("p")}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("NotifyPublish err=%v, want ErrOverloaded", err)
	}
	if _, err := srv.AdmitMigration(ctx, 1, "m1", []types.SQLStatement{{SQL: "SELECT 1"}}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("AdmitMigration err=%v, want ErrOverloaded", err)
	}

	beforeBypass := checkCalls.Load()

	// Reads, Resolve*, RequestStatus, ProposeControl, and WithBeforeAckWrite must NOT be blocked.
	if _, err := srv.Query(ctx, QueryRequest{SQL: "SELECT id FROM items"}); err != nil {
		t.Fatalf("Query blocked: %v", err)
	}
	if _, err := srv.KVGet(ctx, KVGetRequest{Key: "k"}); err != nil {
		t.Fatalf("KVGet blocked: %v", err)
	}
	if _, err := srv.GraphQuery(ctx, GraphQueryRequest{Cypher: "MATCH (n) RETURN count(n)"}); err != nil {
		t.Fatalf("GraphQuery blocked: %v", err)
	}
	if _, err := srv.ResolveExecute(ctx, ExecuteRequest{RequestID: "init-sql", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatalf("ResolveExecute blocked: %v", err)
	}
	if _, err := srv.RequestStatus(ctx, RequestStatusRequest{Kind: "sql", RequestID: "init-sql"}); err != nil {
		t.Fatalf("RequestStatus blocked: %v", err)
	}
	barrierVal := types.EncodeReadBarrier([16]byte{1})
	if _, err := srv.ProposeControl(ctx, barrierVal); err != nil {
		t.Fatalf("ProposeControl blocked: %v", err)
	}
	if _, err := srv.Execute(WithBeforeAckWrite(ctx), ExecuteRequest{RequestID: "before-ack-ok", SQL: "INSERT INTO items VALUES(1)"}); err != nil {
		t.Fatalf("WithBeforeAckWrite Execute blocked: %v", err)
	}
	if checkCalls.Load() != beforeBypass {
		t.Fatalf("non-foreground/before-ack path invoked backlog check (%d -> %d)", beforeBypass, checkCalls.Load())
	}
}

func TestServerSQLSinglePassEncodingAndReceipt(t *testing.T) {
	cmds := []types.SQLCommand{
		{RequestID: "s1", SQL: "INSERT INTO t VALUES (?)", Args: []any{int64(42)}, WantRows: true},
		{
			RequestID: "s2",
			Statements: []types.SQLStatement{
				{SQL: "INSERT INTO t VALUES (1)"},
				{SQL: "SELECT * FROM t", WantRows: true},
			},
		},
		{
			RequestID:  "s3",
			Statements: []types.SQLStatement{{SQL: "CREATE TABLE m(id INTEGER PRIMARY KEY)"}},
			Migration:  &types.SQLMigration{Version: 1, Name: "init", Checksum: "abc"},
		},
	}
	for _, cmd := range cmds {
		wantEnc, err := encodeSQLCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		wantFP, err := types.SQLFingerprint(cmd)
		if err != nil {
			t.Fatal(err)
		}
		gotEnc, gotFP, err := encodeSQLCommandWithFingerprint(cmd)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotEnc, wantEnc) || gotFP != wantFP {
			t.Fatalf("mismatch for %s", cmd.RequestID)
		}
	}

	ctx := context.Background()
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	mat, err := materializer.Open(t.TempDir()+"/state.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	srv := NewServer(core, mat, "cluster", true, nil)
	defer srv.Close()
	srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })
	if _, err := srv.Execute(ctx, ExecuteRequest{RequestID: "ddl", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatal(err)
	}
	resp, err := srv.ExecuteReturning(ctx, ExecuteRequest{RequestID: "ins", SQL: "INSERT INTO t VALUES (7) RETURNING id"})
	if err != nil || resp.Status != types.MutationCommitted || resp.Slot == 0 || len(resp.Statements) != 1 || len(resp.Statements[0].Rows) != 1 || resp.Statements[0].Rows[0][0] != int64(7) {
		t.Fatalf("unexpected ExecuteReturning response: %+v err=%v", resp, err)
	}
}
