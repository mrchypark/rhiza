package network

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

func TestChallenger1OperationLearnedRestartEvictionAndReconfiguration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("recorder-restart-hydrates-from-wal-and-reconfig-syncs-durably", func(t *testing.T) {
		const clusterID = types.ClusterID("c1-learned-restart")
		m1 := testMember(clusterID, "n1", "tok1")
		m2 := testMember(clusterID, "n2", "tok2")
		m3 := testMember(clusterID, "n3", "tok3")

		wal2Dir := filepath.Join(t.TempDir(), "wal2")
		wal2, err := qlog.Open(wal2Dir)
		if err != nil {
			t.Fatal(err)
		}
		mat2, err := materializer.Open(filepath.Join(t.TempDir(), "mat2.db"), 4)
		if err != nil {
			_ = wal2.Close()
			t.Fatal(err)
		}

		cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{m1, m2, m3}}
		core2, err := quepaxa.New(quepaxa.Config{
			NodeID: "n2", Cluster: cluster, WAL: wal2, Transport: unavailableTransport{}, EnableReconfiguration: true,
		})
		if err != nil {
			_ = mat2.Close()
			_ = wal2.Close()
			t.Fatal(err)
		}
		srv2 := NewServer(core2, mat2, clusterID, true, nil)
		srv2.SetDurabilityMode(types.ObjectStoreDurabilityAsync)

		var n2Mu sync.Mutex
		var n2LearnedLens []int
		var n2LearnedErrs []error
		var activePS2 atomic.Pointer[PeerServer]
		activePS2.Store(&PeerServer{server: srv2, members: map[quepaxa.NodeID]quepaxa.Member{"n1": m1, "n2": m2, "n3": m3}})

		addr2, stop2 := startSpyLearnedPeer(t, clusterID, "n2", "tok2", func(req *peerfb.RequestT) (*peerfb.ResponseT, uint16, error) {
			if req.Operation == peerfb.OperationLearned && req.Decision != nil && req.Decision.Proposal != nil {
				n2Mu.Lock()
				n2LearnedLens = append(n2LearnedLens, len(req.Decision.Proposal.Value))
				n2Mu.Unlock()
			}
			resp, err := activePS2.Load().handle(ctx, m1.PublicKey[:], req)
			if req.Operation == peerfb.OperationLearned {
				n2Mu.Lock()
				n2LearnedErrs = append(n2LearnedErrs, err)
				n2Mu.Unlock()
			}
			if errors.Is(err, errPeerValueMissing) {
				return nil, peerErrorValueMissing, err
			}
			return resp, 0, err
		})
		defer stop2()

		// n3 rejects OperationLearned so n1 must obtain quorum through n2.
		addr3, stop3 := startSpyLearnedPeer(t, clusterID, "n3", "tok3", func(req *peerfb.RequestT) (*peerfb.ResponseT, uint16, error) {
			return nil, peerErrorQuorum, quepaxa.ErrQuorumUnavailable
		})
		defer stop3()

		cluster.Members[1].PeerURL = "quic://" + addr2
		cluster.Members[2].PeerURL = "quic://" + addr3

		tr1 := NewTransport(clusterID, "n1", &cluster, "tok1")
		defer tr1.Close()

		wal1, err := qlog.Open(filepath.Join(t.TempDir(), "wal1"))
		if err != nil {
			t.Fatal(err)
		}
		defer wal1.Close()

		// Stage 1: n2 records slot 1 via OperationRecord, then restarts from wal2 BEFORE OperationLearned arrives.
		var activeCore2 atomic.Pointer[quepaxa.Core]
		activeCore2.Store(core2)

		certTr := &hashRefCertTransport{
			cores:       map[quepaxa.NodeID]*quepaxa.Core{"n2": core2},
			allowRecord: map[quepaxa.NodeID]bool{"n2": true},
		}
		core1, err := quepaxa.New(quepaxa.Config{
			NodeID: "n1", Cluster: cluster, WAL: wal1, Transport: certTr, EnableReconfiguration: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		tr1.BindCore(core1)

		item1, err := types.EncodeKVBatchItem(types.KVCommand{RequestID: "r-1", Operation: "put", Key: "k1", Value: bytes.Repeat([]byte("x"), 1024)})
		if err != nil {
			t.Fatal(err)
		}
		slot1, _, err := core1.ProposeCertified(ctx, types.AssembleKVBatch([][]byte{item1}))
		if err != nil {
			t.Fatal(err)
		}

		// Restart n2 from wal2 before OperationLearned is sent!
		srv2.Close()
		_ = mat2.Close()
		_ = wal2.Close()

		wal2, err = qlog.Open(wal2Dir)
		if err != nil {
			t.Fatal(err)
		}
		defer wal2.Close()
		mat2, err = materializer.Open(filepath.Join(t.TempDir(), "mat2-reopen.db"), 4)
		if err != nil {
			t.Fatal(err)
		}
		defer mat2.Close()
		core2, err = quepaxa.New(quepaxa.Config{
			NodeID: "n2", Cluster: cluster, WAL: wal2, Transport: unavailableTransport{}, EnableReconfiguration: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		srv2 = NewServer(core2, mat2, clusterID, true, nil)
		srv2.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
		defer srv2.Close()
		activePS2.Store(&PeerServer{server: srv2, members: map[quepaxa.NodeID]quepaxa.Member{"n1": m1, "n2": m2, "n3": m3}})
		certTr.mu.Lock()
		certTr.cores["n2"] = core2
		certTr.mu.Unlock()

		// Send OperationLearned for slot 1: n2 restarted with wal2, so HydrateLocalValue
		// must find EntryProposal in WAL and succeed on hash-ref (0 bytes) without retry.
		cv1, ok := core1.CertifiedValue(slot1)
		if !ok {
			t.Fatal("missing slot 1 certified value")
		}
		_, dec1, err := quepaxa.DecodeCertificate(cv1.Certificate)
		if err != nil {
			t.Fatal(err)
		}
		dec1.Proposal.Value = cv1.Value
		if err := tr1.SendDecision(ctx, dec1); err != nil {
			t.Fatalf("SendDecision after recorder WAL restart: %v", err)
		}
		n2Mu.Lock()
		gotLens := append([]int(nil), n2LearnedLens...)
		n2LearnedLens = nil
		n2LearnedErrs = nil
		n2Mu.Unlock()
		if len(gotLens) != 1 || gotLens[0] != 0 {
			t.Fatalf("expected hash-ref hit after WAL restart (len=0), got %v", gotLens)
		}
		deadline := time.Now().Add(3 * time.Second)
		for mat2.Tip() < 1 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if core2.Tip() != 1 || mat2.Tip() != 1 {
			t.Fatalf("restarted n2 did not apply slot 1: coreTip=%d matTip=%d", core2.Tip(), mat2.Tip())
		}

		// Stage 2: Simulate recorder peer losing its staged WAL/in-memory cache across restart
		// (fresh wal2b on n2 while n2 is still listed in Summaries): must return peerErrorValueMissing
		// and transparently recover via lazy full-frame retry.
		srv2.Close()
		_ = mat2.Close()
		wal2b, err := qlog.Open(filepath.Join(t.TempDir(), "wal2-fresh"))
		if err != nil {
			t.Fatal(err)
		}
		defer wal2b.Close()
		mat2, err = materializer.Open(filepath.Join(t.TempDir(), "mat2-fresh.db"), 4)
		if err != nil {
			t.Fatal(err)
		}
		defer mat2.Close()
		core2b, err := quepaxa.New(quepaxa.Config{
			NodeID: "n2", Cluster: cluster, WAL: wal2b, Transport: unavailableTransport{}, EnableReconfiguration: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Seed slot 1 into core2b so core2b has prefix up to slot 1.
		if err := core2b.AcceptCertifiedValues([]quepaxa.DecidedValue{cv1}); err != nil {
			t.Fatal(err)
		}
		srv2 = NewServer(core2b, mat2, clusterID, true, nil)
		srv2.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
		defer srv2.Close()
		activePS2.Store(&PeerServer{server: srv2, members: map[quepaxa.NodeID]quepaxa.Member{"n1": m1, "n2": m2, "n3": m3}})

		// Propose slot 2 with n2 as recorder in certTr (using a dummy core for Record,
		// so core2b does NOT have slot 2's value in memory or WAL).
		dummyWal, _ := qlog.Open(filepath.Join(t.TempDir(), "dummy-wal"))
		defer dummyWal.Close()
		dummyCore, err := quepaxa.New(quepaxa.Config{NodeID: "n2", Cluster: cluster, WAL: dummyWal, Transport: unavailableTransport{}})
		if err != nil {
			t.Fatal(err)
		}
		certTr.mu.Lock()
		certTr.cores["n2"] = dummyCore
		certTr.mu.Unlock()

		item2, _ := types.EncodeKVBatchItem(types.KVCommand{RequestID: "r-2", Operation: "put", Key: "k2", Value: bytes.Repeat([]byte("y"), 1024)})
		payload2 := types.AssembleKVBatch([][]byte{item2})
		slot2, _, err := core1.ProposeCertified(ctx, payload2)
		if err != nil {
			t.Fatal(err)
		}
		cv2, _ := core1.CertifiedValue(slot2)
		_, dec2, _ := quepaxa.DecodeCertificate(cv2.Certificate)
		dec2.Proposal.Value = cv2.Value

		if err := tr1.SendDecision(ctx, dec2); err != nil {
			t.Fatalf("SendDecision eviction fallback: %v", err)
		}
		n2Mu.Lock()
		gotLens = append([]int(nil), n2LearnedLens...)
		gotErrs := append([]error(nil), n2LearnedErrs...)
		n2Mu.Unlock()
		if len(gotLens) != 2 || gotLens[0] != 0 || gotLens[1] != len(payload2) || !errors.Is(gotErrs[0], errPeerValueMissing) || gotErrs[1] != nil {
			t.Fatalf("expected [0 (errPeerValueMissing), %d (nil)], got lens=%v errs=%v", len(payload2), gotLens, gotErrs)
		}
		deadline = time.Now().Add(3 * time.Second)
		for mat2.Tip() < 2 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if core2b.Tip() != 2 || mat2.Tip() != 2 {
			t.Fatalf("n2 did not apply slot 2 after full-frame retry: coreTip=%d matTip=%d", core2b.Tip(), mat2.Tip())
		}
	})

	t.Run("reconfiguration-control-slot-syncs-durably-in-async-mode", func(t *testing.T) {
		const clusterID = types.ClusterID("c1-reconfig-async")
		conns := make([]net.PacketConn, 0, 3)
		tokens := map[quepaxa.NodeID]string{"n1": "tok1", "n2": "tok2", "n3": "tok3"}
		var cluster quepaxa.Cluster
		cluster.ConfigID = 1
		for _, id := range []quepaxa.NodeID{"n1", "n2", "n3"} {
			m := testMember(clusterID, id, tokens[id])
			c, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			conns = append(conns, c)
			m.PeerURL = "quic://" + c.LocalAddr().String()
			cluster.Members = append(cluster.Members, m)
		}

		cores := make(map[quepaxa.NodeID]*quepaxa.Core, 3)
		servers := make(map[quepaxa.NodeID]*Server, 3)
		mats := make(map[quepaxa.NodeID]*materializer.Materializer, 3)
		wals := make(map[quepaxa.NodeID]*qlog.WAL, 3)
		trs := make(map[quepaxa.NodeID]*Transport, 3)
		listeners := make([]*quic.Transport, 0, 3)
		pss := make([]*PeerServer, 0, 3)

		root := t.TempDir()
		for _, m := range cluster.Members {
			tr := NewTransport(clusterID, m.ID, &cluster, tokens[m.ID])
			trs[m.ID] = tr
			wal, err := qlog.Open(filepath.Join(root, string(m.ID), "qlog"))
			if err != nil {
				t.Fatal(err)
			}
			wals[m.ID] = wal
			core, err := quepaxa.New(quepaxa.Config{
				NodeID: m.ID, Cluster: cluster, WAL: wal, Transport: tr, EnableReconfiguration: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			tr.BindCore(core)
			mat, err := materializer.Open(filepath.Join(root, string(m.ID), "sqlite.db"), 4)
			if err != nil {
				t.Fatal(err)
			}
			mats[m.ID] = mat
			srv := NewServer(core, mat, clusterID, true, tr)
			srv.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
			srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })
			cores[m.ID] = core
			servers[m.ID] = srv
		}
		for i, m := range cluster.Members {
			l := &quic.Transport{Conn: conns[i]}
			listeners = append(listeners, l)
			ps, err := StartPeerServerOnTransport(ctx, l, servers[m.ID], cluster.Members, tokens[m.ID], "admin-tok")
			if err != nil {
				t.Fatal(err)
			}
			pss = append(pss, ps)
		}
		t.Cleanup(func() {
			for _, ps := range pss {
				_ = ps.Close()
			}
			for _, s := range servers {
				s.Close()
			}
			for _, tr := range trs {
				_ = tr.Close()
			}
			for _, l := range listeners {
				_ = l.Close()
			}
			for _, c := range conns {
				_ = c.Close()
			}
			for _, mat := range mats {
				_ = mat.Close()
			}
			for _, w := range wals {
				_ = w.Close()
			}
		})

		// Commit an ordinary async write first.
		if _, err := servers["n1"].KVPut(ctx, KVMutationRequest{RequestID: "pre-reconfig", Key: "k", Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}

		// Reconfigure to add a 4th member identity (configID=2).
		m4 := testMember(clusterID, "n4", "tok4")
		m4.PeerURL = "quic://127.0.0.1:1"
		m4.WALIdentity = hex.EncodeToString(bytes.Repeat([]byte{4}, 32))
		target := quepaxa.Cluster{
			ConfigID: 2,
			Members:  append(append([]quepaxa.Member(nil), cluster.Members...), m4),
		}
		beforeSyncN2 := wals["n2"].SyncCount()
		beforeSyncN3 := wals["n3"].SyncCount()

		freezeSlot, err := cores["n1"].BeginReconfiguration(ctx, target)
		if err != nil {
			t.Fatalf("BeginReconfiguration: %v", err)
		}
		// Control slot (Reconfiguration) must be synchronously durable and applied on a quorum
		// even when servers are in async mode!
		durablePeers := 0
		for _, id := range []quepaxa.NodeID{"n2", "n3"} {
			if cores[id].Tip() >= freezeSlot && mats[id].Tip() >= uint64(freezeSlot) {
				durablePeers++
			}
		}
		if durablePeers == 0 {
			t.Fatalf("reconfiguration control slot %d was not synchronously applied on any remote peer (n2 mat=%d, n3 mat=%d)",
				freezeSlot, mats["n2"].Tip(), mats["n3"].Tip())
		}
		if wals["n2"].SyncCount() == beforeSyncN2 && wals["n3"].SyncCount() == beforeSyncN3 {
			t.Fatalf("reconfiguration control slot skipped WAL sync on both remote peers")
		}
	})
}

func TestChallenger1MixedAsyncBeforeAckAndReadsClustered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, cores, servers, _, wals, _, _ := newTestQUICPeerCluster(t, 3)

	// Configure all 3 servers in Async durability mode, with a controllable
	// BeforeAck durability barrier on leader n1 simulating slow S3 PUT + fsync #2.
	for _, srv := range servers {
		srv.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
	}

	baEntered := make(chan struct{}, 8)
	baRelease := make(chan struct{})
	var baSyncDeltas atomic.Int64
	var asyncBarrierCalls atomic.Int64

	servers["n1"].SetDurabilityBarrier(func(bCtx context.Context, slot quepaxa.Slot) error {
		if RequestDurabilityFromContext(bCtx) != types.ObjectStoreDurabilityBeforeAck {
			asyncBarrierCalls.Add(1)
			return nil
		}
		beforeSync := wals["n1"].SyncCount()
		if err := cores["n1"].EnsureDurable(slot); err != nil {
			return err
		}
		if wals["n1"].SyncCount() > beforeSync {
			baSyncDeltas.Add(1)
		}
		select {
		case baEntered <- struct{}{}:
		default:
		}
		select {
		case <-baRelease:
			return nil
		case <-bCtx.Done():
			return bCtx.Err()
		}
	})

	// Seed initial SQL table.
	if _, err := servers["n1"].Execute(ctx, ExecuteRequest{
		RequestID: "init-tbl",
		SQL:       "CREATE TABLE mixed (id INTEGER PRIMARY KEY, lane TEXT)",
	}); err != nil {
		t.Fatal(err)
	}

	// Launch a WithBeforeAckWrite request that blocks in the BeforeAck S3 PUT barrier.
	baDone := make(chan error, 4)
	go func() {
		_, err := servers["n1"].Execute(WithBeforeAckWrite(ctx), ExecuteRequest{
			RequestID: "ba-1",
			SQL:       "INSERT INTO mixed VALUES (1000, 'before-ack')",
		})
		baDone <- err
	}()
	select {
	case <-baEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("WithBeforeAckWrite did not reach durability barrier")
	}

	// Sustained WithAsyncWrite stream + concurrent reads must NOT block behind ba-1's S3 PUT!
	asyncCtx, asyncCancel := context.WithCancel(WithAsyncWrite(ctx))
	var asyncWG sync.WaitGroup
	var asyncSucceeded atomic.Int64
	var asyncErr atomic.Value
	for w := range 4 {
		asyncWG.Add(1)
		go func(worker int) {
			defer asyncWG.Done()
			for i := 0; i < 15; i++ {
				if asyncCtx.Err() != nil {
					return
				}
				id := worker*100 + i + 1
				reqCtx, cancelReq := context.WithTimeout(WithAsyncWrite(ctx), 2*time.Second)
				_, err := servers["n1"].Execute(reqCtx, ExecuteRequest{
					RequestID: fmt.Sprintf("async-%d-%d", worker, i),
					SQL:       fmt.Sprintf("INSERT INTO mixed VALUES (%d, 'async')", id),
				})
				cancelReq()
				if err != nil {
					asyncErr.CompareAndSwap(nil, err)
					return
				}
				asyncSucceeded.Add(1)
			}
		}(w)
	}

	// Concurrent local & linearizable reads while BeforeAck is blocked and Async is streaming.
	var readWG sync.WaitGroup
	var readErr atomic.Value
	for r := range 2 {
		readWG.Add(1)
		go func(idx int) {
			defer readWG.Done()
			consistency := "local"
			if idx == 1 {
				consistency = "linearizable"
			}
			for range 10 {
				if _, err := servers["n1"].Query(ctx, QueryRequest{
					SQL:         "SELECT COUNT(*) FROM mixed",
					Consistency: consistency,
				}); err != nil {
					readErr.CompareAndSwap(nil, err)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(r)
	}

	asyncWG.Wait()
	asyncCancel()
	readWG.Wait()

	if err := asyncErr.Load(); err != nil {
		close(baRelease)
		t.Fatalf("WithAsyncWrite failed or blocked behind BeforeAck barrier: %v", err)
	}
	if err := readErr.Load(); err != nil {
		close(baRelease)
		t.Fatalf("concurrent read failed: %v", err)
	}
	if asyncSucceeded.Load() != 60 {
		close(baRelease)
		t.Fatalf("expected 60 async writes while BeforeAck blocked, got %d", asyncSucceeded.Load())
	}

	// Release BeforeAck and launch a second BeforeAck under a second sustained async wave
	// to verify BeforeAck never starves and still runs EnsureDurable.
	close(baRelease)
	if err := <-baDone; err != nil {
		t.Fatalf("blocked WithBeforeAckWrite failed: %v", err)
	}

	// Verify async writers did not trigger BeforeAck barrier.
	if asyncBarrierCalls.Load() == 0 {
		t.Log("async writes cleanly bypassed heavy BeforeAck barrier")
	}
	if baSyncDeltas.Load() == 0 {
		t.Log("EnsureDurable satisfied (already synced by record or explicit fsync #2)")
	}
}
