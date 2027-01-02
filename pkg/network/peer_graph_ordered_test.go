//go:build rhiza_local_testhooks

package network

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

// Certify without broadcasting Learned so the test controls n2's only apply.
func graphLearnedRequest(t *testing.T, ctx context.Context, p *foregroundAPIPeers, addr string) (*Transport, *peerfb.RequestT) {
	t.Helper()
	value, err := types.EncodeGraphBatch([]types.GraphCommand{
		{RequestID: "a", Cypher: "CREATE (:Item {id: 'a'})"},
		{RequestID: "b", Cypher: "CREATE (:Item {id: 'b'})"},
	})
	if err != nil {
		t.Fatal(err)
	}
	slot, _, err := p.cores["n1"].ProposeCertified(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	certified, ok := p.cores["n1"].CertifiedValue(slot)
	if !ok {
		t.Fatal("missing certified decision")
	}
	_, decision, err := quepaxa.DecodeCertificate(certified.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	decision.Proposal.Value = certified.Value
	cluster := p.config
	cluster.Members = slices.Clone(cluster.Members)
	cluster.Members[1].PeerURL = "quic://" + addr
	tr := NewTransport("foreground-api", "n1", &cluster, "foreground-voter-n1")
	t.Cleanup(func() { tr.Close() })
	req := tr.request(peerfb.OperationLearned)
	req.Decision = decisionToWire(decision)
	return tr, req
}

func TestQUICLearnedGraphCustomConnContext(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	for _, srv := range p.servers {
		srv.SetSyncLearnedApply(true)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	socket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	var called atomic.Bool
	type key struct{}
	listener := &quic.Transport{Conn: socket, ConnContext: func(parent context.Context, _ *quic.ClientInfo) (context.Context, error) {
		called.Store(true)
		return context.WithValue(parent, key{}, true), nil
	}}
	defer listener.Close()
	peer, err := StartPeerServerOnTransport(ctx, listener, p.servers["n2"], p.config.Members, "foreground-voter-n2", "foreground-admin")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	tr, req := graphLearnedRequest(t, ctx, p, peer.Addr())
	var ordered atomic.Bool
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-callback" || event == "materializer:graph:ordered-group" {
			ordered.Store(true)
		}
	})
	defer restore()
	if _, err := tr.callContext(ctx, "n2", req); err != nil {
		t.Fatal(err)
	}
	m := p.materials["n2"]
	if !called.Load() || peer.trustStream || ordered.Load() || m.Tip() != req.Decision.Slot {
		t.Fatalf("hook=%t trusted=%t ordered=%t tip=%d", called.Load(), peer.trustStream, ordered.Load(), m.Tip())
	}
	for _, id := range []string{"a", "b"} {
		receipt, found, err := m.GraphMutationReceipt(ctx, id)
		if err != nil || !found || !receipt.Applied || receipt.Status != types.MutationCommitted {
			t.Fatalf("sequential receipt %s: %+v found=%t err=%v", id, receipt, found, err)
		}
	}
}

func TestQUICLearnedGraphRemoteCancellation(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	for _, srv := range p.servers {
		srv.SetSyncLearnedApply(true)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cert, err := peerCertificate("foreground-api", "n2", "foreground-voter-n2")
	if err != nil {
		t.Fatal(err)
	}
	// Accept explicitly to observe the server stream's cancellation before
	// returning from the ordered callback, then use the real Learned handler.
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{peerALPN},
		Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequestClientCert,
	}, newPeerQUICConfig(peerIdleTimeout()))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	tr, req := graphLearnedRequest(t, ctx, p, listener.Addr().String())
	conn, err := tr.connection(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	defer tr.release("n2", conn)
	remote, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.CloseWithError(0, "test complete")
	client, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CancelRead(0)
	if err := writeFramedPeerMessage(client, encodePeerRequestFrame(req)); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	server, err := remote.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	var canceled, applyCanceled atomic.Bool
	restore := localtesthooks.Set(func(event string) {
		if strings.HasPrefix(event, "network:learned:phase=handler-result:node=n2:sender=n1:") && strings.Contains(event, context.Canceled.Error()) {
			applyCanceled.Store(true)
		}
		if event == "materializer:graph:ordered-callback" && calls.Add(1) == 2 {
			client.CancelRead(1)
			select {
			case <-server.Context().Done():
				canceled.Store(errors.Is(server.Context().Err(), context.Canceled))
			case <-ctx.Done():
				t.Error("server did not observe remote cancellation")
			}
		}
	})
	defer restore()
	peer := p.peerServers[1]
	peer.serveStream(remote, server)
	m := p.materials["n2"]
	if !canceled.Load() || !applyCanceled.Load() || m.Tip() != 0 {
		t.Fatalf("stream canceled=%t apply canceled=%t tip=%d", canceled.Load(), applyCanceled.Load(), m.Tip())
	}
	for _, id := range []string{"a", "b"} {
		if _, found, err := m.GraphMutationReceipt(ctx, id); err != nil || found {
			t.Fatalf("receipt %s after remote cancellation: found=%t err=%v", id, found, err)
		}
	}
}

func TestQUICLearnedGraphOrderedGroup(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	for _, srv := range p.servers {
		srv.SetSyncLearnedApply(true)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	commands := []types.GraphCommand{
		{RequestID: "a", Cypher: "CREATE (:Item {id: 'a'})"},
		{RequestID: "b", Cypher: "CREATE (:Item {id: 'b'})"},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	var groups atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-group" {
			groups.Add(1)
		}
	})
	defer restore()
	// Core.Propose sends Learned but never applies to the local materializer.
	slot, _, err := p.cores["n1"].Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	if groups.Load() == 0 || p.materials["n1"].Tip() != 0 {
		t.Fatal("expected an ordered group on a remote learner")
	}
	for _, id := range []quepaxa.NodeID{"n2", "n3"} {
		m := p.materials[id]
		if m.Tip() != uint64(slot) {
			continue
		}
		for _, command := range commands {
			receipt, found, err := m.GraphMutationReceipt(ctx, command.RequestID)
			if err != nil || !found || !receipt.Applied || receipt.Status != types.MutationCommitted || receipt.Slot != uint64(slot) {
				t.Fatalf("remote receipt: %+v, found=%v err=%v", receipt, found, err)
			}
		}
		result, err := m.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id", nil)
		if err != nil || len(result.Rows) != 2 {
			t.Fatalf("remote graph without schema setup: rows=%v err=%v", result.Rows, err)
		}
		return
	}
	t.Fatal("no learner applied the certified batch")
}

func TestQUICApplyCancellationIsSynchronous(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tr := p.transports[0]
	conn, err := tr.connection(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	defer tr.release("n2", conn)
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CancelRead(0)
	apply := safeapply.QUICStream(stream)
	if !safeapply.IsTrusted(apply) || apply.Done() != stream.Context().Done() || apply.Err() != nil {
		t.Fatal("stream cancellation was detached")
	}
	value, err := types.EncodeGraphBatch([]types.GraphCommand{
		{RequestID: "first", Cypher: "CREATE (:Item {id: 'first'})"},
		{RequestID: "last", Cypher: "CREATE (:Item {id: 'last'})"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-callback" && calls.Add(1) == 2 {
			stream.CancelWrite(1)
		}
	})
	defer restore()
	m := p.materials["n1"]
	if err := m.Apply(apply, 1, value); !errors.Is(err, context.Canceled) {
		t.Fatalf("apply error=%v, want cancellation", err)
	}
	if !errors.Is(apply.Err(), context.Canceled) || apply.Err() != stream.Context().Err() {
		t.Fatalf("cancellation was not synchronous: %v", apply.Err())
	}
	if m.Tip() != 0 {
		t.Fatal("canceled group advanced the materialized tip")
	}
	for _, id := range []string{"first", "last"} {
		if _, found, err := m.GraphMutationReceipt(ctx, id); err != nil || found {
			t.Fatalf("receipt after cancellation: found=%v err=%v", found, err)
		}
	}
}
