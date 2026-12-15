package network

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestLearnerReadFenceQUIC(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var identities []PeerIdentity
	for _, member := range p.config.Members {
		id, err := NewPeerIdentity("foreground-api", member)
		if err != nil {
			t.Fatal(err)
		}
		identities = append(identities, id)
	}
	newReader := func(token string) *Transport {
		t.Helper()
		tr := NewLearnerTransport("foreground-api", "reader", 1, identities, token)
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	}
	reader := newReader("foreground-admin")
	if _, _, err := newReader("wrong").LearnerReadFence(ctx, "n1"); err == nil {
		t.Fatal("accepted wrong admin token")
	}
	if _, err := reader.ReadTip(ctx, "n1"); err == nil {
		t.Fatal("learner voted")
	}
	if _, _, err := p.transports[0].LearnerReadFence(ctx, "n1"); err == nil {
		t.Fatal("voter used learner RPC")
	}
	if slot, hash, err := reader.LearnerReadFence(ctx, "n1"); err != nil || slot != 0 || hash != (quepaxa.ValueHash{}) {
		t.Fatalf("empty fence: %d %x %v", slot, hash, err)
	}

	// Keep n3 out of Learned fan-out until n1 and n2 have certified slot 1.
	if err := p.peerServers[2].Close(); err != nil {
		t.Fatal(err)
	}
	slot, _, err := p.cores["n1"].Propose(ctx, policySQL(t, "CREATE TABLE fenced(id INTEGER PRIMARY KEY)"))
	if err != nil || slot != 1 || p.cores["n2"].Tip() != slot || p.cores["n3"].Tip() != 0 {
		t.Fatalf("quorum setup: slot=%d n2=%d n3=%d err=%v", slot, p.cores["n2"].Tip(), p.cores["n3"].Tip(), err)
	}
	peer, err := StartPeerServerOnTransport(ctx, p.listeners[2], p.servers["n3"], p.config.Members, "foreground-voter-n3", "foreground-admin")
	if err != nil {
		t.Fatal(err)
	}
	p.peerServers[2] = peer
	got, hash, err := reader.LearnerReadFence(ctx, "n3")
	want, ok := p.cores["n1"].PrefixHash(slot)
	if err != nil || got != slot || !ok || hash != want || p.cores["n3"].Tip() != slot {
		t.Fatalf("lagging voter: slot=%d hash=%x err=%v", got, hash, err)
	}
	if _, ok := p.cores["n3"].CertifiedValue(slot); !ok {
		t.Fatal("missing local certificate")
	}
	if _, err := reader.ReadTip(ctx, "n3"); err == nil {
		t.Fatal("learner promoted")
	}
	stale := NewLearnerTransport("foreground-api", "reader", 1, []PeerIdentity{identities[0], identities[2]}, "foreground-admin")
	t.Cleanup(func() { _ = stale.Close() })
	if _, _, err := stale.LearnerReadFence(ctx, "n3"); err == nil {
		t.Fatal("accepted different fixed roster")
	}

	for _, member := range p.peerServers[:2] {
		if err := member.Close(); err != nil {
			t.Fatal(err)
		}
	}
	bounded, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	if _, _, err := reader.LearnerReadFence(bounded, "n3"); err == nil {
		t.Fatal("returned cached or local fence without quorum")
	}
	canceled, abort := context.WithCancel(ctx)
	abort()
	if _, _, err := reader.LearnerReadFence(canceled, "n3"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
}

func TestLearnerReadFenceAdmission(t *testing.T) {
	members := []quepaxa.Member{testMember("cluster", "voter", "voter-token")}
	roster, err := fenceRoster(members)
	if err != nil {
		t.Fatal(err)
	}
	request := peerfb.RequestT{Operation: peerfb.OperationLearnerReadFence, ClusterId: "cluster", SenderId: "reader", ConfigId: 1, AdminToken: "admin", Hash: roster[:]}
	for _, reconfig := range []bool{false, true} {
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		core, err := quepaxa.New(quepaxa.Config{NodeID: "voter", Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}, WAL: wal, EnableReconfiguration: reconfig})
		if err != nil {
			t.Fatal(err)
		}
		server := NewServer(core, nil, "cluster", true, nil)
		defer server.Close()
		p := &PeerServer{server: server, adminToken: "admin"}
		if _, err := p.handle(t.Context(), nil, &request); (err != nil) != reconfig {
			t.Fatalf("reconfig=%t err=%v", reconfig, err)
		}
		if reconfig {
			continue
		}
		for _, mutate := range []func(*peerfb.RequestT){
			func(r *peerfb.RequestT) { r.ClusterId = "another" },
			func(r *peerfb.RequestT) { r.ConfigId++ },
			func(r *peerfb.RequestT) { r.SenderId = "voter" },
			func(r *peerfb.RequestT) { r.AdminToken = "" },
			func(r *peerfb.RequestT) { r.Hash = nil },
			func(r *peerfb.RequestT) { r.From = 1 },
		} {
			bad := request
			mutate(&bad)
			if _, err := p.handle(t.Context(), nil, &bad); err == nil {
				t.Fatal("accepted malformed request")
			}
		}
		if _, err := p.handle(t.Context(), PeerPublicKey("cluster", "voter", "voter-token"), &request); err == nil {
			t.Fatal("accepted peer certificate")
		}
		managed, err := NewServerForPolicy(core, nil, "cluster", true, nil, sqlpolicy.ManagedRequestMaterializationPolicy)
		if err != nil {
			t.Fatal(err)
		}
		defer managed.Close()
		p.server = managed
		if _, err := p.handle(t.Context(), nil, &request); err == nil {
			t.Fatal("accepted managed policy")
		}
	}
}
