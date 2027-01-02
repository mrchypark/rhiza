package operator

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestLiveBlueGreenGenesisRequiresActualMembership(t *testing.T) {
	var pods []object
	var ids []types.NodeID
	var members []network.VoterRecoveryMember
	var bootstrap []V1Alpha2BootstrapMember
	for i, uid := range []string{"a", "b", "c"} {
		ip := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}[i]
		id, err := types.ManagedNodeID(uid)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, types.NodeID(id))
		pods = append(pods, guardRosterPod(uid, ip))
		members = append(members, network.VoterRecoveryMember{NodeID: string(id), PeerURL: "quic://" + ip + ":9090"})
		bootstrap = append(bootstrap, V1Alpha2BootstrapMember{PodUID: uid, Member: quepaxa.Member{ID: id, PeerURL: "quic://" + ip + ":9090"}})
	}
	slices.Sort(ids)
	slices.SortFunc(members, func(a, b network.VoterRecoveryMember) int { return stringsCompare(a.NodeID, b.NodeID) })
	target := V1Alpha2BeforeAckTarget{Bootstrap: V1Alpha2BootstrapPlan{ClusterID: "cluster", Durability: types.ObjectStoreDurabilityBeforeAck, Members: bootstrap}}
	probe := func(_ context.Context, _ object, _ types.ClusterID, id quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{NodeID: string(id), ClusterID: "cluster", Durability: "before-ack", Ready: true, Quorum: true, ConfigID: 7, Members: slices.Clone(members)}, true
	}
	if err := checkLiveBlueGreenMembership(t.Context(), pods, target, ids, "private-token", probe); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*network.VoterRecoveryStatus){func(s *network.VoterRecoveryStatus) { s.ConfigID = 0 }, func(s *network.VoterRecoveryStatus) { s.Members = nil }, func(s *network.VoterRecoveryStatus) { s.ConfigID++ }} {
		bad := func(ctx context.Context, pod object, cluster types.ClusterID, id quepaxa.NodeID, token string) (network.VoterRecoveryStatus, bool) {
			s, ok := probe(ctx, pod, cluster, id, token)
			if str(nested(pod, "metadata", "uid")) == "a" {
				mutate(&s)
			}
			return s, ok
		}
		if err := checkLiveBlueGreenMembership(t.Context(), pods, target, ids, "private-token", bad); err == nil {
			t.Fatal("unverified membership accepted")
		}
	}
	if err := checkLiveBlueGreenMembership(t.Context(), pods, target, nil, "private-token", probe); err == nil {
		t.Fatal("missing roster accepted")
	}
	if err := checkLiveBlueGreenMembership(t.Context(), pods, target, ids, "", probe); err == nil {
		t.Fatal("missing authentication accepted")
	}
}

func TestLiveBlueGreenIncarnationRecheck(t *testing.T) {
	makePod := func() object {
		p := guardRosterPod("a", "10.0.0.1")
		status := asObject(list(nested(p, "status", "containerStatuses"))[0])
		status["containerID"] = "containerd://original"
		status["restartCount"] = float64(0)
		asObject(nested(status, "state", "running"))["startedAt"] = "2026-01-01T00:00:00Z"
		return p
	}
	before := makePod()
	for _, tc := range []struct {
		name  string
		alter func(object)
		valid bool
	}{
		{"stable", func(object) {}, true},
		{"container changed", func(p object) {
			asObject(list(nested(p, "status", "containerStatuses"))[0])["containerID"] = "containerd://new"
		}, false},
		{"restart count", func(p object) {
			asObject(list(nested(p, "status", "containerStatuses"))[0])["restartCount"] = float64(1)
		}, false},
		{"restart time", func(p object) {
			asObject(nested(asObject(list(nested(p, "status", "containerStatuses"))[0]), "state", "running"))["startedAt"] = "changed"
		}, false},
		{"missing id", func(p object) { delete(asObject(list(nested(p, "status", "containerStatuses"))[0]), "containerID") }, false},
		{"bad count", func(p object) { asObject(list(nested(p, "status", "containerStatuses"))[0])["restartCount"] = "0" }, false},
		{"pod replaced", func(p object) { asObject(p["metadata"])["uid"] = "replacement" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var after object
			if err := json.Unmarshal(mustMarshal(before), &after); err != nil {
				t.Fatal(err)
			}
			tc.alter(after)
			if got := liveBlueGreenSameIncarnations([]object{before}, []object{after}); got != tc.valid {
				t.Fatalf("stable=%v", got)
			}
		})
	}
}

func TestLiveBlueGreenStageBindsTrustedStatus(t *testing.T) {
	f, admission := repairTestSetup(t)
	snapshot := admission.status
	var spec V1Alpha2ClusterSpec
	if err := json.Unmarshal(snapshot.object["spec"], &spec); err != nil {
		t.Fatal(err)
	}
	profile := phase9RuntimeProfile()
	stage, err := guardSourceStage(snapshot, spec, profile)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := snapshot.AppliedVoterIDs()
	if err != nil {
		t.Fatal(err)
	}
	w := &guardWriters{kube: f.store.Kube, profile: profile, source: stage}
	if err := validateLiveBlueGreenSourceStage(snapshot, snapshot, w, ids); err != nil {
		t.Fatalf("valid source rejected: %v", err)
	}
	for _, tc := range []struct {
		name  string
		alter func(*guardWriters)
	}{
		{"assignment", func(w *guardWriters) { w.source.Target.Assignment.AssignmentID = "forged" }},
		{"bootstrap", func(w *guardWriters) { w.source.Target.Bootstrap.ClusterID = "forged" }},
		{"deployment", func(w *guardWriters) { w.source.Deployment = "forged" }},
		{"storage root", func(w *guardWriters) { w.source.Target.StorageRoot = "forged" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := *w
			tc.alter(&bad)
			if err := validateLiveBlueGreenSourceStage(snapshot, snapshot, &bad, ids); err == nil {
				t.Fatal("forged stage accepted")
			}
		})
	}
	changed := snapshot
	changed.resourceVersion = "other"
	if err := validateLiveBlueGreenSourceStage(changed, snapshot, w, ids); err == nil {
		t.Fatal("changed RV accepted")
	}
	f.readFail = true
	if err := verifyLiveBlueGreenSourceMembershipWithProbe(t.Context(), w, snapshot, nil); err == nil {
		t.Fatal("unavailable Kubernetes state accepted")
	}
}
