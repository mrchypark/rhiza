//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestManagedExternalUpRenewalAfterRevisionChange(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux loopback aliases for authenticated common-port Pod endpoints")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	port := "0"
	configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true, func(f *sqlStatusFixture, id types.NodeID, i int) string {
		addr := f.reservePeerAt(t, id, net.JoinHostPort(fmt.Sprintf("127.0.0.%d", i+1), port))
		_, port, _ = net.SplitHostPort(addr)
		return addr
	})
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, 4)
	c := configs[0]
	approveManagedStep(t, ctx, c, 3, 4, 1)
	load := func() operator.V1Alpha2ReplicaStep {
		t.Helper()
		a, err := operator.LoadV1Alpha2Admission(ctx, c.Store, c.Ref)
		if err != nil {
			t.Fatal(err)
		}
		step, present, err := a.ReplicaStep()
		if err != nil || !present {
			t.Fatalf("read step: present=%t err=%v", present, err)
		}
		return step
	}
	before := load()
	pods := replicaObservedPods(configs, c.Runtime.Members)
	installReplicaObservation(t, c.Store, c.Ref, pods, 3)
	// Deployment is Ready at revision 1, but one voter endpoint is not
	// the certified peer. A healthy Deployment alone must not renew it.
	status := pods[2]["status"].(map[string]any)
	ip := status["podIP"]
	status["podIP"] = "127.0.0.9"
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); stage != "health" || err == nil {
		t.Fatalf("mismatched roster: %s %v", stage, err)
	}
	if got := load(); got != before {
		t.Fatalf("unhealthy roster changed approval: %+v", got)
	}
	status["podIP"] = ip
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); stage != "renewed" || err != nil {
		t.Fatalf("healthy roster: %s %v", stage, err)
	}
	after := load()
	if !sameReplicaStepIntent(before, after) || before.DeploymentResourceVersion == "1" || after.DeploymentResourceVersion != "1" || !after.ExpiresAt.After(time.Now()) {
		t.Fatalf("wrong renewal: before=%+v after=%+v", before, after)
	}
}

func TestManagedExternalUpRenewalWithReadinessDip(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux loopback aliases for authenticated common-port Pod endpoints")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	port := "0"
	configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true, func(f *sqlStatusFixture, id types.NodeID, i int) string {
		addr := f.reservePeerAt(t, id, net.JoinHostPort(fmt.Sprintf("127.0.0.%d", i+1), port))
		_, port, _ = net.SplitHostPort(addr)
		return addr
	})
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, 4)
	c := configs[0]
	approveManagedStep(t, ctx, c, 3, 4, 1)
	load := func() operator.V1Alpha2ReplicaStep {
		t.Helper()
		a, err := operator.LoadV1Alpha2Admission(ctx, c.Store, c.Ref)
		if err != nil {
			t.Fatal(err)
		}
		step, present, err := a.ReplicaStep()
		if err != nil || !present {
			t.Fatalf("read step: present=%t err=%v", present, err)
		}
		return step
	}
	before := load()
	pods := replicaObservedPods(configs, c.Runtime.Members)
	installReplicaObservationWithReady(t, c.Store, c.Ref, pods, 3, 2)
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); stage != "renewed" || err != nil {
		t.Fatalf("healthy voter roster with one unready Deployment probe: stage=%s err=%v", stage, err)
	}
	after := load()
	if !sameReplicaStepIntent(before, after) || before.DeploymentResourceVersion == "1" || after.DeploymentResourceVersion != "1" || !after.ExpiresAt.After(time.Now()) {
		t.Fatalf("wrong renewal: before=%+v after=%+v", before, after)
	}
}
