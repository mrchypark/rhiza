//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
)

type guardedOpenKey struct{}

// Let an original consume E0 and submit a real schema command while another
// original is between the before/after observations of its fresh inspection.
func TestGuardedOriginalPeerConsumesDuringE0Inspection(t *testing.T) {
	for _, outcome := range []string{"consumed", "unused", "unavailable"} {
		t.Run(outcome, func(t *testing.T) { runGuardedE0Inspection(t, outcome) })
	}
}

func runGuardedE0Inspection(t *testing.T, outcome string) {
	configs, fixture := sqlClusterForProtocolVoters(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true)
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	entered, resume, learned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	var samples atomic.Int32
	var once sync.Once
	prefix := fmt.Sprintf("network:learned:phase=apply-complete:node=%s:", configs[2].Runtime.NodeID)
	// Only the held original sees the injected stale response or outage.
	unused := repairGateJSON(fixture.obj)
	defer unused.Body.Close()
	var check, checked atomic.Bool
	kube := *configs[2].Store.Kube
	client := *kube.Client
	base := client.Transport
	unavailable := errors.New("injected E0 read unavailable")
	client.Transport = repairGateTransport(func(r *http.Request) (*http.Response, error) {
		if check.Load() && r.Context().Value(guardedOpenKey{}) != nil && !checked.Swap(true) {
			switch outcome {
			case "unused":
				return unused, nil
			case "unavailable":
				return nil, unavailable
			}
		}
		return base.RoundTrip(r)
	})
	kube.Client = &client
	configs[2].Store = &operator.V1Alpha2StatusStore{Kube: &kube}
	defer localtesthooks.Set(func(event string) {
		if event == "managed-host:sql-bootstrap:before-unused-evidence" {
			armed.Store(true)
		}
		if strings.HasPrefix(event, prefix) {
			once.Do(func() { close(learned) })
		}
		// The proposer cancels the other delivery after the first peer
		// acknowledges. Require that first acknowledgment from the held
		// voter, rather than depending on QUIC scheduling.
		if strings.HasPrefix(event, "network:learned:phase=apply-start:") &&
			!strings.HasPrefix(event, fmt.Sprintf("network:learned:phase=apply-start:node=%s:", configs[2].Runtime.NodeID)) {
			select {
			case <-learned:
			case <-ctx.Done():
			}
		}
	})()
	defer localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(guardedOpenKey{}) == nil || !armed.Load() || samples.Add(1) != 3 {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	})()
	var late *Host
	var lateErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		late, lateErr = fixture.open(context.WithValue(ctx, guardedOpenKey{}, true), configs[2])
	}()
	defer func() {
		cancel()
		<-done
		if late != nil && lateErr == nil {
			if err := fixture.closeHost(late); err != nil {
				t.Error(err)
			}
		}
	}()
	select {
	case <-entered:
	case <-done:
		t.Fatalf("missed fresh inspection: samples=%d err=%v", samples.Load(), lateErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cfg := configs[0]
	before, err := operator.LoadV1Alpha2ApplicationInit(ctx, cfg.Store, cfg.Ref)
	if err != nil || before.Assignment().State != "Unused" {
		t.Fatalf("initial E0: %v", err)
	}
	var peers []*Host
	for _, c := range configs[:2] {
		h, err := fixture.open(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := fixture.closeHost(h); err != nil {
				t.Error(err)
			}
		})
		peers = append(peers, h)
	}
	consumed, err := operator.LoadV1Alpha2ApplicationInit(ctx, cfg.Store, cfg.Ref)
	if err != nil || consumed.Assignment().State != "Consumed" || consumed.Assignment().Plan != before.Assignment().Plan || consumed.Authority() != before.Authority() {
		t.Fatalf("peer did not consume exact E0: %v", err)
	}
	plan := []Migration{{Version: 1, Name: "race", Statements: []types.SQLStatement{{SQL: "CREATE TABLE e0_race(id INTEGER PRIMARY KEY)"}}}}
	if err := peers[0].Migrate(ctx, plan); err != nil {
		t.Fatal(err)
	}
	select {
	case <-learned:
	case <-ctx.Done():
		t.Fatal("missing learned delivery")
	}
	check.Store(true)
	close(resume)
	<-done
	if !checked.Load() {
		t.Fatalf("no live authority reload after E0 race: %v", lateErr)
	}
	if outcome != "consumed" {
		if !errors.Is(lateErr, node.ErrGuardedFreshInspectionAdvanced) ||
			(outcome == "unavailable" && !errors.Is(lateErr, unavailable)) {
			t.Fatalf("did not preserve inspection and live rejection: %v", lateErr)
		}
		return
	}
	if lateErr != nil {
		t.Fatalf("late original after peer consumption: %v", lateErr)
	}
	if late.initialAdmitted.Load() {
		t.Fatal("E0 consumption bypassed admission")
	}
	if err := late.Migrate(ctx, plan); err != nil {
		t.Fatal(err)
	}
	after, err := operator.LoadV1Alpha2ApplicationInit(ctx, cfg.Store, cfg.Ref)
	if err != nil || after.Assignment() != consumed.Assignment() || after.Authority() != consumed.Authority() {
		t.Fatalf("late voter rewrote E0: %v", err)
	}
}
