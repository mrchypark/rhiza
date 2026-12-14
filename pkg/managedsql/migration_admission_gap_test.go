//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type migrationAdmissionGapKey struct{}

// Consensus may progress after the fixed cut is captured but before inspection
// begins. The stale cut must cause full admission to restart before submission.
func TestManagedMigrateRechecksActualInspectionStartProgress(t *testing.T) {
	runManagedMigrateInitialProgress(t, 2)
}

func TestManagedMigrateRechecksActualBeforeInspectionReplayProgress(t *testing.T) {
	runManagedMigrateInitialProgress(t, 1)
}

// Deliver a real certified control slot between the initial inspector's two
// runtime observations. Migration must restart admission, not submit using the
// stale inspection, and eventually produce exactly one migration receipt.
func TestManagedMigrateRechecksActualInitialSnapshotProgress(t *testing.T) {
	runManagedMigrateInitialProgress(t, 3)
}

// The inspector can complete coherently and consensus can still advance before
// the final live-cut check. This must restart full admission before submitting.
func TestManagedMigrateRechecksActualFinalCutProgress(t *testing.T) {
	runManagedMigrateInitialProgress(t, 4)
}

func runManagedMigrateInitialProgress(t *testing.T, progressSample int32) {
	t.Helper()
	pauseCertifiedRecoveryBackground(t)
	var outage atomic.Bool
	var attempts atomic.Int64
	configs, hosts, _ := openInternalRequestHosts(t, &outage, &attempts)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cluster := quepaxa.Cluster{ConfigID: 1, Members: configs[0].Runtime.Members}
	client, err := network.NewTransportForManagedProfile(configs[1].Runtime.ClusterID, configs[1].Runtime.NodeID, &cluster, configs[1].Runtime.PeerToken, network.ManagedPeerProfile{ApplicationProtocol: configs[1].Plan.ApplicationProtocol, BootstrapPlanDigest: configs[1].Plan.BootstrapPlanDigest, Generation: int64(configs[1].Plan.Generation)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var nonce [types.ReadBarrierNonceSize]byte
	nonce[0] = 202
	value := types.EncodeReadBarrier(nonce)
	proposal := quepaxa.Proposal{ProposerID: configs[1].Runtime.NodeID, Hash: sha256.Sum256(value), Value: value}
	var summaries []quepaxa.Summary
	var authorityChecks, samples atomic.Int32
	var hookErr error
	var delivered sync.WaitGroup
	accepted := make(chan struct{})
	var acceptedOnce sync.Once
	marker := &struct{}{}
	restoreAuthority := localtesthooks.Set(func(event string) {
		if strings.HasPrefix(event, fmt.Sprintf("network:learned:phase=accept-complete:node=%s:", configs[0].Runtime.NodeID)) {
			acceptedOnce.Do(func() { close(accepted) })
		}
		if strings.HasPrefix(event, fmt.Sprintf("network:learned:phase=apply-start:node=%s:", configs[2].Runtime.NodeID)) {
			select {
			case <-accepted:
			case <-ctx.Done():
			}
		}
		if event != "managed-host:initial-authority:before-evidence" || authorityChecks.Add(1) != 1 {
			return
		}
		for _, step := range []quepaxa.Step{5, 6} {
			for _, member := range cluster.Members {
				summary, err := client.SendRecord(ctx, member.ID, quepaxa.RecordRequest{Slot: 1, Step: step, ConfigID: 1, Proposal: proposal})
				if err != nil {
					hookErr = err
					return
				}
				if step == 6 {
					summaries = append(summaries, summary)
				}
			}
		}
	})
	defer restoreAuthority()
	restoreState := localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(migrationAdmissionGapKey{}) != marker || authorityChecks.Load() != 1 {
			return
		}
		// Runtime validation, inspector before/after, then final live-cut.
		if samples.Add(1) != progressSample {
			return
		}
		delivered.Add(1)
		go func() {
			defer delivered.Done()
			_ = client.SendDecision(ctx, quepaxa.Decision{ConfigID: 1, Slot: 1, Step: 6, Proposal: proposal, Summaries: summaries})
		}()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			state, err := hosts[0].node.ManagedState()
			// The one-shot sample can straddle the injected 0 -> 1 change.
			// Only that exact progress can justify a second observation.
			if err == network.ErrNotReady {
				state, err = hosts[0].node.ManagedState()
				if err == nil && state.CertifiedTip != 1 {
					hookErr = fmt.Errorf("unstable sample without slot 1 progress: %+v", state)
					return
				}
			}
			if err != nil {
				hookErr = err
				return
			}
			if state.CertifiedTip == 1 {
				return
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
				hookErr = ctx.Err()
				return
			}
		}
	})
	defer restoreState()
	defer func() { cancel(); delivered.Wait() }()
	plan := []Migration{{Version: 1, Name: "startup-snapshot", Statements: []types.SQLStatement{{SQL: "CREATE TABLE migration_snapshot(id INTEGER PRIMARY KEY)"}}}}
	err = hosts[0].Migrate(context.WithValue(ctx, migrationAdmissionGapKey{}, marker), plan)
	if err != nil || hookErr != nil {
		t.Fatalf("migration after actual snapshot progress: err=%v hook=%v checks=%d samples=%d", err, hookErr, authorityChecks.Load(), samples.Load())
	}
	if authorityChecks.Load() < 2 {
		t.Fatalf("initial authority was not fully checked again: %d", authorityChecks.Load())
	}
	digest := types.MigrationChecksum(plan[0])
	id := hex.EncodeToString(digest[:])
	original, found, err := hosts[0].node.RetainedRequest(ctx, "sql", id)
	if err != nil || !found || original.Receipt.Status != types.MutationCommitted || original.Slot != 2 {
		t.Fatalf("expected exactly control then migration: found=%v slot=%d receipt=%+v err=%v", found, original.Slot, original.Receipt, err)
	}
	state, err := hosts[0].node.ManagedState()
	if err != nil || state.RecorderTip != 2 || state.CertifiedTip != 2 || state.AppliedTip != 2 {
		t.Fatalf("unexpected final history: %+v %v", state, err)
	}
	rows, err := hosts[0].Query(ctx, QueryRequest{SQL: "SELECT COUNT(*) FROM migration_snapshot", Consistency: "linearizable"})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(0) {
		t.Fatalf("migration schema unusable: %+v %v", rows, err)
	}
}

// After the startup guard, the second admission runtime sample is AdmitManaged's final observation after
// its fixed ReadIndex target. Record a real later proposal there, without a
// certificate. The next admission attempt is held before observing that gap
// while the test proves the migration itself was never submitted.
func TestManagedMigrateWaitsForActualInitialRecorderGap(t *testing.T) {
	pauseCertifiedRecoveryBackground(t)
	var outage atomic.Bool
	var attempts atomic.Int64
	configs, hosts, _ := openInternalRequestHosts(t, &outage, &attempts)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Keep this test's recorder injection in initial application admission,
	// not the separate first-catch-up wait. Migrate still performs one marked
	// runtime check of that already-completed startup signal before admission.
	if err := hosts[0].node.WaitForManagedInitialCatchUp(ctx); err != nil {
		t.Fatal("initial catch-up before recorder-gap injection", err)
	}
	cluster := quepaxa.Cluster{ConfigID: 1, Members: configs[0].Runtime.Members}
	client, err := network.NewTransportForManagedProfile(configs[1].Runtime.ClusterID, configs[1].Runtime.NodeID, &cluster, configs[1].Runtime.PeerToken, network.ManagedPeerProfile{ApplicationProtocol: configs[1].Plan.ApplicationProtocol, BootstrapPlanDigest: configs[1].Plan.BootstrapPlanDigest, Generation: int64(configs[1].Plan.Generation)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var nonce [types.ReadBarrierNonceSize]byte
	nonce[0] = 201
	value := types.EncodeReadBarrier(nonce)
	proposal := quepaxa.Proposal{ProposerID: configs[1].Runtime.NodeID, Hash: sha256.Sum256(value), Value: value}
	const slot quepaxa.Slot = 1
	observedRetry, release := make(chan struct{}), make(chan struct{})
	var sample atomic.Int32
	var hookErr error
	marker := &struct{}{}
	restore := localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(migrationAdmissionGapKey{}) != marker {
			return
		}
		switch sample.Add(1) {
		case 3:
			for _, member := range cluster.Members {
				_, hookErr = client.SendRecord(ctx, member.ID, quepaxa.RecordRequest{Slot: slot, Step: 5, ConfigID: 1, Proposal: proposal})
				if hookErr != nil {
					return
				}
			}
		case 4:
			close(observedRetry)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	})
	defer restore()
	plan := []Migration{{Version: 1, Name: "startup-gap", Statements: []types.SQLStatement{{SQL: "CREATE TABLE migration_gap(id INTEGER PRIMARY KEY)"}}}}
	digest := types.MigrationChecksum(plan[0])
	id := hex.EncodeToString(digest[:])
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- hosts[0].Migrate(context.WithValue(ctx, migrationAdmissionGapKey{}, marker), plan)
	}()
	defer func() { cancel(); <-finished }()
	select {
	case <-observedRetry:
	case err := <-done:
		t.Fatalf("migration returned instead of waiting after actual recorder gap: %v (hook=%v samples=%d)", err, hookErr, sample.Load())
	case <-ctx.Done():
		t.Fatalf("no second admission observation: %v", ctx.Err())
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	state, err := hosts[0].node.ManagedState()
	if err != nil || state.RecorderTip != 1 || state.CertifiedTip != 0 || state.AppliedTip != 0 || hosts[0].initialAdmitted.Load() {
		t.Fatalf("actual unadmitted recorder gap absent: state=%+v err=%v admitted=%v", state, err, hosts[0].initialAdmitted.Load())
	}
	dsn := (&url.URL{Scheme: "file", Path: filepath.Join(configs[0].Runtime.DataDir, "sqlite.db"), RawQuery: "mode=ro"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"_rhiza_idempotency", "_rhiza_migrations"} {
		var count int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("migration changed %s before admission: count=%d err=%v", table, count, err)
		}
	}
	var summaries []quepaxa.Summary
	for _, member := range cluster.Members {
		summary, err := client.SendRecord(ctx, member.ID, quepaxa.RecordRequest{Slot: slot, Step: 6, ConfigID: 1, Proposal: proposal})
		if err != nil {
			t.Fatal(err)
		}
		summaries = append(summaries, summary)
	}
	if err := client.SendDecision(ctx, quepaxa.Decision{ConfigID: 1, Slot: slot, Step: 6, Proposal: proposal, Summaries: summaries}); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("migration did not continue after real certificate: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("migration did not finish after certification", ctx.Err())
	}
	original, found, err := hosts[0].node.RetainedRequest(ctx, "sql", id)
	if err != nil || !found || original.Receipt.Status != types.MutationCommitted || original.Slot != 2 {
		t.Fatalf("expected one migration after exact slot-1 control: found=%v slot=%d receipt=%+v err=%v", found, original.Slot, original.Receipt, err)
	}
	state, err = hosts[0].node.ManagedState()
	if err != nil || state.RecorderTip != 2 || state.CertifiedTip != 2 || state.AppliedTip != 2 {
		t.Fatalf("unexpected submission beyond control+one migration: state=%+v err=%v", state, err)
	}
	var ledgerCount int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM _rhiza_migrations WHERE version=1 AND name='startup-gap' AND checksum=?", id).Scan(&ledgerCount); err != nil || ledgerCount != 1 {
		t.Fatalf("migration ledger mismatch: count=%d err=%v", ledgerCount, err)
	}
	rows, err := hosts[0].Query(ctx, QueryRequest{SQL: "SELECT COUNT(*) FROM migration_gap", Consistency: "linearizable"})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(0) {
		t.Fatalf("migration schema not usable: %+v %v", rows, err)
	}
}
