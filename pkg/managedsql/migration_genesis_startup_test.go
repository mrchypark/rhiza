//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

type genesisStartupFailureKey struct{}

func openGenesisStartupHosts(t *testing.T, ctx context.Context, configs []Config, fixture *sqlStatusFixture) []*Host {
	t.Helper()
	hosts := make([]*Host, len(configs))
	for i, cfg := range configs {
		kube := *cfg.Store.Kube
		client := *kube.Client
		base := client.Transport
		client.Transport = repairGateTransport(func(r *http.Request) (*http.Response, error) {
			if injected, ok := r.Context().Value(genesisStartupFailureKey{}).(error); ok {
				return nil, injected
			}
			return base.RoundTrip(r)
		})
		kube.Client = &client
		cfg.Store = &operator.V1Alpha2StatusStore{Kube: &kube}
		h, err := fixture.open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		hosts[i] = h
		t.Cleanup(func() { _ = fixture.closeHost(h) })
	}
	return hosts
}

func TestManagedMigrateWaitsForActualGenesisCatchup(t *testing.T) {
	for _, peerHistory := range []bool{false, true} {
		name := "own-schema"
		if peerHistory {
			name = "peer-starts-schema-while-held"
		}
		t.Run(name, func(t *testing.T) { runGenesisCatchupMigration(t, peerHistory) })
	}
}

func runGenesisCatchupMigration(t *testing.T, peerHistory bool) {
	configs, fixture := sqlClusterForProtocol(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	blocked, _, release, _ := holdReplacementBeforeReady(t, ctx, configs[0].Runtime.NodeID)
	defer release()
	hosts := openGenesisStartupHosts(t, ctx, configs, fixture)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("genesis did not reach actual pre-ready catch-up boundary", ctx.Err())
	}
	for _, peer := range hosts[1:] {
		awaitPublicInternalReady(t, ctx, peer)
	}
	if hosts[0].node.StartupCaughtUp() || configs[0].Runtime.Learner != nil || configs[0].Prepared != nil {
		t.Fatal("fixture must hold ordinary genesis catch-up, not a prepared learner")
	}
	plan := []Migration{
		{Version: 1, Name: "genesis-catchup", Statements: []types.SQLStatement{{SQL: "CREATE TABLE genesis_startup(id INTEGER PRIMARY KEY)"}}},
		{Version: 2, Name: "genesis-note", Statements: []types.SQLStatement{{SQL: "ALTER TABLE genesis_startup ADD COLUMN note TEXT NOT NULL DEFAULT ''"}}},
	}
	result := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		result <- hosts[0].Migrate(ctx, plan)
	}()
	defer func() { cancel(); release(); <-done }()
	select {
	case err := <-result:
		t.Fatalf("genesis Migrate returned while initial actual catch-up was held: %v", err)
	case <-time.After(80 * time.Millisecond):
	}
	for _, fatal := range []error{network.ErrNotReady, network.ErrCommitUnknown, errors.New("authority changed"), errors.New("corrupt runtime")} {
		probe := context.WithValue(ctx, genesisStartupFailureKey{}, fatal)
		if err := hosts[0].Migrate(probe, plan); !errors.Is(err, fatal) || !errors.Is(err, ErrSQLNotSubmitted) {
			t.Fatalf("initial wait did not preserve hard error %v: %v", fatal, err)
		}
	}
	deadline, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	if err := hosts[0].Migrate(deadline, plan); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("initial wait ignored cancellation: %v", err)
	}
	stop()
	if peerHistory {
		if err := hosts[1].Migrate(ctx, plan); err != nil {
			t.Fatal("other real peer could not start schema while genesis catch-up was held", err)
		}
		// Let the pending authority recheck observe that legitimate history.
		select {
		case err := <-result:
			t.Fatalf("peer schema history invalidated the startup wait: %v", err)
		case <-time.After(240 * time.Millisecond):
		}
	}
	release()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("schema after actual initial catch-up: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, migration := range plan {
		checksum := types.MigrationChecksum(migration)
		id := hex.EncodeToString(checksum[:])
		original, found, err := hosts[0].node.RetainedRequest(ctx, "sql", id)
		if err != nil || !found || original.SQL == nil || original.SQL.Migration == nil || original.SQL.Migration.Checksum != id || original.Receipt.Status != types.MutationCommitted {
			t.Fatalf("exact migration original/receipt not retained: found=%t error=%v", found, err)
		}
	}
	before := hostApplicationDecisionCount(t, ctx, configs[0])
	if before != 2 {
		t.Fatalf("expected exactly one application original per migration: %d", before)
	}
	if err := hosts[0].Migrate(ctx, plan); err != nil {
		t.Fatal("repeat exact migration", err)
	}
	if after := hostApplicationDecisionCount(t, ctx, configs[0]); after != before {
		t.Fatalf("repeat changed application original count: before=%d after=%d", before, after)
	}
}

func TestManagedMigratePeerWinsBeforeSlotReservation(t *testing.T) {
	configs, fixture := sqlClusterForProtocol(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	hosts := openGenesisStartupHosts(t, ctx, configs, fixture)
	for _, h := range hosts {
		awaitPublicInternalReady(t, ctx, h)
	}
	plan := []Migration{{Version: 1, Name: "race", Statements: []types.SQLStatement{{SQL: "CREATE TABLE raced(id INTEGER PRIMARY KEY)"}}}}
	entered, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	restore := localtesthooks.SetProposalEntry(func(value []byte) {
		if commands, ok, _ := types.DecodeSQLBatch(value); ok && len(commands) == 1 && commands[0].Migration != nil {
			close(entered)
			<-proceed
		}
	})
	done := make(chan error, 1)
	go func() { done <- hosts[0].Migrate(ctx, plan) }()
	defer release()
	select {
	case <-entered:
		restore()
	case <-ctx.Done():
		restore()
		t.Fatal(ctx.Err())
	}
	// The first voter has missed the receipt and the decided-value lookup.
	// Install the peer's certified result locally before allowing it to reserve.
	if err := hosts[1].Migrate(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if _, err := hosts[0].Query(ctx, network.QueryRequest{SQL: "SELECT id FROM raced", Consistency: "linearizable"}); err != nil {
		t.Fatal(err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if originals := hostApplicationDecisionSnapshot(t, ctx, configs[0]); len(originals) != 1 {
		t.Fatalf("expected one certified migration original: %+v", originals)
	}
}

func TestManagedMigrateConcurrentGenesisStartup(t *testing.T) {
	configs, fixture := sqlClusterForProtocol(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	hosts := openGenesisStartupHosts(t, ctx, configs, fixture)
	plan := []Migration{{Version: 1, Name: "all-genesis", Statements: []types.SQLStatement{{SQL: "CREATE TABLE all_genesis(id INTEGER PRIMARY KEY)"}}}}
	result := make(chan error, len(hosts))
	for _, host := range hosts {
		go func() { result <- host.Migrate(ctx, plan) }()
	}
	for range hosts {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal("concurrent cold genesis migration", err)
			}
		case <-ctx.Done():
			t.Fatal("all cold genesis startup waits failed to progress", ctx.Err())
		}
	}
	if count := hostApplicationDecisionCount(t, ctx, configs[0]); count != 1 {
		t.Fatalf("concurrent startup duplicated migration original: %d", count)
	}
}

func TestManagedMigrateCloseCancelsGenesisStartup(t *testing.T) {
	configs, fixture := sqlClusterForProtocol(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	blocked, _, release, _ := holdReplacementBeforeReady(t, ctx, configs[0].Runtime.NodeID)
	defer release()
	hosts := openGenesisStartupHosts(t, ctx, configs, fixture)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	plan := []Migration{{Version: 1, Name: "closed-genesis", Statements: []types.SQLStatement{{SQL: "CREATE TABLE closed_genesis(id INTEGER)"}}}}
	result := make(chan error, 1)
	go func() { result <- hosts[0].Migrate(ctx, plan) }()
	select {
	case err := <-result:
		t.Fatalf("initial wait returned before Close: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	closed := make(chan error, 1)
	go func() { closed <- hosts[0].Close() }()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrSQLNotSubmitted) {
			t.Fatalf("Close admitted or left initial migration running: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not drain genesis startup", ctx.Err())
	}
	release() // Close has canceled the foreground wait; now drain the held worker.
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not drain the held background worker", ctx.Err())
	}
}
