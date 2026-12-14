package managedsql

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Mirror the guarded Go app: migrate immediately after Open, without first
// waiting on Ready or opening a listener. Every voter submits the same plan.
func TestGuardEmbeddedConcurrentMigration(t *testing.T) {
	configs, fixture := sqlClusterForProtocolVoters(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	plan := []Migration{
		{Version: 1, Name: "create-application-items", Statements: []types.SQLStatement{{SQL: "CREATE TABLE application_items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"}}},
		{Version: 2, Name: "add-application-note", Statements: []types.SQLStatement{{SQL: "ALTER TABLE application_items ADD COLUMN note TEXT NOT NULL DEFAULT ''"}}},
	}
	type startup struct {
		voter int
		host  *Host
		err   error
	}
	results := make(chan startup, len(configs))
	for i, cfg := range configs {
		cfg.ExperimentalGenerationGuard = true
		go func() {
			h, err := fixture.open(ctx, cfg)
			if err != nil {
				// fixture.open already closed any partially opened Host.
				h = nil
			} else {
				err = h.Migrate(ctx, plan)
				if err != nil {
					state, stateErr := h.node.ManagedState()
					err = fmt.Errorf("admitted=%t missing=%t unknown=%t registered=%t certified=%d recorded=%d applied=%d stateErr=%v: %w",
						h.initialAdmitted.Load(), errors.Is(err, recovery.ErrArchiveHeadMissing), errors.Is(err, network.ErrCommitUnknown),
						state.ExistingRegisteredWAL, state.CertifiedTip, state.RecorderTip, state.AppliedTip, stateErr, err)
				}
			}
			results <- startup{i, h, err}
		}()
	}
	hosts := make([]*Host, len(configs))
	for range configs {
		s := <-results
		if s.host != nil {
			hosts[s.voter] = s.host
			t.Cleanup(func() {
				if err := fixture.closeHost(s.host); err != nil {
					t.Error(err)
				}
			})
		}
		if s.err != nil {
			t.Errorf("voter %d opened=%t startup: %v", s.voter, s.host != nil, s.err)
		}
	}
	if t.Failed() {
		return
	}
	for i, h := range hosts {
		awaitPublicInternalReady(t, ctx, h)
		res, err := h.Query(ctx, QueryRequest{SQL: "SELECT id, value, note FROM application_items", Consistency: "linearizable"})
		if err != nil || len(res.Columns) != 3 || len(res.Rows) != 0 {
			t.Errorf("voter %d schema read: %+v %v", i, res, err)
		}
	}
	// Concurrent callers can propose a duplicate. Every voter must agree on
	// one canonical committed receipt per checksum and the version order.
	var previous uint64
	for _, migration := range plan {
		digest := types.MigrationChecksum(migration)
		req := network.RequestStatusRequest{Kind: "sql", RequestID: hex.EncodeToString(digest[:])}
		var canonical uint64
		for i, h := range hosts {
			status, err := h.RequestStatus(ctx, req)
			if err != nil || status.Receipt == nil || status.Receipt.Status != types.MutationCommitted ||
				status.Receipt.Slot <= previous || (i > 0 && status.Receipt.Slot != canonical) {
				t.Fatalf("voter %d migration %d canonical receipt: %+v %v", i, migration.Version, status, err)
			}
			canonical = status.Receipt.Slot
		}
		previous = canonical
	}
}
