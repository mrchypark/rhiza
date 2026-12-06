package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestManagedSQLExecuteDiagnosticBoundaries(t *testing.T) {
	for _, stage := range []string{"success", "borrow", "admission", "application_start", "server"} {
		t.Run(stage, func(t *testing.T) {
			n, _, _ := newKVWrapperFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			switch stage {
			case "borrow":
				cancel()
			case "admission":
				n.managedInitiallyAdmitted.Store(false)
			case "application_start":
				_, prefix, err := n.managedSQLScope(n.managedStartup.Identity)
				if err != nil {
					t.Fatal(err)
				}
				if err := n.bucket.Delete(ctx, path.Join(prefix, "voters/managed-sql-initialization.json")); err != nil {
					t.Fatal(err)
				}
			case "server":
				if err := n.recordManagedApplicationStart(ctx); err != nil {
					t.Fatal(err)
				}
				server, err := network.NewServerForManagedProfile(n.core, n.material, n.config.ClusterID, true, nil,
					network.ManagedPeerProfile{ApplicationProtocol: n.managedApplicationProtocol(), BootstrapPlanDigest: n.managedStartup.Identity.BootstrapPlanDigest}, func() bool { return false })
				if err != nil {
					t.Fatal(err)
				}
				n.server = server
				t.Cleanup(server.Close)
			}
			var output bytes.Buffer
			oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&output)
			log.SetFlags(0)
			log.SetPrefix("")
			defer func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) }()
			response, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "private-request-id", SQL: "CREATE TABLE diagnostic_private(id INTEGER) /* private-token request-body */"})
			if stage == "success" {
				if err != nil || response.Status != types.MutationCommitted || output.Len() != 0 {
					t.Fatalf("success changed: receipt=%+v err=%v logs=%q", response.MutationReceipt, err, output.String())
				}
				return
			}
			if err == nil || response.Slot != 0 {
				t.Fatal("failure fixture did not fail before ACK")
			}
			wantCause := "other"
			if stage == "borrow" {
				wantCause = "canceled"
				if err != context.Canceled {
					t.Fatal("borrow changed error identity")
				}
			} else if stage == "server" {
				wantCause = "not_ready"
				if err != network.ErrNotReady {
					t.Fatal("server changed error identity")
				}
			}
			want := "MANAGED_SQL_EXECUTE_FAILURE stage=" + stage + " cause=" + wantCause + "\n"
			if output.String() != want {
				t.Fatalf("unexpected diagnostic: %q, want %q", output.String(), want)
			}
		})
	}
}

func TestManagedSQLExecuteDiagnosticAllowlistAndErrorIdentity(t *testing.T) {
	var output bytes.Buffer
	oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(&output)
	log.SetFlags(0)
	log.SetPrefix("")
	defer func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) }()
	private := errors.New("private-token private-request-id SELECT private_value FROM private_table request-body")
	err := fmt.Errorf("%s: %w", private, network.ErrNotReady)
	for _, stage := range []string{"borrow", "admission", "application_start", "server"} {
		if got := logManagedSQLExecuteFailure(stage, err); got != err || !errors.Is(got, network.ErrNotReady) {
			t.Fatal("diagnostic changed original error identity/chain")
		}
		if got := logManagedSQLExecuteFailure(stage, nil); got != nil {
			t.Fatal("diagnostic changed nil")
		}
	}
	before := output.String()
	for _, stage := range []string{"", "unknown", private.Error(), "server\nprivate-token"} {
		if logManagedSQLExecuteFailure(stage, private) != private {
			t.Fatal("invalid stage changed error identity")
		}
	}
	if output.String() != before || strings.Count(before, "MANAGED_SQL_EXECUTE_FAILURE") != 4 {
		t.Fatal("unallowlisted stage logged or nil success logged")
	}
	for _, secret := range []string{"private-token", "private-request-id", "SELECT private_value FROM private_table", "request-body"} {
		if strings.Contains(before, secret) {
			t.Fatal("diagnostic leaked private error or stage")
		}
	}
}
