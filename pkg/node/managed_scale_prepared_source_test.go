//go:build rhiza_local_testhooks

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	localobj "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type scalePreparedSourceChecker struct {
	*kvWrapperChecker
	failAt int
	calls  int
	err    error
}

func (*scalePreparedSourceChecker) ValidateManagedMembership(context.Context, ManagedStartupIdentity, ManagedMembershipRequest, quepaxa.Cluster, quepaxa.Slot) error {
	return nil
}

func (c *scalePreparedSourceChecker) ValidateManagedRepairPreparation(context.Context, ManagedStartupIdentity, ManagedMembershipRequest, quepaxa.Cluster, quepaxa.Slot) error {
	c.calls++
	if c.failAt == c.calls {
		return c.err
	}
	return nil
}

func TestManagedScalePreparedSQLSourceWithLaterPublishedWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, checker, _ := newKVWrapperFixture(t, localobj.Config{Provider: localobj.ProviderFilesystem, FilesystemDir: t.TempDir()})
	n.managedStartup.Checker = &scalePreparedSourceChecker{kvWrapperChecker: checker}
	if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "scale-source-create", SQL: "CREATE TABLE scale_source(id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatal(err)
	}
	current := n.core.CurrentCluster()
	old := current.Members[0]
	request := ManagedMembershipRequest{RepairOperationID: "scale-source-fixed", Action: ManagedMembershipAdd, AddOnly: true, ExpectedConfigID: current.ConfigID, OldNodeID: old.ID, OldWALIdentity: old.WALIdentity}
	var later quepaxa.Slot
	restore := localtesthooks.Set(func(event string) {
		if event != "node:managed-repair:after-fixed-source-sync" || later != 0 {
			return
		}
		response, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "scale-source-later", SQL: "INSERT INTO scale_source VALUES (1)"})
		if err != nil {
			t.Fatal(err)
		}
		later = quepaxa.Slot(response.Slot)
	})
	defer restore()
	var output bytes.Buffer
	oldWriter := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(oldWriter)
	source, err := n.CaptureManagedPreparedRepairSource(ctx, request)
	if err != nil {
		t.Fatal("capture actual SQL add-only prepared source", err)
	}
	prefix, exists := n.core.PrefixHash(source.PreparedSlot)
	if later == 0 || source.PreparedSlot < later || !exists || source.PreparedHash != prefix || source.PreparedConfig == nil || source.PreparedConfig.ConfigID != current.ConfigID || len(source.PreparedConfig.Members) != 3 || source.HeadHash == ([32]byte{}) {
		t.Fatalf("prepared source lacks verified later SQL prefix: later=%d source=%+v", later, source)
	}
	if strings.Contains(output.String(), "MANAGED_PREPARED_SOURCE_FAILURE") {
		t.Fatal("successful capture emitted failure diagnostic")
	}
}

func TestManagedScalePreparedSourceDiagnosticCallerBoundaries(t *testing.T) {
	for _, leaf := range []string{"checker_before_archive", "checker_after_archive", "read_only_view"} {
		t.Run(leaf, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, checker, _ := newKVWrapperFixture(t, localobj.Config{Provider: localobj.ProviderFilesystem, FilesystemDir: t.TempDir()})
			private := errors.New("private-token SELECT secret_value FROM secret_table request-id body")
			authority := &scalePreparedSourceChecker{kvWrapperChecker: checker, failAt: 1, err: private}
			if leaf == "checker_after_archive" {
				authority.failAt = 2
			}
			if leaf == "read_only_view" {
				authority.failAt = 0
				restore := localtesthooks.Set(func(event string) {
					if event == "node:managed-repair:after-fixed-source-sync" {
						cancel()
					}
				})
				defer restore()
			}
			n.managedStartup.Checker = authority
			if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "private-id", SQL: "CREATE TABLE source_diagnostic(id INTEGER)"}); err != nil {
				t.Fatal(err)
			}
			current := n.core.CurrentCluster()
			old := current.Members[0]
			request := ManagedMembershipRequest{RepairOperationID: private.Error(), Action: ManagedMembershipAdd, AddOnly: true, ExpectedConfigID: current.ConfigID, OldNodeID: old.ID, OldWALIdentity: old.WALIdentity}
			var output bytes.Buffer
			oldWriter := log.Writer()
			log.SetOutput(&output)
			defer log.SetOutput(oldWriter)
			_, err := n.CaptureManagedPreparedRepairSource(ctx, request)
			cause := "other"
			if leaf == "read_only_view" {
				cause = "canceled"
				if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "verify fixed ADD-first source:") {
					t.Fatal("read-only failure changed original wrapped chain", err)
				}
			} else if err != private {
				t.Fatal("checker failure changed original error identity")
			}
			if !strings.Contains(output.String(), "MANAGED_PREPARED_SOURCE_FAILURE leaf="+leaf+" cause="+cause+" target=") || strings.Count(output.String(), "MANAGED_PREPARED_SOURCE_FAILURE") != 1 {
				t.Fatalf("wrong capture failure boundary: %q", output.String())
			}
			if strings.Contains(output.String(), "private-token") || strings.Contains(output.String(), "SELECT secret_value") || strings.Contains(output.String(), "private-id") {
				t.Fatal("caller diagnostic leaked request or original error")
			}
		})
	}
}

func TestManagedScalePreparedSourceDiagnosticAllowlistAndIdentity(t *testing.T) {
	var output bytes.Buffer
	oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(&output)
	log.SetFlags(0)
	log.SetPrefix("")
	defer func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) }()
	private := "private-token SELECT secret_value FROM secret_table request-id body"
	err := fmt.Errorf("%s: %w", private, network.ErrNotReady)
	var n *Node
	leaves := []string{"request", "runtime_ready", "checker", "revision", "old_member", "registration_initial", "registration_match_initial", "read_index", "wait_tip", "context_after_quorum", "quorum_revision", "checker_before_archive", "registration_after_quorum", "registration_match_after_quorum", "capture_tip", "archive_sync", "read_only_view", "checker_after_archive", "prefix", "registration_final", "final_revision"}
	for _, leaf := range leaves {
		output.Reset()
		if got := n.logManagedPreparedSourceFailure(leaf, 19, err); got != err || !errors.Is(got, network.ErrNotReady) {
			t.Fatal("capture diagnostic changed original error identity/chain")
		}
		want := "MANAGED_PREPARED_SOURCE_FAILURE leaf=" + leaf + " cause=not_ready target=19 certified=0 applied=0 recorded=0\n"
		if output.String() != want {
			t.Fatalf("unsafe or incorrect fields: %q", output.String())
		}
		if n.logManagedPreparedSourceFailure(leaf, 19, nil) != nil || output.String() != want {
			t.Fatal("nil success emitted a diagnostic")
		}
	}
	for _, leaf := range []string{"", "unknown", private, "archive_sync\nprivate-token"} {
		output.Reset()
		if n.logManagedPreparedSourceFailure(leaf, 19, err) != err || output.Len() != 0 {
			t.Fatal("unallowlisted leaf emitted data or changed error")
		}
	}
}
