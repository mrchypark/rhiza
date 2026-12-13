package managedbootstrap

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestPVCRegistrationRejectsRecursiveFSGroup(t *testing.T) {
	root := t.TempDir()
	reg := PVCRegistration{ClaimUID: "claim", RegistrationUID: "first", WorkloadUID: "sts", ClusterUID: "cluster", PodName: "pod", PeerIP: "10.43.0.3"}
	path := filepath.Join(root, registrationFile)
	if err := WriteGateFile(root, path, reg); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0660); err != nil {
		t.Fatal(err)
	}
	// Fail before trusting the claim or consulting the current membership.
	_, _, err := PreparePVCRegistration(t.Context(), nil, operator.V1Alpha2ClusterRef{}, "pod", "second", filepath.Join(root, "identity.json"))
	if err == nil || !strings.Contains(err.Error(), "pvc-registration.json has non-private mode 0660") || !strings.Contains(err.Error(), "invalid handoff file") {
		t.Fatalf("expected private registration rejection, got %v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0660 {
		t.Fatal("startup must not silently repair a potentially exposed registration", err)
	}
}

func TestPVCRegistrationRequiresResolvedRoster(t *testing.T) {
	var record operator.V1Alpha2RepairRecord
	if keep, err := pvcMemberCurrent("a", true, record, false); err != nil || !keep {
		t.Fatal("bootstrap voter lost", err)
	}
	if _, err := pvcMemberCurrent("a", false, record, false); err == nil {
		t.Fatal("learner without membership accepted")
	}
	record.Plan.FinalVoterIDs = []types.NodeID{"a", "b", "c"}
	record.State = "Closed"
	if _, err := pvcMemberCurrent("d", true, record, true); err == nil {
		t.Fatal("incomplete transition authorized identity change")
	}
	record.State = "Completed"
	record.Completion = &operator.V1Alpha2RepairCompletion{Kind: "Terminal", FinalVoterIDs: []types.NodeID{"a", "b", "d"}}
	if _, err := pvcMemberCurrent("d", true, record, true); err == nil {
		t.Fatal("divergent final roster accepted")
	}
	record.Completion.FinalVoterIDs = record.Plan.FinalVoterIDs
	if keep, err := pvcMemberCurrent("a", false, record, true); err != nil || !keep {
		t.Fatal("active member discarded", err)
	}
	if keep, err := pvcMemberCurrent("d", true, record, true); err != nil || keep {
		t.Fatal("retired member reused", err)
	}
}

func TestPVCRegistrationReadOnlyWAL(t *testing.T) {
	root := t.TempDir()
	r := PVCRegistration{ClaimUID: "claim", RegistrationUID: "first", WorkloadUID: "sts", ClusterUID: "cluster", PodName: "pod", PeerIP: "10.43.0.3"}
	dir, err := r.directory(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteGateFile(root, filepath.Join(root, registrationFile), r); err != nil {
		t.Fatal(err)
	}
	// Simulate termination after publishing the marker, before mkdir.
	if got, exists, err := readRegistration(root); err != nil || !exists || got != r {
		t.Fatal("registration readback", err)
	}
	if err := ensureRegistrationDirectory(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "qlog")
	if err := checkPVCWAL(path); err == nil {
		t.Fatal("missing WAL accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("WAL was created")
	}
	wal, err := qlog.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	nonce := bytes.Repeat([]byte{0x14}, 32)
	if err := wal.BindIdentity(nonce); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ensureRegistrationDirectory(dir); err != nil {
		t.Fatal(err)
	}
	if err := checkPVCWAL(path); err != nil {
		t.Fatal(err)
	}
	r.RegistrationUID = "next"
	next, err := r.directory(root)
	if err != nil || next == dir {
		t.Fatal("new registration aliases retired WAL", err)
	}
	wal, err = qlog.OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	got, bound := wal.Identity()
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if !bound || !bytes.Equal(got, nonce) {
		t.Fatal("restart changed the WAL identity")
	}
}
