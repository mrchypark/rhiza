package managedbootstrap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/qlog"
)

// PVCRegistration binds one immutable voter directory to its first Pod.
// Its UID is never substituted for the live Pod UID on Kubernetes reads.
type PVCRegistration struct {
	ClusterUID      string `json:"clusterUID"`
	WorkloadUID     string `json:"workloadUID"`
	PodName         string `json:"podName"`
	ClaimUID        string `json:"claimUID"`
	RegistrationUID string `json:"registrationUID"`
	PeerIP          string `json:"peerIP"`
}

const registrationFile = "pvc-registration.json"

func (r PVCRegistration) directory(root string) (string, error) {
	id, err := types.ManagedNodeID(r.RegistrationUID)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, string(id)), nil
}

func readRegistration(root string) (PVCRegistration, bool, error) {
	var reg PVCRegistration
	path := filepath.Join(root, registrationFile)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return reg, false, nil
	}
	if err := ReadGateFile(path, &reg, 4096, true); err != nil {
		return reg, false, pvcHandoffError(path, err)
	}
	if reg.RegistrationUID == "" || reg.ClaimUID == "" || reg.WorkloadUID == "" || reg.PodName == "" || reg.ClusterUID == "" || reg.PeerIP == "" {
		return reg, false, errors.New("incomplete PVC registration")
	}
	return reg, true, nil
}

func pvcHandoffError(path string, err error) error {
	if info, statErr := os.Lstat(path); statErr == nil && info.Mode().IsRegular() && info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("PVC %s has non-private mode %04o; check volume fsGroup policy: %w", filepath.Base(path), info.Mode().Perm(), err)
	}
	return fmt.Errorf("PVC %s: %w", filepath.Base(path), err)
}

func (r PVCRegistration) verify(ctx context.Context, kube *operator.Kubernetes, ref operator.V1Alpha2ClusterRef, podName, liveUID string) error {
	if r.ClusterUID != ref.UID || r.PodName != podName {
		return errors.New("PVC belongs to another cluster or ordinal")
	}
	binding, err := operator.ManagedStatefulPod(ctx, kube, ref, r.WorkloadUID, podName, liveUID)
	if err != nil {
		return err
	}
	if binding.ClaimUID != r.ClaimUID || binding.WorkloadUID != r.WorkloadUID || binding.PeerIP != r.PeerIP {
		return errors.New("PVC, workload or peer Service changed")
	}
	return nil
}

// PreparePVCRegistration never overwrites a previous voter's identity or WAL.
// A completed membership change can retire an ordinal. A later up-step then
// allocates a distinct directory; a missing or unresolved roster is not proof.
func PreparePVCRegistration(ctx context.Context, kube *operator.Kubernetes, ref operator.V1Alpha2ClusterRef, podName, liveUID, identityPath string) (PVCRegistration, string, error) {
	var zero PVCRegistration
	root := filepath.Dir(identityPath)
	old, exists, err := readRegistration(root)
	if err != nil {
		return zero, "", err
	}
	if exists {
		if err := old.verify(ctx, kube, ref, podName, liveUID); err != nil {
			return zero, "", err
		}
		dir, err := old.directory(root)
		if err != nil {
			return zero, "", err
		}
		identity := filepath.Join(dir, filepath.Base(identityPath))
		if old.RegistrationUID == liveUID {
			return old, identity, ensureRegistrationDirectory(dir)
		}
		retained, err := old.current(ctx, kube, ref, identity)
		if err != nil {
			return zero, "", err
		}
		if retained {
			return old, identity, nil
		}
	} else {
		entries, err := os.ReadDir(root)
		if err != nil {
			return zero, "", err
		}
		for _, entry := range entries {
			if entry.Name() != "lost+found" && entry.Name() != ".tmp" {
				return zero, "", errors.New("unregistered PVC is not empty; preserve existing data")
			}
		}
	}
	b, err := operator.ManagedStatefulPod(ctx, kube, ref, "", podName, liveUID)
	if err != nil {
		return zero, "", err
	}
	reg := PVCRegistration{ClusterUID: ref.UID, WorkloadUID: b.WorkloadUID, PodName: podName, ClaimUID: b.ClaimUID, RegistrationUID: liveUID, PeerIP: b.PeerIP}
	dir, err := reg.directory(root)
	if err != nil {
		return zero, "", err
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		return zero, "", errors.Join(errors.New("new PVC voter directory must be absent"), err)
	}
	// Publish first: a crash cannot leave an unregistered voter directory.
	if err := WriteGateFile(root, filepath.Join(root, registrationFile), reg); err != nil {
		return zero, "", err
	}
	return reg, filepath.Join(dir, filepath.Base(identityPath)), ensureRegistrationDirectory(dir)
}

func ensureRegistrationDirectory(dir string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("new PVC registration directory: %w", err)
		}
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			return errors.Join(errors.New("invalid PVC voter directory"), err)
		}
	}
	return nil
}

func (r PVCRegistration) current(ctx context.Context, kube *operator.Kubernetes, ref operator.V1Alpha2ClusterRef, identity string) (bool, error) {
	id, err := types.ManagedNodeID(r.RegistrationUID)
	if err != nil {
		return false, err
	}
	cluster, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		return false, err
	}
	token, err := ReadIdentityFile(identity, string(cluster), string(id))
	if err != nil {
		return false, err
	}
	key := rhiza.PeerPublicKey(string(cluster), string(id), token)
	store := &operator.V1Alpha2StatusStore{Kube: kube}
	snap, err := store.Load(ctx, ref)
	if err != nil {
		return false, err
	}
	plan, err := snap.BootstrapPlan()
	if err != nil {
		return false, err
	}
	if plan.ClusterID != cluster || snap.Authority().Binding.DeploymentUID != r.WorkloadUID {
		return false, errors.New("PVC bootstrap authority mismatch")
	}
	initial := false
	for _, m := range plan.Members {
		if m.Member.ID == id {
			if m.PodUID != r.RegistrationUID || m.Member.PublicKey != key {
				return false, errors.New("PVC initial member key mismatch")
			}
			initial = true
		}
	}
	if !initial {
		var saved RepairGateFile
		path := filepath.Join(filepath.Dir(identity), filepath.Base(RepairHandoffPath))
		if err := ReadGateFile(path, &saved, RepairFileLimit, true); err != nil {
			return false, pvcHandoffError(path, err)
		}
		p := saved.Repair.Plan
		if p.Replacement.NodeID != id || p.Replacement.PodUID != r.RegistrationUID || p.Replacement.PublicKey != key || p.DeploymentUID != r.WorkloadUID || p.ClusterUID != r.ClusterUID || p.Replacement.PodName != r.PodName || saved.Binding.ClaimUID != r.ClaimUID {
			return false, errors.New("PVC learner origin mismatch")
		}
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return false, err
	}
	if a.Authority() != snap.Authority() || len(bytes.TrimSpace(a.Transition())) != 0 && !bytes.Equal(bytes.TrimSpace(a.Transition()), []byte("null")) {
		return false, errors.New("PVC registration authority changed")
	}
	record, ok := a.Repair()
	member, err := pvcMemberCurrent(id, initial, record, ok)
	if err != nil || !member {
		return false, err
	}
	if err := checkPVCWAL(filepath.Join(filepath.Dir(identity), "data", "qlog")); err != nil {
		return false, err
	}
	return true, nil
}

func pvcMemberCurrent(id types.NodeID, initial bool, record operator.V1Alpha2RepairRecord, ok bool) (bool, error) {
	if !ok && !initial {
		return false, errors.New("PVC learner has no current membership record")
	}
	if ok {
		if record.State != "Completed" || record.Completion == nil || record.Completion.Kind != "Terminal" || len(record.Completion.FinalVoterIDs) == 0 || !slices.Equal(record.Completion.FinalVoterIDs, record.Plan.FinalVoterIDs) {
			return false, errors.New("PVC membership is unresolved")
		}
		if !slices.Contains(record.Completion.FinalVoterIDs, id) {
			return false, nil
		}
	}
	return true, nil
}

func checkPVCWAL(dir string) error {
	wal, err := qlog.OpenReadOnly(dir)
	if err != nil {
		return err
	}
	_, bound := wal.Identity()
	if err := wal.Close(); err != nil {
		return err
	}
	if !bound {
		return errors.New("PVC registration has no bound WAL")
	}
	// Node.OpenManaged verifies the exact local nonce against the remote
	// registration and certified history before allowing this member to serve.
	return nil
}

type livePVCKey struct{}
type livePVC struct {
	registration PVCRegistration
	liveUID      string
}

func (r ConfigRequest) resolvePVC(ctx context.Context) (context.Context, ConfigRequest, error) {
	root := filepath.Dir(r.IdentityPath)
	reg, present, err := readRegistration(root)
	if err != nil || !present {
		return ctx, r, err
	}
	if r.Profile.HasGuardProfile() {
		return ctx, r, errors.New("guard-only writers cannot adopt a PVC registration")
	}
	if err := reg.verify(ctx, r.Kube, r.Ref, r.PodName, r.PodUID); err != nil {
		return ctx, r, err
	}
	dir, err := reg.directory(root)
	if err != nil {
		return ctx, r, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return ctx, r, errors.New("invalid voter directory on PVC")
	}
	if r.PodUID != reg.RegistrationUID {
		current, err := reg.current(ctx, r.Kube, r.Ref, filepath.Join(dir, filepath.Base(r.IdentityPath)))
		if err != nil || !current {
			return ctx, r, errors.Join(errors.New("PVC voter no longer active"), err)
		}
	}
	ctx = context.WithValue(ctx, livePVCKey{}, livePVC{reg, r.PodUID})
	r.PodUID = reg.RegistrationUID
	r.IdentityPath = filepath.Join(dir, filepath.Base(r.IdentityPath))
	r.BootstrapPath = filepath.Join(dir, filepath.Base(r.BootstrapPath))
	r.RepairPath = filepath.Join(dir, filepath.Base(r.RepairPath))
	return ctx, r, nil
}
