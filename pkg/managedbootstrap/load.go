// Package managedbootstrap validates the installed managed SQL startup inputs.
// It starts no application listener and does not relax live authority checks.
package managedbootstrap

import (
	"context"
	"errors"
	"os"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/operator"
)

type ConfigRequest struct {
	Kube                                    *operator.Kubernetes
	Ref                                     operator.V1Alpha2ClusterRef
	PodName, PodUID                         string
	IdentityPath, BootstrapPath, RepairPath string
	Profile                                 operator.V1Alpha2RuntimeProfile
}

// LoadConfig returns verified configuration and an owned SDK cleanup function.
// Cleanup must run after Host.Close; failed/partial local evidence is preserved.
func LoadConfig(ctx context.Context, r ConfigRequest) (managedsql.Config, func() error, error) {
	// Check before resolving any PVC or learner handoff. The original voter
	// path additionally verifies the live assignment and recovery anchor.
	guard := r.Profile.GuardOnly
	env := os.Getenv(operator.GenerationGuardEnv)
	if (guard == nil && env != "") || (guard != nil && (env == "" || env != guard.Version)) {
		return managedsql.Config{}, func() error { return nil }, errors.New("managed writer guard differs from installed profile")
	}
	ctx, r, err := r.resolvePVC(ctx)
	if err != nil {
		return managedsql.Config{}, func() error { return nil }, err
	}
	cfg, err := ManagedConfig(ctx, r.Kube, r.Ref, r.PodName, r.PodUID, r.IdentityPath, r.BootstrapPath, r.Profile)
	if errors.Is(err, ErrLearnerAdmissionPending) {
		if r.Profile.GuardOnly != nil {
			return managedsql.Config{}, func() error { return nil }, errors.New("guard-only writers require original membership")
		}
		return ManagedRepairConfig(ctx, r.Kube, r.Ref, r.PodName, r.PodUID, r.IdentityPath, r.BootstrapPath, r.RepairPath, r.Profile)
	}
	return cfg, func() error { return nil }, err
}
