package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
)

// ReconcileV1Alpha2ManagedProduction installs production guardrails that do
// not participate in membership. It is idempotent and never rewrites a
// divergence silently.
func ReconcileV1Alpha2ManagedProduction(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef) error {
	store := &V1Alpha2StatusStore{Kube: kube}
	snapshot, err := store.Load(ctx, ref)
	if err != nil {
		return err
	}
	if _, err := snapshot.BootstrapPlan(); err != nil {
		return err
	}
	rawCluster, err := json.Marshal(snapshot.object)
	if err != nil {
		return err
	}
	c, err := DecodeV1Alpha2Cluster(rawCluster)
	if err != nil {
		return err
	}
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return err
	}
	workloadUID := snapshot.Authority().Binding.DeploymentUID
	workloadKind := "Deployment"
	if c.Spec.ManagedPVC() {
		workloadKind = "StatefulSet"
	}
	if !c.Spec.PodDisruptionBudgetEnabled() {
		cleanupManagedPDB(ctx, kube, ref, name, workloadKind, workloadUID, "disabled")
		return nil
	}
	clearManagedPDBCleanupState(ref.UID)
	labels := map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"}
	policy := c.Spec.DeletionPolicy
	if policy == "" {
		policy = "Orphan"
	}
	owner := []any{map[string]any{"apiVersion": "apps/v1", "kind": workloadKind, "name": name, "uid": workloadUID, "controller": true}}
	pdbName := name + "-pdb"
	desired := map[string]any{
		"apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
		"metadata": map[string]any{"name": pdbName, "namespace": ref.Namespace, "labels": labels, "ownerReferences": owner},
		"spec":     map[string]any{"maxUnavailable": 1, "selector": map[string]any{"matchLabels": labels}},
	}
	base := "/apis/policy/v1/namespaces/" + ref.Namespace + "/poddisruptionbudgets"
	var live map[string]json.RawMessage
	if err := kube.Get(ctx, base+"/"+pdbName, &live); err != nil {
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
			return fmt.Errorf("read managed PodDisruptionBudget: %w", err)
		}
		postErr := kube.Post(ctx, base, desired, nil)
		if postErr != nil {
			var postAPIErr *APIError
			if !errors.As(postErr, &postAPIErr) || postAPIErr.StatusCode != http.StatusConflict {
				return fmt.Errorf("create managed PodDisruptionBudget: %w", postErr)
			}
		}
		if err := kube.Get(ctx, base+"/"+pdbName, &live); err != nil {
			return fmt.Errorf("read managed PodDisruptionBudget: %w", err)
		}
	}
	var got struct {
		APIVersion, Kind string
		Metadata         struct {
			Name, Namespace, UID string
			Labels               map[string]string
			OwnerReferences      []v1alpha2BootstrapOwner
			DeletionTimestamp    *string
		}
		Spec map[string]json.RawMessage
	}
	b, _ := json.Marshal(live)
	if json.Unmarshal(b, &got) != nil || got.APIVersion != "policy/v1" || got.Kind != "PodDisruptionBudget" || got.Metadata.Name != pdbName || got.Metadata.Namespace != ref.Namespace || got.Metadata.UID == "" || got.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(got.Metadata.Labels, labels) {
		return fmt.Errorf("managed PodDisruptionBudget identity mismatch")
	}
	// Accept workload-owned PDBs (Deployment/StatefulSet, so Kubernetes GC
	// cleans up the PDB automatically when the workload is deleted) as well as
	// legacy pre-upgrade PDBs matching deletionPolicy (Orphan unowned or Delete
	// CR-owned) so existing clusters upgrade without disruption.
	meta := v1alpha2BootstrapMetadata{OwnerReferences: got.Metadata.OwnerReferences}
	workloadOwned := workloadUID != "" && bootstrapOwner(meta, "apps/v1", workloadKind, name, workloadUID)
	legacyDeleteOwned := policy == "Delete" && bootstrapOwner(meta, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID)
	legacyOrphan := policy == "Orphan" && len(got.Metadata.OwnerReferences) == 0
	if !workloadOwned && !legacyDeleteOwned && !legacyOrphan {
		return fmt.Errorf("managed PodDisruptionBudget owner mismatch")
	}
	selector, _ := json.Marshal(map[string]any{"matchLabels": labels})
	if !sameJSON(got.Spec["maxUnavailable"], json.RawMessage("1")) || len(bytes.TrimSpace(got.Spec["minAvailable"])) != 0 || !sameJSON(got.Spec["selector"], selector) {
		return fmt.Errorf("managed PodDisruptionBudget contract mismatch")
	}
	return nil
}
