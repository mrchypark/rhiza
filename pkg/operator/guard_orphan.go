package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

const guardAdoptOrphan = "rhiza.mrchypark.dev/adopt-orphan-uid"

// archivedGuardParent replaces only the missing GET. The caller still has
// to verify the complete transition, source history and Service cutover digest.
// Never combine this path with adoption of a missing cutover digest.
func archivedGuardParent(ctx context.Context, store *V1Alpha2StatusStore, parent, child V1Alpha2ClusterRef, svc object, plan V1Alpha2ApplicationInitPlan) (V1Alpha2AdmissionSnapshot, error) {
	var zero V1Alpha2AdmissionSnapshot
	ann := asObject(nested(svc, "metadata", "annotations"))
	if !validInitDigest(str(ann[guardCutover])) || ann[guardAdoptCutover] != nil || !guardSelector(svc, child.UID) {
		return zero, fmt.Errorf("missing guarded parent: orphan adoption requires existing Service cutover evidence")
	}
	// Arming can remove recovery-source. When it is present it must agree
	// with the source bound by both the target and the cutover digest.
	if uid, present := ann[guardSource]; present && uid != parent.UID {
		return zero, fmt.Errorf("orphan Service refers to a different parent")
	}
	name := "rhiza-orphan-" + child.UID
	if !validNamespace(name) || ann[guardAdoptOrphan] != child.UID {
		return zero, fmt.Errorf("missing guarded parent: provide archived parent in immutable Secret %s and set %s=%s on the selected Service", name, guardAdoptOrphan, child.UID)
	}
	var secret struct {
		APIVersion, Kind string
		Immutable        bool
		Metadata         v1alpha2BootstrapMetadata
		Data             map[string][]byte
	}
	if err := store.Kube.Get(ctx, "/api/v1/namespaces/"+child.Namespace+"/secrets/"+name, &secret); err != nil {
		return zero, fmt.Errorf("load guarded parent archive: %w", err)
	}
	m := secret.Metadata
	if secret.APIVersion != "v1" || secret.Kind != "Secret" || !secret.Immutable || m.Name != name || m.Namespace != child.Namespace || m.UID == "" || m.DeletionTimestamp != nil {
		return zero, fmt.Errorf("invalid guarded parent archive Secret")
	}
	obj, err := jsonObject(secret.Data["parent.json"])
	if err != nil {
		return zero, fmt.Errorf("invalid guarded parent archive JSON")
	}
	// DELETE audit responseObjects may already have a deletion timestamp.
	// This is historical evidence only, never a live admission or write target.
	meta, err := jsonObject(obj["metadata"])
	if err != nil {
		return zero, fmt.Errorf("invalid archived parent metadata")
	}
	if raw, ok := meta["deletionTimestamp"]; ok && string(raw) != "null" {
		var deleted time.Time
		if json.Unmarshal(raw, &deleted) != nil || deleted.IsZero() {
			return zero, fmt.Errorf("invalid archived parent deletion timestamp")
		}
		delete(meta, "deletionTimestamp")
		obj["metadata"] = mustMarshal(meta)
	}
	snapshot, err := store.snapshot(parent, obj)
	if err != nil {
		return zero, fmt.Errorf("verify archived guarded parent: %w", err)
	}
	snapshot.store, snapshot.resourceVersion = nil, ""
	source, err := parseV1Alpha2Admission(snapshot)
	if err != nil {
		return zero, fmt.Errorf("verify archived guarded admission: %w", err)
	}
	var transition struct{ ServiceUID string }
	if json.Unmarshal(source.Transition(), &transition) != nil || transition.ServiceUID != nested(svc, "metadata", "uid") {
		return zero, fmt.Errorf("orphan Service identity differs from archived reservation")
	}
	depName, err := V1Alpha2GenesisDeploymentName(child.UID)
	if err != nil {
		return zero, err
	}
	var dep struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	if err := store.Kube.Get(ctx, "/apis/apps/v1/namespaces/"+child.Namespace+"/deployments/"+depName, &dep); err != nil {
		return zero, fmt.Errorf("load orphan Deployment: %w", err)
	}
	m = dep.Metadata
	if dep.APIVersion != "apps/v1" || dep.Kind != "Deployment" || m.Name != depName || m.Namespace != child.Namespace || m.UID != plan.DeploymentUID || m.DeletionTimestamp != nil ||
		!bootstrapOwner(m, V1Alpha2APIVersion, "RhizaCluster", child.Name, child.UID) {
		return zero, fmt.Errorf("guarded orphan Deployment differs from committed assignment")
	}
	current, err := guardedService(ctx, store.Kube, "/api/v1/namespaces/"+child.Namespace+"/services/"+str(nested(svc, "metadata", "name")))
	if err != nil {
		return zero, fmt.Errorf("recheck orphan Service: %w", err)
	}
	if nested(current, "metadata", "uid") != transition.ServiceUID || nested(current, "metadata", "resourceVersion") != nested(svc, "metadata", "resourceVersion") {
		return zero, fmt.Errorf("orphan Service changed during verification")
	}
	return source, nil
}
