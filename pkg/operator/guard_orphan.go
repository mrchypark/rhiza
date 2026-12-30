package operator

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

const (
	guardAdoptOrphan        = "rhiza.mrchypark.dev/adopt-orphan-uid"
	guardPromoteOrphan      = "rhiza.mrchypark.dev/promote-orphan-uid"
	guardBreakGlassOpPrefix = "break-glass-"
)

var openOrphanAnchorBucket = func(ctx context.Context, p V1Alpha2RuntimeProfile) (objstore.Bucket, error) {
	return guardBucket(ctx, p)
}

// archivedGuardParent replaces only the missing GET. The caller still has
// to verify the complete transition, source history and Service cutover digest.
// Never combine this path with adoption of a missing cutover digest.
func archivedGuardParent(ctx context.Context, store *V1Alpha2StatusStore, parent, child V1Alpha2ClusterRef, svc object, plan V1Alpha2ApplicationInitPlan) (V1Alpha2AdmissionSnapshot, error) {
	var zero V1Alpha2AdmissionSnapshot
	ann := asObject(nested(svc, "metadata", "annotations"))
	if !validInitDigest(str(ann[guardCutover])) || ann[guardAdoptCutover] != nil || !guardSelector(svc, child.UID) {
		return zero, fmt.Errorf("missing guarded parent: orphan adoption requires existing Service cutover evidence (or break-glass promotion via %s=%s on both Service and RhizaCluster)", guardPromoteOrphan, child.UID)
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

// promoteBreakGlassOrphan is a last-resort operator recovery path for pre-handoff
// GuardOnly successors whose deleted parent CR cannot be recovered (e.g., audit
// logging was disabled and/or the Service lacks a recovery-cutover annotation).
//
// It requires two-key cluster-admin approval: rhiza.mrchypark.dev/promote-orphan-uid=<child.UID>
// on BOTH the selected Service and the live successor RhizaCluster. The caller
// (guardSuccessor) has already verified the child's consumed applicationInit,
// live S3 generation anchor, and evidence digest. This function additionally
// cross-verifies the Service selector, optional recovery-source binding, child
// Deployment ownership/UID, and Service stability before writing a conservative
// (Planned=false) recoveryHistory entry on the child.
func promoteBreakGlassOrphan(ctx context.Context, store *V1Alpha2StatusStore, a V1Alpha2AdmissionSnapshot, svc object, parent V1Alpha2ClusterRef, id, anchor string, plan V1Alpha2ApplicationInitPlan, p V1Alpha2RuntimeProfile) (V1Alpha2StatusSnapshot, error) {
	var zero V1Alpha2StatusSnapshot
	ref := a.status.ref
	svcAnn := asObject(nested(svc, "metadata", "annotations"))
	if svcAnn[guardPromoteOrphan] != ref.UID || svcAnn[guardAdoptOrphan] != nil || svcAnn[guardAdoptCutover] != nil {
		return zero, fmt.Errorf("break-glass orphan promotion requires %s=%s alone on the selected Service", guardPromoteOrphan, ref.UID)
	}
	if !guardSelector(svc, ref.UID) {
		return zero, fmt.Errorf("break-glass orphan promotion requires Service selector matching successor %s", ref.UID)
	}
	if uid, present := svcAnn[guardSource]; present && uid != parent.UID {
		return zero, fmt.Errorf("orphan Service refers to a different parent")
	}
	var childMeta struct{ Annotations map[string]string }
	if err := json.Unmarshal(a.status.object["metadata"], &childMeta); err != nil || childMeta.Annotations[guardPromoteOrphan] != ref.UID {
		return zero, fmt.Errorf("break-glass orphan promotion requires %s=%s on both Service and RhizaCluster %s", guardPromoteOrphan, ref.UID, ref.Name)
	}
	if !validInitDigest(id) || !validInitDigest(anchor) || ref.Name != guardTargetPrefix+id[:40] || !validInitString(parent.UID) || ref.UID == parent.UID {
		return zero, fmt.Errorf("break-glass orphan successor identity mismatch")
	}
	if hasV1Alpha2Transition(a.Transition()) {
		return zero, fmt.Errorf("break-glass orphan promotion rejected on transitioning successor")
	}
	// Verify the live external object-store anchor.json directly rather than
	// relying solely on the Kubernetes anchor ConfigMap.
	bootstrap, err := a.status.BootstrapPlan()
	if err != nil {
		return zero, fmt.Errorf("orphan bootstrap plan missing or invalid: %w", err)
	}
	expectedClusterID, err := opcontract.ManagedClusterID(ref.UID, 0)
	if err != nil || bootstrap.ClusterID != expectedClusterID {
		return zero, fmt.Errorf("orphan bootstrap clusterID does not match cluster UID")
	}
	_, targetPrefix, err := opcontract.ManagedNamespacePrefixes(p.Storage.ObjStorePrefix, ref.UID, 0, plan.AssignmentID, string(bootstrap.ClusterID))
	if err != nil {
		return zero, fmt.Errorf("resolve orphan object-store prefix: %w", err)
	}
	bucket, err := openOrphanAnchorBucket(ctx, p)
	if err != nil {
		return zero, fmt.Errorf("open orphan external anchor storage: %w", err)
	}
	defer func() { _ = bucket.Close() }()
	extAnchor, extHash, err := recovery.ReadGenerationAnchor(ctx, bucket, targetPrefix)
	if err != nil {
		return zero, fmt.Errorf("verify orphan external anchor: %w", err)
	}
	if err := recovery.ValidateGenerationAnchor(extAnchor); err != nil {
		return zero, fmt.Errorf("invalid orphan external anchor: %w", err)
	}
	if hex.EncodeToString(extHash[:]) != anchor || extAnchor.TargetPrefix != targetPrefix {
		return zero, fmt.Errorf("orphan external anchor differs from committed generation anchor")
	}
	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return zero, err
	}
	var dep struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	if err := store.Kube.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/deployments/"+depName, &dep); err != nil {
		return zero, fmt.Errorf("load orphan Deployment: %w", err)
	}
	m := dep.Metadata
	if dep.APIVersion != "apps/v1" || dep.Kind != "Deployment" || m.Name != depName || m.Namespace != ref.Namespace || m.UID != plan.DeploymentUID || m.DeletionTimestamp != nil ||
		!bootstrapOwner(m, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) {
		return zero, fmt.Errorf("guarded orphan Deployment differs from committed assignment")
	}
	svcUID := str(nested(svc, "metadata", "uid"))
	svcRV := str(nested(svc, "metadata", "resourceVersion"))
	svcName := str(nested(svc, "metadata", "name"))
	if !validInitString(svcUID) || !validInitString(svcRV) || !validInitString(svcName) {
		return zero, fmt.Errorf("invalid orphan Service metadata")
	}
	current, err := guardedService(ctx, store.Kube, "/api/v1/namespaces/"+ref.Namespace+"/services/"+svcName)
	if err != nil {
		return zero, fmt.Errorf("recheck orphan Service: %w", err)
	}
	if str(nested(current, "metadata", "uid")) != svcUID || str(nested(current, "metadata", "resourceVersion")) != svcRV || !guardSelector(current, ref.UID) {
		return zero, fmt.Errorf("orphan Service changed during break-glass verification")
	}
	history := guardLineage{{
		SourceUID:   parent.UID,
		TargetUID:   ref.UID,
		OperationID: guardBreakGlassOpPrefix + id[:40],
		Anchor:      anchor,
		CompletedAt: time.Now().UTC(),
		Planned:     false,
	}}
	updated, _, err := updateV1Alpha2AdmissionStatus(ctx, store, a, func(status, _ map[string]json.RawMessage) {
		status["recoveryHistory"] = mustMarshal(history)
	})
	if err != nil {
		return zero, err
	}
	return updated.status, nil
}
