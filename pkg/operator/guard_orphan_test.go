package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

func TestGuardOrphanCutover(t *testing.T) {
	_, _, fixture := authorityTestSetup(t)
	parent := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "parent", UID: "old"}
	p := testGuardProfile()
	intent := guardIntent{version: p.GuardVersion(), originalUID: "original"}
	id := intent.requestID(parent)
	child := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + id[:40], UID: "new"}
	plan := V1Alpha2ApplicationInitPlan{DeploymentUID: "deployment", AssignmentID: "assignment"}
	anchor := hashJSON("anchor")
	previous := guardLineage{{SourceUID: "original-parent", TargetUID: parent.UID, OperationID: "previous", Anchor: hashJSON("old"), CompletedAt: time.Now().UTC().Add(-time.Minute)}}
	cluster := func(ref V1Alpha2ClusterRef) object {
		var obj object
		if err := json.Unmarshal(mustMarshal(fixture.status.object), &obj); err != nil {
			t.Fatal(err)
		}
		for _, raw := range []any{obj["metadata"], nested(obj, "status", "authority", "owner")} {
			m := asObject(raw)
			m["uid"], m["name"] = ref.UID, ref.Name
		}
		asObject(nested(obj, "status", "authority"))["generation"] = 0
		return obj
	}
	old := cluster(parent)
	asObject(old["status"])["recoveryHistory"] = previous
	reservation := object{"ServiceUID": "original", "OperationID": "cutover", "TargetClusterUID": child.UID, "TargetAssignment": plan.AssignmentID}
	asObject(nested(old, "status", "authority"))["transition"] = reservation
	ann := object{guardAdoptOrphan: child.UID, guardSource: parent.UID}
	svc := incidentService(child.UID, ann)
	depName, _ := V1Alpha2GenesisDeploymentName(child.UID)
	meta := object{"name": depName, "namespace": "ns", "uid": "deployment", "ownerReferences": []object{{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "controller": true, "uid": child.UID, "name": child.Name}}}
	dep := object{"kind": "Deployment", "apiVersion": "apps/v1", "metadata": meta}
	secret := object{"apiVersion": "v1", "kind": "Secret", "immutable": true, "metadata": object{"name": "rhiza-orphan-new", "namespace": "ns", "uid": "archive"}}
	parentCode := http.StatusNotFound
	handoffCode := http.StatusNotFound
	writes := 0
	serviceChanged := false
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/"+child.Name+"/status"):
			writes++
			var updated object
			if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
				t.Error(err)
				return
			}
			asObject(updated["metadata"])["resourceVersion"] = "48"
			_ = json.NewEncoder(w).Encode(updated)
		case r.Method != http.MethodGet:
			t.Errorf("unexpected write %s %s", r.Method, r.URL.Path)
		case strings.HasSuffix(r.URL.Path, "/"+parent.Name):
			w.WriteHeader(parentCode)
		case r.URL.Path == "/api/v1/namespaces/ns/configmaps/"+guardHandoffName(child):
			w.WriteHeader(handoffCode)
		case r.URL.Path == "/api/v1/namespaces/ns/secrets/rhiza-orphan-new":
			secret["data"] = map[string][]byte{"parent.json": mustMarshal(old)}
			_ = json.NewEncoder(w).Encode(secret)
		case r.URL.Path == "/apis/apps/v1/namespaces/ns/deployments/"+depName:
			_ = json.NewEncoder(w).Encode(dep)
		case r.URL.Path == incidentPath:
			if serviceChanged {
				other := incidentService(child.UID, ann)
				asObject(other["metadata"])["resourceVersion"] = "8"
				_ = json.NewEncoder(w).Encode(other)
				return
			}
			_ = json.NewEncoder(w).Encode(svc)
		default:
			t.Errorf("unexpected GET %s", r.URL.Path)
		}
	})
	store := &V1Alpha2StatusStore{Kube: k}
	snapshot := func(ref V1Alpha2ClusterRef, obj object) V1Alpha2AdmissionSnapshot {
		raw, err := jsonObject(mustMarshal(obj))
		if err != nil {
			t.Fatal(err)
		}
		s, err := store.snapshot(ref, raw)
		if err != nil {
			t.Fatal(err)
		}
		a, err := parseV1Alpha2Admission(s)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	digest := guardCutoverDigest(svc, snapshot(parent, old), child.UID, "cutover", anchor, previous)
	ann[guardCutover] = digest
	live := snapshot(child, cluster(child))
	record := func() (V1Alpha2StatusSnapshot, error) {
		return recordGuardCutover(t.Context(), store, live, svc, parent, id, anchor, plan, p)
	}
	reject := func(reason string) {
		t.Helper()
		if _, err := record(); err == nil || writes != 0 {
			t.Fatalf("%s accepted: err=%v writes=%d", reason, err, writes)
		}
	}
	parentCode = http.StatusForbidden
	reject("forbidden parent")
	parentCode = http.StatusNotFound
	handoffCode = http.StatusForbidden
	reject("forbidden handoff")
	handoffCode = http.StatusNotFound
	delete(ann, guardAdoptOrphan)
	reject("no approval")
	ann[guardAdoptOrphan] = child.UID
	delete(ann, guardCutover)
	ann[guardAdoptCutover] = child.UID
	reject("combined adoption")
	delete(ann, guardAdoptCutover)
	ann[guardCutover] = digest
	ann[guardSource] = "other"
	reject("wrong parent")
	delete(ann, guardSource)
	secret["immutable"] = false
	reject("mutable archive")
	secret["immutable"] = true
	meta["uid"] = "recreated"
	reject("wrong deployment")
	meta["uid"] = plan.DeploymentUID
	serviceChanged = true
	reject("changed Service")
	serviceChanged = false
	reservation["unexpected"] = "tampered"
	reject("changed reservation")
	delete(reservation, "unexpected")
	previous[0].Planned = true
	reject("quota laundering")
	previous[0].Planned = false
	asObject(old["metadata"])["deletionTimestamp"] = time.Now().UTC()
	got, err := record()
	if err != nil {
		t.Fatal(err)
	}
	history, err := guardHistory(got)
	if err != nil || writes != 1 || len(history) != 2 || history[0] != previous[0] || history[1].OperationID != "cutover" || len(history.completions()) != 2 {
		t.Fatalf("history=%v err=%v writes=%d", history, err, writes)
	}
}

func TestGuardBreakGlassOrphanPromotion(t *testing.T) {
	_, _, fixture := authorityTestSetup(t)
	parent := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "parent", UID: "old"}
	p := testGuardProfile()
	intent := guardIntent{version: p.GuardVersion(), originalUID: "original"}
	id := intent.requestID(parent)
	child := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + id[:40], UID: "new"}
	n1, _ := opcontract.ManagedNodeID("p1")
	n2, _ := opcontract.ManagedNodeID("p2")
	n3, _ := opcontract.ManagedNodeID("p3")
	bootMembers := []V1Alpha2BootstrapMember{
		{PodUID: "p1", Member: quepaxa.Member{ID: n1, URL: "quic://10.0.0.1:4201", PeerURL: "quic://10.0.0.1:4201", LogURL: "quic://10.0.0.1:4201", PublicKey: quepaxa.PublicKey{1}}},
		{PodUID: "p2", Member: quepaxa.Member{ID: n2, URL: "quic://10.0.0.2:4201", PeerURL: "quic://10.0.0.2:4201", LogURL: "quic://10.0.0.2:4201", PublicKey: quepaxa.PublicKey{2}}},
		{PodUID: "p3", Member: quepaxa.Member{ID: n3, URL: "quic://10.0.0.3:4201", PeerURL: "quic://10.0.0.3:4201", LogURL: "quic://10.0.0.3:4201", PublicKey: quepaxa.PublicKey{3}}},
	}
	p.ApplicationProtocol = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	p.EvidenceFormat = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	var baseObj object
	if err := json.Unmarshal(mustMarshal(fixture.status.object), &baseObj); err != nil {
		t.Fatal(err)
	}
	logicalID := str(nested(baseObj, "spec", "logicalID"))
	plan, realBoot, err := BuildV1Alpha2RuntimePlan(child, logicalID, "deployment", p, bootMembers)
	if err != nil {
		t.Fatal(err)
	}
	_, targetPrefix, err := opcontract.ManagedNamespacePrefixes(p.Storage.ObjStorePrefix, child.UID, 0, plan.AssignmentID, string(realBoot.ClusterID))
	if err != nil {
		t.Fatal(err)
	}
	extBucket := objstore.NewInMemBucket()
	validExtAnchor := recovery.GenerationAnchor{
		Version:          1,
		OperationID:      "cutover",
		SourcePrefix:     "root/source",
		TargetPrefix:     targetPrefix,
		SourceManifest:   hashJSON("manifest"),
		SourceTip:        1,
		SourcePrefixHash: hashJSON("prefix"),
		SourceBootstrap:  hashJSON("bootstrap"),
		TargetMembership: recovery.MembershipRecord{Version: recovery.MembershipRecordVersion},
		Checkpoint: recovery.GenerationCheckpoint{
			Index:     1,
			RootHash:  hashJSON("root"),
			StateHash: hashJSON("state"),
		},
	}
	extAnchorRaw, err := json.Marshal(validExtAnchor)
	if err != nil {
		t.Fatal(err)
	}
	extAnchorSum := sha256.Sum256(extAnchorRaw)
	anchor := hex.EncodeToString(extAnchorSum[:])
	anchorKey := recovery.GenerationAnchorKey(targetPrefix)
	if err := extBucket.Upload(t.Context(), anchorKey, bytes.NewReader(extAnchorRaw)); err != nil {
		t.Fatal(err)
	}
	prevOpener := openOrphanAnchorBucket
	openOrphanAnchorBucket = func(context.Context, V1Alpha2RuntimeProfile) (objstore.Bucket, error) {
		return extBucket, nil
	}
	t.Cleanup(func() { openOrphanAnchorBucket = prevOpener })

	makeChild := func(childAnn map[string]string) object {
		var obj object
		if err := json.Unmarshal(mustMarshal(fixture.status.object), &obj); err != nil {
			t.Fatal(err)
		}
		for _, raw := range []any{obj["metadata"], nested(obj, "status", "authority", "owner")} {
			m := asObject(raw)
			m["uid"], m["name"] = child.UID, child.Name
		}
		if len(childAnn) > 0 {
			asObject(obj["metadata"])["annotations"] = childAnn
		}
		logicalID := str(nested(obj, "spec", "logicalID"))
		storageID := genesisStorageID(child.UID)
		asObject(nested(obj, "status", "authority"))["generation"] = 0
		asObject(nested(obj, "status", "authority", "binding"))["deploymentUID"] = plan.DeploymentUID
		asObject(nested(obj, "status", "authority", "binding"))["storageID"] = storageID
		asObject(nested(obj, "status", "authority"))["evidence"] = object{"digest": hashJSON("evidence")}
		asObject(obj["spec"])["genesisIntent"] = "Create"
		asObject(obj["spec"])["applicationProtocol"] = opcontract.ManagedRequestAppendOnlyApplicationProtocol
		asObject(obj["spec"])["replicas"] = 3
		asObject(obj["status"])["genesis"] = object{
			"ownerUID":      child.UID,
			"logicalID":     logicalID,
			"deploymentUID": plan.DeploymentUID,
			"storageID":     storageID,
			"intentHash":    genesisHash(child, logicalID, plan.DeploymentUID, storageID),
		}
		var bootObj object
		_ = json.Unmarshal(mustMarshal(realBoot), &bootObj)
		asObject(obj["status"])["bootstrapPlan"] = bootObj
		var initObj object
		_ = json.Unmarshal(mustMarshal(V1Alpha2ApplicationInitAssignment{
			State:                 "Consumed",
			Plan:                  plan,
			InitialEvidenceDigest: hashJSON(object{"digest": hashJSON("evidence")}),
		}), &initObj)
		asObject(obj["status"])["applicationInit"] = initObj
		return obj
	}

	// Note: NO guardCutover annotation on Service (covers clusters where
	// recovery-cutover is also missing).
	svcAnn := object{guardPromoteOrphan: child.UID}
	svc := incidentService(child.UID, svcAnn)
	depName, _ := V1Alpha2GenesisDeploymentName(child.UID)
	depMeta := object{"name": depName, "namespace": "ns", "uid": plan.DeploymentUID, "ownerReferences": []object{{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "controller": true, "uid": child.UID, "name": child.Name}}}
	dep := object{"kind": "Deployment", "apiVersion": "apps/v1", "metadata": depMeta}

	parentCode := http.StatusNotFound
	handoffCode := http.StatusNotFound
	writes := 0
	serviceChanged := false
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/"+child.Name+"/status"):
			writes++
			var updated object
			if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
				t.Error(err)
				return
			}
			asObject(updated["metadata"])["resourceVersion"] = "48"
			_ = json.NewEncoder(w).Encode(updated)
		case r.Method != http.MethodGet:
			t.Errorf("unexpected write %s %s", r.Method, r.URL.Path)
		case strings.HasSuffix(r.URL.Path, "/"+parent.Name):
			w.WriteHeader(parentCode)
		case r.URL.Path == "/api/v1/namespaces/ns/configmaps/"+guardHandoffName(child):
			w.WriteHeader(handoffCode)
		case r.URL.Path == "/apis/apps/v1/namespaces/ns/deployments/"+depName:
			_ = json.NewEncoder(w).Encode(dep)
		case r.URL.Path == incidentPath:
			if serviceChanged {
				other := incidentService(child.UID, svcAnn)
				asObject(other["metadata"])["resourceVersion"] = "8"
				_ = json.NewEncoder(w).Encode(other)
				return
			}
			_ = json.NewEncoder(w).Encode(svc)
		default:
			t.Errorf("unexpected GET %s", r.URL.Path)
		}
	})
	store := &V1Alpha2StatusStore{Kube: k}
	snapshot := func(obj object) V1Alpha2AdmissionSnapshot {
		raw, err := jsonObject(mustMarshal(obj))
		if err != nil {
			t.Fatal(err)
		}
		s, err := store.snapshot(child, raw)
		if err != nil {
			t.Fatal(err)
		}
		a, err := parseV1Alpha2Admission(s)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}

	childAnn := map[string]string{guardPromoteOrphan: child.UID}
	record := func() (V1Alpha2StatusSnapshot, error) {
		return recordGuardCutover(t.Context(), store, snapshot(makeChild(childAnn)), svc, parent, id, anchor, plan, p)
	}
	reject := func(reason string) {
		t.Helper()
		if _, err := record(); err == nil || writes != 0 {
			t.Fatalf("%s accepted: err=%v writes=%d", reason, err, writes)
		}
	}

	// Never bypass 403 on parent or handoff ConfigMap.
	parentCode = http.StatusForbidden
	reject("forbidden parent")
	parentCode = http.StatusNotFound
	handoffCode = http.StatusForbidden
	reject("forbidden handoff")
	handoffCode = http.StatusNotFound

	// Two-key approval: missing child annotation must fail closed.
	childAnn = nil
	reject("missing child approval")
	childAnn = map[string]string{guardPromoteOrphan: "wrong-uid"}
	reject("wrong child approval")
	childAnn = map[string]string{guardPromoteOrphan: child.UID}

	// Cannot combine promote-orphan-uid with adopt-orphan-uid or adopt-cutover-uid.
	svcAnn[guardAdoptOrphan] = child.UID
	reject("combined adopt-orphan-uid")
	delete(svcAnn, guardAdoptOrphan)
	svcAnn[guardAdoptCutover] = child.UID
	reject("combined adopt-cutover-uid")
	delete(svcAnn, guardAdoptCutover)

	// Conflicting recovery-source on Service must fail closed.
	svcAnn[guardSource] = "other-parent"
	reject("wrong recovery-source")
	svcAnn[guardSource] = parent.UID

	// Wrong Deployment UID must fail closed.
	depMeta["uid"] = "recreated"
	reject("wrong deployment uid")
	depMeta["uid"] = plan.DeploymentUID

	// Concurrent Service RV change must fail closed.
	serviceChanged = true
	reject("changed service rv")
	serviceChanged = false

	// Missing or mismatched live external object-store anchor.json must fail closed.
	if err := extBucket.Delete(t.Context(), anchorKey); err != nil {
		t.Fatal(err)
	}
	reject("missing external anchor")
	tampered := validExtAnchor
	tampered.OperationID = "tampered"
	tamperedRaw, _ := json.Marshal(tampered)
	if err := extBucket.Upload(t.Context(), anchorKey, bytes.NewReader(tamperedRaw)); err != nil {
		t.Fatal(err)
	}
	reject("mismatched external anchor")
	if err := extBucket.Upload(t.Context(), anchorKey, bytes.NewReader(extAnchorRaw)); err != nil {
		t.Fatal(err)
	}

	// Happy path: promotes orphan with conservative Planned=false history entry.
	got, err := record()
	if err != nil {
		t.Fatalf("break-glass orphan promotion failed: %v", err)
	}
	history, err := guardHistory(got)
	if err != nil || writes != 1 || len(history) != 1 ||
		history[0].SourceUID != parent.UID || history[0].TargetUID != child.UID ||
		history[0].Anchor != anchor || history[0].Planned ||
		history[0].OperationID != guardBreakGlassOpPrefix+id[:40] {
		t.Fatalf("unexpected history=%+v err=%v writes=%d", history, err, writes)
	}

	// Conservative 24h quota gate: even when MaxRecoveriesPerDay > 1, automatic
	// recovery stays blocked until the 24h window passes, then unblocks.
	pol := testGuardProfile().Policy
	pol.MaxRecoveriesPerDay = 5
	obs := AutoObservation{Known: true, StoreAvailable: true, Durability: "before-ack", Voters: 3}
	within24h := history[0].CompletedAt.Add(time.Hour)
	if decision, _ := DecideAutoRecovery(guardHistoryPolicy(pol), obs, within24h, within24h.Add(-time.Minute), history.completions()); decision != AutoBlocked {
		t.Fatalf("expected automatic recovery blocked within 24h of break-glass promotion, got %v", decision)
	}
	after24h := history[0].CompletedAt.Add(25 * time.Hour)
	if decision, reason := DecideAutoRecovery(guardHistoryPolicy(pol), obs, after24h, after24h.Add(-time.Minute), history.completions()); decision != AutoRecover {
		t.Fatalf("expected automatic recovery allowed after 24h, got %v (%s)", decision, reason)
	}
}
