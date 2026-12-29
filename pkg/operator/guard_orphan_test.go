package operator

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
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
