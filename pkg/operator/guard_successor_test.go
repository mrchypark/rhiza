package operator

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Use the actual append-only archive, seal, fork, pin and initialization
// implementations. Only the Kubernetes objects and writer probes are fakes.
func TestGuardSuccessiveForks(t *testing.T) {
	for _, factory := range []func() V1Alpha2RuntimeProfile{testGuardProfile, asyncGuardProfile} {
		p := factory()
		p.Storage.EnableReconfiguration = true
		t.Run(p.GuardVersion(), func(t *testing.T) { testGuardChain(t, p) })
	}
}

func testGuardChain(t *testing.T, p V1Alpha2RuntimeProfile) {
	ctx := t.Context()
	original, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, p.Storage.ObjStoreDurability)
	source, err := original.Load(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	var first object
	if err := json.Unmarshal(mustMarshal(source.object), &first); err != nil {
		t.Fatal(err)
	}
	const base = "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters"
	const pins = "/api/v1/namespaces/ns/configmaps"
	svc := incidentService(ref.UID, object{})
	asObject(svc["metadata"])["name"] = p.Service
	asObject(svc["spec"])["ports"] = []any{object{"port": 8080}}
	live := map[string]object{base + "/" + ref.Name: first, "/api/v1/namespaces/ns/services/" + p.Service: svc}
	rv := 10
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		url := r.URL.Path
		if r.Method == http.MethodGet {
			if live[url] == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(live[url])
			return
		}
		var body object
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		switch {
		case r.Method == http.MethodPost && (url == base || url == pins):
			url += "/" + str(nested(body, "metadata", "name"))
			if live[url] != nil {
				w.WriteHeader(http.StatusConflict)
				return
			}
		case r.Method == http.MethodPut && (strings.HasSuffix(url, "/status") || url == "/api/v1/namespaces/ns/services/"+p.Service):
			url = strings.TrimSuffix(url, "/status")
			rv++
			asObject(body["metadata"])["resourceVersion"] = fmt.Sprint(rv)
		default:
			t.Errorf("unexpected request %s %s", r.Method, url)
			http.NotFound(w, r)
			return
		}
		live[url] = body
		_ = json.NewEncoder(w).Encode(body)
	})
	store := &V1Alpha2StatusStore{Kube: k}
	var history guardLineage
	for i := 1; i <= 2; i++ {
		a, err := LoadV1Alpha2Admission(ctx, store, ref)
		if err != nil {
			t.Fatal(err)
		}
		ann := asObject(nested(svc, "metadata", "annotations"))
		ann[guardArmed] = "old"
		intent := &guardIntent{version: p.GuardVersion(), guardChecks: incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}, kube: k, path: "/api/v1/namespaces/ns/services/" + p.Service, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority()}
		if err := intent.bind(svc, ref, nil); err != nil {
			t.Fatal(err)
		}
		id := intent.requestID(ref)
		target := stagedBeforeAckTarget(t, a.status)
		target.Ref = V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + id[:40], UID: fmt.Sprintf("target-%d", i)}
		depUID := fmt.Sprintf("deployment-%d", i)
		cluster, err := types.ManagedClusterID(target.Ref.UID, 0)
		if err != nil {
			t.Fatal(err)
		}
		for n := range target.Bootstrap.Members {
			m := &target.Bootstrap.Members[n].Member
			m.PublicKey = quepaxa.PublicKey(network.PeerPublicKey(cluster, m.ID, fmt.Sprintf("next-peer-%d", n)))
		}
		target.Assignment, target.Bootstrap, err = BuildV1Alpha2RuntimePlan(target.Ref, "logical", depUID, p, target.Bootstrap.Members)
		if err != nil {
			t.Fatal(err)
		}
		var spec V1Alpha2ClusterSpec
		if err := json.Unmarshal(a.status.object["spec"], &spec); err != nil {
			t.Fatal(err)
		}
		spec.AutomaticRecovery = "B"
		spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName, Key: "runtime.json"}
		app := V1Alpha2Container{
			Name:           "sql",
			Image:          p.WriterImage,
			Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
			ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080, Path: "/readyz"}},
		}
		spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{app}
		stage, err := guardSourceStage(a.status, spec, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = stageGuardTarget(ctx, k, stage, p, target.Ref.Name, id, ""); !errors.Is(err, ErrV1Alpha2BootstrapPending) {
			t.Fatal(err)
		}
		cr := live[base+"/"+target.Ref.Name]
		if nested(cr, "spec", "automaticRecovery") != "B" {
			t.Fatal("lost policy")
		}
		asObject(cr["metadata"])["uid"] = target.Ref.UID
		asObject(cr["metadata"])["resourceVersion"] = "1"
		if s, err := selectedGuardSuccessor(ctx, k, target.Ref, p); err != nil || s.object != nil {
			t.Fatal("unselected candidate reconciled", err)
		}
		req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: id, Target: target, Guards: intent}
		result, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
		if err != nil {
			t.Fatalf("fork %d: %v", i, err)
		}
		if err = VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
			t.Fatal(err)
		}
		if err = installGuardPin(ctx, k, p, target, result.AnchorHash); err != nil {
			t.Fatal(err)
		}
		dep, _ := V1Alpha2GenesisDeploymentName(target.Ref.UID)
		live["/apis/apps/v1/namespaces/ns/deployments/"+dep] = object{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": object{"namespace": "ns", "name": dep, "uid": depUID, "resourceVersion": "1", "labels": object{guardClusterLabel: target.Ref.UID, guardGenerationLabel: "0"}, "ownerReferences": []object{{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": target.Ref.Name, "uid": target.Ref.UID, "controller": true}}}}
		if _, err = InitializeV1Alpha2AuthorityWithBootstrap(ctx, store, target.Ref, dep, target.Assignment, target.Bootstrap); err != nil {
			t.Fatal(err)
		}
		init, err := LoadV1Alpha2ApplicationInit(ctx, store, target.Ref)
		if err != nil {
			t.Fatal(err)
		}
		ev := mustMarshal(object{"Anchor": hex.EncodeToString(result.AnchorHash[:]), "Application": object{"tip": 1}})
		if _, _, err = CommitV1Alpha2ApplicationInit(ctx, store, init, target.Assignment, ev); err != nil {
			t.Fatal(err)
		}
		record := recovery.NewMembershipRecord(path.Base(result.TargetPrefix), beforeAckMembers(target.Bootstrap), string(p.Storage.ObjStoreDurability))
		if err = bucket.Upload(ctx, path.Join(result.TargetPrefix, "voters", "membership.json"), bytes.NewReader(mustMarshal(record))); err != nil {
			t.Fatal(err)
		}
		reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := stageGuardHandoff(ctx, k, reserved, target.Ref, history); err != nil {
			t.Fatal(err)
		}
		handoff := live[pins+"/"+guardHandoffName(target.Ref)]
		metadata := asObject(handoff["metadata"])
		metadata["deletionTimestamp"] = "2026-01-01T00:00:00Z"
		if err := stageGuardHandoff(ctx, k, reserved, target.Ref, history); err == nil {
			t.Fatal("accepted terminating guard handoff")
		}
		delete(metadata, "deletionTimestamp")
		data := asObject(handoff["data"])
		payload := data["handoff"]
		data["handoff"] = "{}"
		if err := stageGuardHandoff(ctx, k, reserved, target.Ref, history); err == nil {
			t.Fatal("accepted conflicting guard handoff")
		}
		data["handoff"] = payload
		if err := stageGuardHandoff(ctx, k, reserved, target.Ref, history); err != nil {
			t.Fatal("retry after lost response", err)
		}
		if _, err := loadGuardHandoff(ctx, k, svc, ref, target.Ref); err == nil {
			t.Fatal("staged handoff counted as completed cutover")
		}
		applyGuardCutover(svc, reserved, target.Ref, result, history)
		saved, err := loadGuardHandoff(ctx, k, svc, ref, target.Ref)
		if err != nil {
			t.Fatal(err)
		}
		savedHistory, err := guardHistory(saved.status)
		if err != nil || !reflect.DeepEqual(history, savedHistory) ||
			guardCutoverDigest(svc, saved, target.Ref.UID, result.OperationID, hex.EncodeToString(result.AnchorHash[:]), savedHistory) != ann[guardCutover] {
			t.Fatalf("handoff failed to preserve full lineage and reservation: %v", err)
		}
		if ann[guardArmed] != nil || ann[guardSuspect] != nil {
			t.Fatal("stale incident")
		}
		cutover := ann[guardCutover]
		delete(ann, guardCutover)
		if _, err = selectedGuardSuccessor(ctx, k, target.Ref, p); err == nil || !strings.Contains(err.Error(), guardAdoptCutover) {
			t.Fatalf("selector alone admitted or missing adopt hint: %v", err)
		}
		ann[guardAdoptCutover] = "wrong-uid"
		if _, err = selectedGuardSuccessor(ctx, k, target.Ref, p); err == nil {
			t.Fatal("mismatched adopt-cutover-uid admitted")
		}
		delete(ann, guardAdoptCutover)
		ann[guardCutover] = cutover
		transition := asObject(nested(live[base+"/"+ref.Name], "status", "authority", "transition"))
		transition["changedAfterVerification"] = true
		if _, err = selectedGuardSuccessor(ctx, k, target.Ref, p); err == nil {
			t.Fatal("changed predecessor transition admitted")
		}
		delete(transition, "changedAfterVerification")
		if i == 1 {
			// Lose the predecessor after the selector CAS but before the
			// successor has recorded its history. Only the handoff remains.
			delete(live, base+"/"+ref.Name)
			if _, err := LoadV1Alpha2Admission(ctx, store, ref); !apiNotFound(err) {
				t.Fatalf("expected predecessor 404, got %v", err)
			}
		}
		if i == 2 {
			// Exercise verified cutover adoption when an external controller
			// already switched the Service selector without recovery-cutover.
			delete(ann, guardCutover)
			ann[guardAdoptCutover] = target.Ref.UID
		}
		s, err := selectedGuardSuccessor(ctx, k, target.Ref, p)
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			svcURL := "/api/v1/namespaces/ns/services/" + p.Service
			svc = live[svcURL]
			liveAnn := asObject(nested(svc, "metadata", "annotations"))
			if liveAnn[guardCutover] != cutover || liveAnn[guardAdoptCutover] != nil {
				t.Fatalf("verified adoption did not persist cutover or clear adopt annotation: %+v", liveAnn)
			}
			ann = liveAnn
		}
		history, err = guardHistory(s)
		if err != nil || len(history) != i || history[i-1].SourceUID != ref.UID || history[i-1].OperationID != result.OperationID {
			t.Fatal("invalid history", history, err)
		}
		delete(ann, guardSource)
		if active, err := GuardServiceRecoveryActive(ctx, k, ref, p.Service); err != nil || !active {
			t.Fatal("old source may scale", err)
		}
		if active, err := GuardServiceRecoveryActive(ctx, k, target.Ref, p.Service); err != nil || active {
			t.Fatal("selected successor frozen", err)
		}
		again, err := selectedGuardSuccessor(ctx, k, target.Ref, p)
		if err != nil || again.ResourceVersion() != s.ResourceVersion() {
			t.Fatal("replayed cutover", err)
		}
		reloaded, err := guardHistory(again)
		if err != nil || !reflect.DeepEqual(reloaded, history) {
			t.Fatalf("history changed on reload: %v, %v", reloaded, err)
		}
		cm := live[pins+"/"+guardPinName(target.Ref)]
		cm["immutable"] = false
		if _, err = selectedGuardSuccessor(ctx, k, target.Ref, p); err == nil {
			t.Fatal("mutable pin accepted")
		}
		cm["immutable"] = true
		asObject(live[base+"/"+target.Ref.Name]["spec"])["replicas"] = 4
		if _, err = selectedGuardSuccessor(ctx, k, target.Ref, p); err != nil {
			t.Fatal("pending scale blocked successor", err)
		}
		ref, prefix = target.Ref, result.TargetPrefix
	}
	times := history.completions()
	if !reflect.DeepEqual(times, []time.Time{history[0].CompletedAt, history[1].CompletedAt}) {
		t.Fatal("lost completions")
	}
}

func TestGuardHistoryPolicy(t *testing.T) {
	now := time.Now().UTC()
	s := V1Alpha2StatusSnapshot{ref: V1Alpha2ClusterRef{Name: guardTargetPrefix + "last", UID: fmt.Sprint(guardHistoryLimit)}, object: map[string]json.RawMessage{"status": mustMarshal(object{})}}
	if _, err := guardHistory(s); err == nil {
		t.Fatal("missing history treated as genesis")
	}
	var h guardLineage
	for i := range guardHistoryLimit {
		h = append(h, guardCompletion{SourceUID: fmt.Sprint(i), TargetUID: fmt.Sprint(i + 1), OperationID: fmt.Sprintf("op-%d", i), Anchor: hashJSON(i), CompletedAt: now.Add(-time.Hour)})
	}
	s.object["status"] = mustMarshal(object{"recoveryHistory": h})
	history, err := guardHistory(s)
	if err != nil {
		t.Fatal(err)
	}
	p := testGuardProfile().Policy
	p.MaxRecoveriesPerDay = guardHistoryLimit + 1
	obs := AutoObservation{Known: true, StoreAvailable: true, Durability: "before-ack", Voters: 3}
	since := now.Add(-time.Minute)
	if decision, _ := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, history.completions()); decision != AutoBlocked {
		t.Fatal("bounded history bypassed daily limit")
	}
	p.MaxRecoveriesPerDay = 0
	if decision, _ := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, history.completions()); decision != AutoRecover {
		t.Fatal("unlimited policy blocked by history limit")
	}
	p.MaxRecoveriesPerDay = guardHistoryLimit + 1
	history[0].CompletedAt = now.Add(-time.Second)
	if decision, _ := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, history[:1].completions()); decision != AutoBlocked {
		t.Fatal("cooldown bypassed")
	}
	h[2].SourceUID = "wrong"
	s.object["status"] = mustMarshal(object{"recoveryHistory": h})
	if _, err := guardHistory(s); err == nil {
		t.Fatal("broken chain admitted")
	}
}

func TestGuardCompletionOmitsLegacyManual(t *testing.T) {
	c := guardCompletion{
		SourceUID:   "src",
		TargetUID:   "dst",
		OperationID: "op-1",
		Anchor:      hashJSON("anchor"),
		CompletedAt: time.Now().UTC(),
	}
	var m map[string]any
	if err := json.Unmarshal(mustMarshal(c), &m); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"sourceUID", "targetUID", "operationID", "anchor", "completedAt"} {
		if _, ok := m[key]; !ok {
			t.Fatalf("guardCompletion JSON missing required key %q: %v", key, m)
		}
	}
	if _, ok := m["manual"]; ok {
		t.Fatalf("guardCompletion JSON unexpectedly includes legacy manual field: %v", m)
	}
}

func TestGuardHistoryPlannedBlueGreenDoesNotConsumeRecoveryQuota(t *testing.T) {
	now := time.Now().UTC()
	h := guardLineage{
		{SourceUID: "gen-0", TargetUID: "gen-1", OperationID: "op-bg-1", Anchor: hashJSON("bg-1"), CompletedAt: now.Add(-10 * time.Minute), Planned: true},
	}
	s := V1Alpha2StatusSnapshot{
		ref:    V1Alpha2ClusterRef{Name: guardTargetPrefix + "bg", UID: "gen-1"},
		object: map[string]json.RawMessage{"status": mustMarshal(object{"recoveryHistory": h})},
	}
	history, err := guardHistory(s)
	if err != nil {
		t.Fatalf("guardHistory rejected planned blue-green entry: %v", err)
	}
	if got := history.completions(); len(got) != 0 {
		t.Fatalf("planned blue-green entry consumed recovery quota: completions=%v", got)
	}
	p := testGuardProfile().Policy
	p.MaxRecoveriesPerDay = 1
	p.CooldownSeconds = 3600
	obs := AutoObservation{Known: true, StoreAvailable: true, Durability: "before-ack", Voters: 3}
	since := now.Add(-time.Minute)
	if decision, reason := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, history.completions()); decision != AutoRecover {
		t.Fatalf("planned blue-green blocked DR recovery: decision=%v reason=%s", decision, reason)
	}

	// Codex P2: when a full 64-entry lineage has recent recoveries and a planned
	// rollout trims the oldest entry, completions() must conservatively preserve
	// the 24h quota so maxRecoveriesPerDay=64 cannot be bypassed.
	full := make(guardLineage, 0, guardHistoryLimit)
	for i := range guardHistoryLimit - 1 {
		full = append(full, guardCompletion{
			SourceUID:   fmt.Sprintf("u-%d", i),
			TargetUID:   fmt.Sprintf("u-%d", i+1),
			OperationID: fmt.Sprintf("op-%d", i),
			Anchor:      hashJSON(i),
			CompletedAt: now.Add(-time.Hour),
		})
	}
	full = append(full, guardCompletion{
		SourceUID:   fmt.Sprintf("u-%d", guardHistoryLimit-1),
		TargetUID:   fmt.Sprintf("u-%d", guardHistoryLimit),
		OperationID: "op-bg-trim",
		Anchor:      hashJSON("bg-trim"),
		CompletedAt: now.Add(-5 * time.Minute),
		Planned:     true,
	})
	p.MaxRecoveriesPerDay = guardHistoryLimit
	p.CooldownSeconds = 60
	if decision, reason := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, full.completions()); decision != AutoBlocked {
		t.Fatalf("full 64-entry history bypassed daily limit after planned trim: decision=%v reason=%s", decision, reason)
	}
	// When the oldest entry is outside the 24h window, a displaced entry is also
	// older than 24h and must not block recovery.
	full[0].CompletedAt = now.Add(-25 * time.Hour)
	for i := 1; i < guardHistoryLimit-1; i++ {
		full[i].CompletedAt = now.Add(-25 * time.Hour)
	}
	if decision, reason := DecideAutoRecovery(guardHistoryPolicy(p), obs, now, since, full.completions()); decision != AutoRecover {
		t.Fatalf("expired full history with recent planned rollout blocked recovery: decision=%v reason=%s", decision, reason)
	}
}

type guardRoundTripFunc func(*http.Request) (*http.Response, error)

func (f guardRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGuardServiceSelectionDistinguishesCutover(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-a"}
	p := testGuardProfile()
	cases := []struct {
		name           string
		selector       object
		wantSelected   bool
		wantCutoverOut bool
	}{
		{
			name:         "matches current generation",
			selector:     object{guardClusterLabel: "uid-a", guardGenerationLabel: "0"},
			wantSelected: true,
		},
		{
			name:           "cut over to another cluster uid",
			selector:       object{guardClusterLabel: "uid-b", guardGenerationLabel: "0"},
			wantCutoverOut: true,
		},
		{
			name:     "ordinary app label selector",
			selector: object{"app.kubernetes.io/name": "operable-api-native"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := object{
				"apiVersion": "v1",
				"kind":       "Service",
				"metadata":   object{"name": p.Service, "namespace": ref.Namespace, "uid": "svc-uid", "resourceVersion": "1"},
				"spec":       object{"type": "ClusterIP", "selector": tc.selector, "ports": []any{object{"port": float64(8080)}}},
			}
			body := mustMarshal(svc)
			tokenPath := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenPath, []byte("test-token"), 0o600); err != nil {
				t.Fatal(err)
			}
			k := &Kubernetes{
				BaseURL:   "https://kube.test",
				Namespace: ref.Namespace,
				TokenFile: tokenPath,
				Client: &http.Client{Transport: guardRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       bytesReadCloser{bytes.NewReader(body)},
						Request:    r,
					}, nil
				})},
			}
			gotSelected, gotCutover, err := guardServiceSelection(context.Background(), k, ref, p)
			if err != nil {
				t.Fatalf("guardServiceSelection error: %v", err)
			}
			if gotSelected != tc.wantSelected || gotCutover != tc.wantCutoverOut {
				t.Fatalf("got (selected=%v, cutover=%v), want (%v, %v)", gotSelected, gotCutover, tc.wantSelected, tc.wantCutoverOut)
			}
		})
	}
}

type bytesReadCloser struct{ *bytes.Reader }

func (bytesReadCloser) Close() error { return nil }

func TestManagedTmpSizeLimitConfig(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-tmp"}
	for _, tc := range []struct {
		miB     int
		want    string
		wantErr bool
	}{
		{0, "256Mi", false},
		{128, "128Mi", false},
		{512, "512Mi", false},
		{V1Alpha2ManagedTmpSizeLimitMaxMiB, "8192Mi", false},
		{-1, "", true},
		{V1Alpha2ManagedTmpSizeLimitMaxMiB + 1, "", true},
	} {
		p := testGuardProfile()
		p.TmpSizeLimitMiB = tc.miB
		pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "app", Image: p.WriterImage}})
		if tc.wantErr {
			if err == nil {
				t.Fatalf("miB=%d: expected error, got nil", tc.miB)
			}
			if _, _, planErr := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil); planErr == nil {
				t.Fatalf("miB=%d: BuildV1Alpha2RuntimePlan should reject invalid TmpSizeLimitMiB", tc.miB)
			}
			continue
		}
		if err != nil {
			t.Fatalf("miB=%d: unexpected error: %v", tc.miB, err)
		}
		if _, _, planErr := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil); planErr != nil {
			t.Fatalf("miB=%d: BuildV1Alpha2RuntimePlan unexpected error: %v", tc.miB, planErr)
		}
		var got string
		for _, rawVol := range pod["volumes"].([]any) {
			vol := rawVol.(map[string]any)
			if vol["name"] == "tmp" {
				got = vol["emptyDir"].(map[string]any)["sizeLimit"].(string)
			}
		}
		if got != tc.want {
			t.Fatalf("miB=%d: got tmp sizeLimit %q, want %q", tc.miB, got, tc.want)
		}
	}
	raw := testGuardProfile()
	raw.TmpSizeLimitMiB = 512
	decoded, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(raw)))
	if err != nil || decoded.TmpSizeLimitMiB != 512 {
		t.Fatalf("DecodeV1Alpha2RuntimeProfile(512): got=%d err=%v", decoded.TmpSizeLimitMiB, err)
	}
	raw.TmpSizeLimitMiB = -10
	if _, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(raw))); err == nil {
		t.Fatal("DecodeV1Alpha2RuntimeProfile(-10): expected error")
	}
	raw.TmpSizeLimitMiB = V1Alpha2ManagedTmpSizeLimitMaxMiB + 1
	if _, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(raw))); err == nil {
		t.Fatal("DecodeV1Alpha2RuntimeProfile(max+1): expected error")
	}
}

func TestManagedCandidateSpecAcceptsLegacyTmpLimit(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-legacy-tmp"}
	p := testGuardProfile()
	expectedPod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "app", Image: p.WriterImage}})
	if err != nil {
		t.Fatal(err)
	}
	wrap := func(pod map[string]any) json.RawMessage {
		return mustMarshal(object{"template": object{"metadata": object{}, "spec": pod}})
	}
	setTmpEmptyDir := func(pod map[string]any, val map[string]any) {
		for _, rawVol := range pod["volumes"].([]any) {
			vol := rawVol.(map[string]any)
			if vol["name"] == "tmp" {
				vol["emptyDir"] = val
			}
		}
	}
	expected := wrap(expectedPod)
	var actualPod map[string]any
	if err := json.Unmarshal(mustMarshal(expectedPod), &actualPod); err != nil {
		t.Fatal(err)
	}
	setTmpEmptyDir(actualPod, map[string]any{"sizeLimit": "64Mi"})
	if !managedCandidateSpecMatches(wrap(actualPod), expected) {
		t.Fatal("legacy 64Mi tmp volume should match expected 256Mi candidate template during upgrade")
	}
	setTmpEmptyDir(actualPod, map[string]any{"sizeLimit": "128Mi"})
	if managedCandidateSpecMatches(wrap(actualPod), expected) {
		t.Fatal("non-legacy 128Mi tmp volume must not match expected 256Mi candidate template")
	}
	setTmpEmptyDir(actualPod, map[string]any{"sizeLimit": "256Mi", "medium": "Memory"})
	if managedCandidateSpecMatches(wrap(actualPod), expected) {
		t.Fatal("tmp volume with unexpected medium field must not match candidate template")
	}
	// Kubernetes canonicalizes 1024Mi to 1Gi on readback.
	p1024 := testGuardProfile()
	p1024.TmpSizeLimitMiB = 1024
	expected1024Pod, err := V1Alpha2ManagedSQLPodSpec(ref, p1024, []V1Alpha2Container{{Name: "app", Image: p1024.WriterImage}})
	if err != nil {
		t.Fatal(err)
	}
	var canonicalPod map[string]any
	if err := json.Unmarshal(mustMarshal(expected1024Pod), &canonicalPod); err != nil {
		t.Fatal(err)
	}
	setTmpEmptyDir(canonicalPod, map[string]any{"sizeLimit": "1Gi"})
	if !managedCandidateSpecMatches(wrap(canonicalPod), wrap(expected1024Pod)) {
		t.Fatal("canonicalized 1Gi tmp volume should match 1024Mi candidate template")
	}
	if !tmpEmptyDirSizeMatches(json.RawMessage(`{"sizeLimit":"1Gi"}`), "1024Mi") {
		t.Fatal("tmpEmptyDirSizeMatches should treat 1Gi == 1024Mi")
	}
	if tmpEmptyDirSizeMatches(json.RawMessage(`{"sizeLimit":"1Gi","medium":"Memory"}`), "1024Mi") {
		t.Fatal("tmpEmptyDirSizeMatches must reject unknown emptyDir fields")
	}
}

func TestGuardUnselectedLoggedNamespacePruning(t *testing.T) {
	t.Cleanup(func() {
		guardUnselectedLogged.Delete("uid-a1")
		guardUnselectedLogged.Delete("uid-a2")
		guardUnselectedLogged.Delete("uid-b1")
	})
	guardUnselectedLogged.Store("uid-a1", "ns-a")
	guardUnselectedLogged.Store("uid-a2", "ns-a")
	guardUnselectedLogged.Store("uid-b1", "ns-b")

	// Pruning ns-a with only uid-a1 seen must delete uid-a2 while preserving ns-b's uid-b1.
	pruneGuardUnselectedLogged("ns-a", map[string]bool{"uid-a1": true})
	if _, ok := guardUnselectedLogged.Load("uid-a1"); !ok {
		t.Fatal("seen uid-a1 unexpectedly pruned")
	}
	if _, ok := guardUnselectedLogged.Load("uid-a2"); ok {
		t.Fatal("deleted uid-a2 in ns-a was not pruned")
	}
	if _, ok := guardUnselectedLogged.Load("uid-b1"); !ok {
		t.Fatal("uid-b1 in another namespace ns-b was unexpectedly pruned")
	}

	// Cluster-wide scan (empty scopeNamespace) prunes unseen UIDs across all namespaces.
	pruneGuardUnselectedLogged("", map[string]bool{"uid-a1": true})
	if _, ok := guardUnselectedLogged.Load("uid-b1"); ok {
		t.Fatal("unseen uid-b1 was not pruned on cluster-wide scan")
	}
}

func TestRecordGuardCutoverAcceptsLiveBlueGreenRequestID(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ctx := t.Context()
	p := testGuardProfile()
	parentRef := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-blue"}
	targetTpl := V1Alpha2PodTemplate{
		Spec: V1Alpha2PodSpec{
			Containers: []V1Alpha2Container{{Name: "app", Image: "example/app@sha256:" + strings.Repeat("2", 64)}},
		},
	}
	upgradeDigest := noPVCBlueGreenDigest(targetTpl)
	liveIntent := guardIntent{
		version:       p.GuardVersion(),
		originalUID:   "svc-uid",
		upgradeDigest: upgradeDigest,
		liveUpgrade:   true,
	}
	reqID := liveIntent.requestID(parentRef)
	childRef := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + reqID[:40], UID: "uid-green"}
	targetProfile := p
	targetProfile.ProfileSecretName = noPVCTargetSecretName(reqID)
	targetProfile.CommittedPodTemplate = &targetTpl

	plan := V1Alpha2ApplicationInitPlan{
		AssignmentID: "guard-v1-" + strings.Repeat("a", 64),
		ClusterUID:   childRef.UID,
	}
	anchor := strings.Repeat("d", 64)
	opID := strings.Repeat("e", 64)

	sourceObj := makeRetiredTestCluster("ns", parentRef.Name, parentRef.UID, 0, map[string]any{
		"OperationID":      opID,
		"TargetAssignment": plan.AssignmentID,
		"TargetClusterUID": childRef.UID,
		"ServiceUID":       "svc-uid",
	}, nil, nil)
	targetObj := makeRetiredTestCluster("ns", childRef.Name, childRef.UID, 0, nil, nil, nil)
	var targetSpec map[string]any
	_ = json.Unmarshal(targetObj["spec"], &targetSpec)
	targetSpec["workload"] = map[string]any{"podTemplate": targetTpl}
	targetSpec["runtimeProfileRef"] = map[string]any{"name": targetProfile.ProfileSecretName}
	targetObj["spec"] = mustMarshal(targetSpec)

	depName, err := V1Alpha2GenesisDeploymentName(parentRef.UID)
	if err != nil {
		t.Fatal(err)
	}
	const base = "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters"
	const depBase = "/apis/apps/v1/namespaces/ns/deployments/"
	const pdbBase = "/apis/policy/v1/namespaces/ns/poddisruptionbudgets/"
	const svcPath = "/api/v1/namespaces/ns/services/"
	live := map[string]map[string]json.RawMessage{
		base + "/" + parentRef.Name: sourceObj,
		base + "/" + childRef.Name:  targetObj,
	}
	depDeleted := false
	pdbDeleted := false
	pdbName := depName + "-pdb"
	depObj := object{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": object{
			"name":      depName,
			"namespace": "ns",
			"uid":       "dep-uid-blue",
			"ownerReferences": []object{{
				"apiVersion": V1Alpha2APIVersion,
				"kind":       "RhizaCluster",
				"name":       parentRef.Name,
				"uid":        parentRef.UID,
				"controller": true,
			}},
		},
	}
	pdbObj := object{
		"apiVersion": "policy/v1",
		"kind":       "PodDisruptionBudget",
		"metadata": object{
			"name":      pdbName,
			"namespace": "ns",
			"uid":       "pdb-uid-blue",
			"labels": object{
				guardClusterLabel:    parentRef.UID,
				guardGenerationLabel: "0",
			},
		},
		"spec": object{
			"maxUnavailable": 1,
			"selector": object{
				"matchLabels": object{
					guardClusterLabel:    parentRef.UID,
					guardGenerationLabel: "0",
				},
			},
		},
	}
	var svc object
	rv := 10
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case r.Method == http.MethodGet && path == svcPath+p.Service:
			_ = json.NewEncoder(w).Encode(svc)
		case r.Method == http.MethodGet && path == base:
			items := make([]json.RawMessage, 0, len(live))
			for _, obj := range live {
				items = append(items, mustMarshal(obj))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case r.Method == http.MethodGet && strings.HasPrefix(path, base+"/"):
			obj := live[path]
			if obj == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(obj)
		case r.Method == http.MethodPut && strings.HasSuffix(path, "/status"):
			key := strings.TrimSuffix(path, "/status")
			var body map[string]json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var meta map[string]any
			_ = json.Unmarshal(body["metadata"], &meta)
			rv++
			meta["resourceVersion"] = fmt.Sprint(rv)
			body["metadata"] = mustMarshal(meta)
			live[key] = body
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodGet && path == depBase+depName:
			if depDeleted {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(depObj)
		case r.Method == http.MethodDelete && path == depBase+depName:
			depDeleted = true
			_ = json.NewEncoder(w).Encode(object{"status": "Success"})
		case r.Method == http.MethodGet && path == pdbBase+pdbName:
			if pdbDeleted {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(pdbObj)
		case r.Method == http.MethodDelete && path == pdbBase+pdbName:
			pdbDeleted = true
			_ = json.NewEncoder(w).Encode(object{"status": "Success"})
		default:
			http.NotFound(w, r)
		}
	})
	if err := k.ConfigureDeletion("ns", "ns"); err != nil {
		t.Fatal(err)
	}
	store := &V1Alpha2StatusStore{Kube: k}
	sourceAdm, err := LoadV1Alpha2Admission(ctx, store, parentRef)
	if err != nil {
		t.Fatal(err)
	}
	targetAdm, err := LoadV1Alpha2Admission(ctx, store, childRef)
	if err != nil {
		t.Fatal(err)
	}
	svc = incidentService(childRef.UID, object{})
	asObject(svc["metadata"])["uid"] = "svc-uid"
	asObject(svc["metadata"])["name"] = p.Service
	digest := guardCutoverDigest(svc, sourceAdm, childRef.UID, opID, anchor, nil)
	asObject(asObject(svc["metadata"])["annotations"])[guardCutover] = digest
	asObject(asObject(svc["metadata"])["annotations"])[guardSource] = parentRef.UID

	// Before recordGuardCutover writes Green's recoveryHistory, retired GC must
	// refuse to delete Blue's Deployment even past the retention window.
	retention := int64(10)
	t0 := time.Now().UTC()
	retiredClock = func() time.Time { return t0 }
	if err := reconcileRetiredGuardCluster(ctx, k, parentRef, p, sourceAdm.status, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &retention}); err != nil {
		t.Fatalf("pre-history reconcileRetiredGuardCluster failed: %v", err)
	}
	retiredClock = func() time.Time { return t0.Add(time.Minute) }
	sourceBefore, err := store.Load(ctx, parentRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconcileRetiredGuardCluster(ctx, k, parentRef, p, sourceBefore, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &retention}); err != nil {
		t.Fatalf("pre-history past-retention reconcileRetiredGuardCluster failed: %v", err)
	}
	if depDeleted {
		t.Fatal("retired Blue Deployment was deleted before Green recorded recoveryHistory")
	}

	// Now recordGuardCutover verifies the LiveBlueGreen requestID and writes
	// Green's recoveryHistory (Planned=true).
	updated, err := recordGuardCutover(ctx, store, targetAdm, svc, parentRef, reqID, anchor, plan, targetProfile)
	if err != nil {
		t.Fatalf("recordGuardCutover failed for LiveBlueGreen requestID: %v", err)
	}
	hist, err := guardHistory(updated)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 1 || hist[0].SourceUID != parentRef.UID || hist[0].TargetUID != childRef.UID || hist[0].OperationID != opID || !hist[0].Planned {
		t.Fatalf("unexpected recoveryHistory after LiveBlueGreen cutover: %+v", hist)
	}

	// Once Green's recoveryHistory is present, retired GC automatically cleans
	// up Blue's Deployment and marks status.retired.deploymentCleaned=true.
	sourceAfter, err := store.Load(ctx, parentRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconcileRetiredGuardCluster(ctx, k, parentRef, p, sourceAfter, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &retention}); err != nil {
		t.Fatalf("post-history reconcileRetiredGuardCluster failed: %v", err)
	}
	if !depDeleted {
		t.Fatal("retired Blue Deployment was not cleaned up after Green recorded LiveBlueGreen recoveryHistory")
	}
	if !pdbDeleted {
		t.Fatal("retired Blue PodDisruptionBudget was not cleaned up alongside retired Deployment")
	}
	sourceFinal, err := store.Load(ctx, parentRef)
	if err != nil {
		t.Fatal(err)
	}
	retired, ok := parseV1Alpha2RetiredStatus(sourceFinal)
	if !ok || retired.SuccessorUID != childRef.UID || !retired.DeploymentCleaned || retired.CleanedAt == nil {
		t.Fatalf("unexpected retired status after cleanup: ok=%v status=%+v", ok, retired)
	}
}

func TestSameGuardTargetSpecIgnoresPodDisruptionBudget(t *testing.T) {
	f, tr := false, true
	replicas := int32(3)
	base := V1Alpha2ClusterSpec{
		LogicalID: "app",
		Replicas:  &replicas,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{Containers: []V1Alpha2Container{{Name: "app", Image: "example/app@sha256:" + strings.Repeat("1", 64)}}},
			},
		},
	}
	withFalse := base
	withFalse.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &f}
	withTrue := base
	withTrue.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &tr}

	if !sameGuardTargetSpec(base, mustMarshal(withFalse)) || !sameGuardTargetSpec(withFalse, mustMarshal(withTrue)) {
		t.Fatal("sameGuardTargetSpec must ignore podDisruptionBudget toggles")
	}
	four := int32(4)
	diffReplicas := base
	diffReplicas.Replicas = &four
	if sameGuardTargetSpec(base, mustMarshal(diffReplicas)) {
		t.Fatal("sameGuardTargetSpec must reject replica mismatch")
	}
}
