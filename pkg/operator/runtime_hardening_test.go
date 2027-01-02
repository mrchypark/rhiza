package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGuardWritersSourceAllowsUnenrolledUpscalePod(t *testing.T) {
	p := testGuardProfile()
	p.Storage.AdminToken = "admin-token-0123456789"
	replicas := int32(4)
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "sql", UID: "c1"}
	spec := V1Alpha2ClusterSpec{
		LogicalID:           "logical",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Replicas:            &replicas,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Containers: []V1Alpha2Container{{
						Name:           "app",
						Image:          p.WriterImage,
						Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
						ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080, Path: "/readyz"}},
					}},
				},
			},
		},
	}
	members := make([]V1Alpha2BootstrapMember, 0, 3)
	for i := 1; i <= 3; i++ {
		pod := fmt.Sprintf("pod-%d", i)
		var key quepaxa.PublicKey
		key[0] = byte(i)
		members = append(members, V1Alpha2BootstrapMember{
			PodUID: pod,
			Member: quepaxa.Member{
				ID:        mustManagedNodeID(t, pod),
				PeerURL:   fmt.Sprintf("quic://127.0.0.%d:1234", i),
				PublicKey: key,
			},
		})
	}
	slices.SortFunc(members, func(a, b V1Alpha2BootstrapMember) int {
		return strings.Compare(string(a.Member.ID), string(b.Member.ID))
	})
	plan, boot, err := BuildV1Alpha2RuntimePlan(ref, spec.LogicalID, "dep-uid", p, members)
	if err != nil {
		t.Fatal(err)
	}
	podSpec, err := V1Alpha2ManagedSQLPodSpec(ref, p, spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(spec.RuntimeProfileRef))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, spec.Workload.PodTemplate); err != nil {
		t.Fatal(err)
	}
	var tplSpec object
	if err := decodeV1Alpha2(mustMarshal(podSpec), &tplSpec); err != nil {
		t.Fatal(err)
	}
	rawProfile, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	// Active upscale step 3->4 before BeginV1Alpha2Repair (scale.next == nil).
	stage := guardStage{
		Spec:       spec,
		Deployment: "dep",
		scale:      &guardScale{step: V1Alpha2ReplicaStep{ConfigID: 1, From: 3, To: 4}},
		Target: V1Alpha2BeforeAckTarget{
			Ref:        ref,
			Assignment: plan,
			Bootstrap:  boot,
		},
	}

	makePod := func(uid, ip string, started bool) object {
		phase := "Pending"
		status := object{"phase": phase, "podIP": ip}
		if started {
			status["phase"] = "Running"
			status["containerStatuses"] = []any{object{"name": "app", "started": true, "ready": true}}
		} else {
			status["containerStatuses"] = []any{object{"name": "app", "started": false, "ready": false}}
		}
		return object{
			"metadata": object{
				"name":            uid,
				"uid":             uid,
				"labels":          object{guardGenerationLabel: "0", guardClusterLabel: ref.UID},
				"ownerReferences": []any{object{"kind": "ReplicaSet", "uid": "rs-1", "controller": true}},
			},
			"spec":   tplSpec,
			"status": status,
		}
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	runWithPods := func(pods []object) ([]object, error) {
		mux := http.NewServeMux()
		mux.HandleFunc("/api/v1/namespaces/ns/secrets/"+p.ProfileSecretName, func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"immutable": true,
				"metadata":  map[string]any{"name": p.ProfileSecretName, "namespace": "ns", "uid": "sec-uid"},
				"data":      map[string]any{runtimeProfileKey(spec.RuntimeProfileRef): rawProfile},
			})
		})
		mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(object{
				"metadata": object{
					"uid":             "dep-uid",
					"generation":      2,
					"annotations":     object{"deployment.kubernetes.io/revision": "1"},
					"ownerReferences": []any{object{"kind": "RhizaCluster", "uid": ref.UID, "controller": true}},
				},
				"spec": object{"replicas": 4, "template": object{"spec": tplSpec}},
			})
		})
		mux.HandleFunc("/apis/apps/v1/namespaces/ns/replicasets", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(object{
				"items": []any{object{
					"metadata": object{
						"uid":             "rs-1",
						"annotations":     object{"deployment.kubernetes.io/revision": "1"},
						"ownerReferences": []any{object{"kind": "Deployment", "uid": "dep-uid", "controller": true}},
					},
					"spec": object{"replicas": 4, "template": object{"spec": tplSpec}},
				}},
			})
		})
		mux.HandleFunc("/api/v1/namespaces/ns/pods", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(object{"items": pods})
		})
		srv := httptest.NewTLSServer(mux)
		defer srv.Close()
		kube := &Kubernetes{BaseURL: srv.URL, Client: srv.Client(), Namespace: "ns", TokenFile: tokenFile}
		writers := &guardWriters{kube: kube, profile: p, source: stage}
		return writers.verifySourceWriters(t.Context(), stage)
	}

	threeVoters := []object{
		makePod("pod-1", "10.0.0.1", true),
		makePod("pod-2", "10.0.0.2", true),
		makePod("pod-3", "10.0.0.3", true),
	}
	// 4th unstarted pod waiting on await-bootstrap-plan before BeginV1Alpha2Repair must be accepted.
	got, err := runWithPods(append(slices.Clone(threeVoters), makePod("pod-4", "10.0.0.4", false)))
	if err != nil {
		t.Fatalf("expected 4th unstarted upscale pod to be allowed, got: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 voter pods returned, got %d", len(got))
	}
	// A 5th live pod must still be rejected.
	_, err = runWithPods(append(slices.Clone(threeVoters), makePod("pod-4", "10.0.0.4", false), makePod("pod-5", "10.0.0.5", false)))
	if err == nil || !strings.Contains(err.Error(), "writer inventory incomplete") {
		t.Fatalf("expected 5th live pod to fail writer inventory check, got: %v", err)
	}
}

func TestReconcileGuardSourceDeploymentReplicasDoesNotBypassScaleGates(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "sql", UID: "c1"}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	voters5 := []opcontract.NodeID{"n1", "n2", "n3", "n4", "n5"}
	voters3 := []opcontract.NodeID{"n1", "n2", "n3"}

	cases := []struct {
		name      string
		voters    []opcontract.NodeID
		scale     *guardScale
		live      int64
		wantCall  bool
		wantCount int64
	}{
		{
			name:      "downscale drift 6 restores to certified From=5 not To=4",
			voters:    voters5,
			scale:     &guardScale{step: V1Alpha2ReplicaStep{ConfigID: 1, From: 5, To: 4}},
			live:      6,
			wantCall:  true,
			wantCount: 5,
		},
		{
			name:      "upscale pre-enroll drift 6 restores to certified From=3 not To=4",
			voters:    voters3,
			scale:     &guardScale{step: V1Alpha2ReplicaStep{ConfigID: 1, From: 3, To: 4}},
			live:      6,
			wantCall:  true,
			wantCount: 3,
		},
		{
			name:     "upscale with enrolled learner skips drift overwrite",
			voters:   voters3,
			scale:    &guardScale{step: V1Alpha2ReplicaStep{ConfigID: 1, From: 3, To: 4}, next: []opcontract.NodeID{"n1", "n2", "n3", "n4"}},
			live:     6,
			wantCall: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			replicas := int32(tc.scale.step.To)
			stage := guardStage{
				Deployment: "dep",
				Spec:       V1Alpha2ClusterSpec{Replicas: &replicas},
				scale:      tc.scale,
				Target: V1Alpha2BeforeAckTarget{
					Ref:        ref,
					Assignment: V1Alpha2ApplicationInitPlan{DeploymentUID: "dep-uid"},
					VoterIDs:   tc.voters,
				},
			}
			var gotPut bool
			var gotReplicas int64
			mux := http.NewServeMux()
			mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(object{
					"metadata": object{
						"uid":             "dep-uid",
						"resourceVersion": "77",
						"generation":      2,
						"annotations":     object{"deployment.kubernetes.io/revision": "1"},
						"ownerReferences": []any{object{"kind": "RhizaCluster", "uid": ref.UID, "controller": true}},
					},
					"spec": object{"replicas": tc.live},
				})
			})
			mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep/scale", func(w http.ResponseWriter, r *http.Request) {
				var body object
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				gotPut = true
				gotReplicas = number(nested(body, "spec", "replicas"))
				_ = json.NewEncoder(w).Encode(body)
			})
			srv := httptest.NewTLSServer(mux)
			defer srv.Close()
			kube := &Kubernetes{BaseURL: srv.URL, Client: srv.Client(), Namespace: "ns", TokenFile: tokenFile}
			corrected, err := reconcileGuardSourceDeploymentReplicas(t.Context(), kube, ref, stage)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if corrected != tc.wantCall || gotPut != tc.wantCall {
				t.Fatalf("corrected=%v gotPut=%v want=%v", corrected, gotPut, tc.wantCall)
			}
			if tc.wantCall && gotReplicas != tc.wantCount {
				t.Fatalf("got replicas=%d, want %d", gotReplicas, tc.wantCount)
			}
		})
	}
}

func TestRunLeaderElectionStepsDownAtRenewDeadline(t *testing.T) {
	prev := operatorTimeouts()
	t.Cleanup(func() {
		if err := ConfigureOperatorTimeouts(prev); err != nil {
			t.Fatalf("restore timeouts: %v", err)
		}
	})
	if err := ConfigureOperatorTimeouts(OperatorTimeouts{
		HTTPTimeout:   10 * time.Second,
		LeaseDuration: 2 * time.Second,
		RenewDeadline: 300 * time.Millisecond,
		RetryPeriod:   100 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var lease operatorLease
	hasLease := false
	stallRenew := atomic.Bool{}
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if stallRenew.Load() {
			// Block until request context is cancelled by RenewDeadline.
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/leases/rhiza-operator") && r.Method == http.MethodGet:
			if !hasLease {
				return phase2Response(404, `{"reason":"NotFound"}`), nil
			}
			b, _ := json.Marshal(lease)
			return phase2Response(200, string(b)), nil
		case strings.HasSuffix(r.URL.Path, "/leases") && r.Method == http.MethodPost:
			var raw map[string]any
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				return phase2Response(400, err.Error()), nil
			}
			b, _ := json.Marshal(raw)
			_ = json.Unmarshal(b, &lease)
			lease.Metadata.ResourceVersion = "1"
			hasLease = true
			return phase2Response(201, "{}"), nil
		case strings.HasSuffix(r.URL.Path, "/leases/rhiza-operator") && r.Method == http.MethodPut:
			b, _ := json.Marshal(lease)
			return phase2Response(200, string(b)), nil
		}
		return phase2Response(404, ""), nil
	}).Kube
	kube.Namespace = "ns"

	acquired := make(chan struct{})
	leaderStopped := make(chan struct{})
	errCh := make(chan error, 1)
	started := time.Now()
	go func() {
		errCh <- RunLeaderElection(context.Background(), kube, "op-pod-1", "rhiza-operator", func(lctx context.Context) error {
			close(acquired)
			stallRenew.Store(true)
			<-lctx.Done()
			close(leaderStopped)
			return lctx.Err()
		})
	}()
	<-acquired
	select {
	case <-leaderStopped:
	case <-time.After(2 * time.Second):
		t.Fatal("leader was not canceled by RenewDeadline while API renew stalled")
	}
	err := <-errCh
	elapsed := time.Since(started)
	if err == nil || !strings.Contains(err.Error(), "lost leadership") {
		t.Fatalf("RunLeaderElection err=%v, want lost leadership", err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("step-down took %s, expected near RenewDeadline (250ms)", elapsed)
	}
}

func TestStatusCASHelpersPreserveAPIErrorUnwrapping(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-1"}
	baseObj := `{
		"apiVersion":"rhiza.mrchypark.dev/v1alpha2",
		"kind":"RhizaCluster",
		"metadata":{"name":"app","namespace":"ns","uid":"uid-1","resourceVersion":"10"},
		"spec":{"logicalID":"logical","storageMode":"NoPVC"},
		"status":{
			"authority":{
				"owner":{"namespace":"ns","name":"app","uid":"uid-1","logicalID":"logical"},
				"generation":0,
				"binding":{"deploymentUID":"dep-1","storageID":"stor-1"},
				"evidence":{"schema":"v1"},
				"pendingWrite":false,
				"everApplicationReserved":false
			}
		}
	}`

	for _, statusCode := range []int{http.StatusConflict, http.StatusUnprocessableEntity} {
		t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
			store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodGet {
					return phase2Response(200, baseObj), nil
				}
				return phase2Response(statusCode, fmt.Sprintf(`{"message":"api-%d"}`, statusCode)), nil
			})
			snap, err := store.Load(t.Context(), ref)
			if err != nil {
				t.Fatal(err)
			}
			_, err = store.compareAndSwapQueue(t.Context(), snap, json.RawMessage(`{"x":1}`), false)
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != statusCode {
				t.Fatalf("status_v1alpha2: err=%v, want APIError status=%d", err, statusCode)
			}
			adm, err := parseV1Alpha2Admission(snap)
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = updateV1Alpha2Admission(t.Context(), store, adm, func(auth map[string]json.RawMessage) {
				auth["pendingWrite"] = json.RawMessage("true")
			})
			apiErr = nil
			if !errors.As(err, &apiErr) || apiErr.StatusCode != statusCode {
				t.Fatalf("authority_v1alpha2: err=%v, want APIError status=%d", err, statusCode)
			}
		})
	}
}

func TestPartitionReaderPreservesAnnotationsAndSkipsNoOpPut(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string]map[string]any)
	nextRV := 1
	putCount := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if r.URL.RawQuery != "" && (strings.HasSuffix(r.URL.Path, "/deployments") || strings.HasSuffix(r.URL.Path, "/services")) {
				prefix := r.URL.Path + "/"
				var items []map[string]any
				for p, obj := range objects {
					if strings.HasPrefix(p, prefix) {
						items = append(items, obj)
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
				return
			}
			obj, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(obj)
		case http.MethodPost:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			meta := body["metadata"].(map[string]any)
			name := meta["name"].(string)
			meta["uid"] = "uid-" + name
			meta["resourceVersion"] = fmt.Sprintf("%d", nextRV)
			nextRV++
			if body["kind"] == "Deployment" {
				// Simulate Kubernetes deployment controller annotation + server defaults.
				meta["annotations"] = map[string]any{"deployment.kubernetes.io/revision": "7"}
				specMap := body["spec"].(map[string]any)
				specMap["progressDeadlineSeconds"] = float64(600)
			} else if body["kind"] == "Service" {
				specMap := body["spec"].(map[string]any)
				specMap["clusterIP"] = "10.96.0.10"
				specMap["clusterIPs"] = []any{"10.96.0.10"}
				specMap["ipFamilyPolicy"] = "SingleStack"
			}
			objects[r.URL.Path+"/"+name] = body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(body)
		case http.MethodPut:
			putCount++
			existing, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			oldMeta := existing["metadata"].(map[string]any)
			newMeta := body["metadata"].(map[string]any)
			newMeta["uid"] = oldMeta["uid"]
			newMeta["resourceVersion"] = fmt.Sprintf("%d", nextRV)
			nextRV++
			objects[r.URL.Path] = body
			_ = json.NewEncoder(w).Encode(body)
		}
	}))
	defer srv.Close()

	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	kube := &Kubernetes{BaseURL: srv.URL, Namespace: "ns", TokenFile: tok, Client: srv.Client()}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-1"}
	profile := V1Alpha2RuntimeProfile{
		ProfileSecretName: "runtime",
		Storage:           types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck},
	}
	spec := V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                  "tenant-a",
			Partition:             "tenant-a",
			Table:                 "orders",
			Replicas:              2,
			Image:                 "ghcr.io/example/reader:v1",
			CredentialsSecretName: "reader-token-a",
		}},
	}

	if err := ReconcileV1Alpha2PartitionReaders(t.Context(), kube, ref, spec, profile); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	// Steady-state reconcile must issue ZERO PUTs even with server-defaulted fields & annotations.
	if err := ReconcileV1Alpha2PartitionReaders(t.Context(), kube, ref, spec, profile); err != nil {
		t.Fatalf("steady reconcile: %v", err)
	}
	mu.Lock()
	steadyPuts := putCount
	mu.Unlock()
	if steadyPuts != 0 {
		t.Fatalf("expected 0 PUTs on steady-state reconcile, got %d", steadyPuts)
	}

	// Real spec change must issue PUT while preserving deployment.kubernetes.io/revision.
	spec.PartitionReaders[0].Replicas = 4
	if err := ReconcileV1Alpha2PartitionReaders(t.Context(), kube, ref, spec, profile); err != nil {
		t.Fatalf("scale reconcile: %v", err)
	}
	mu.Lock()
	dep := objects["/apis/apps/v1/namespaces/ns/deployments/app-reader-tenant-a"]
	afterScalePuts := putCount
	mu.Unlock()
	if afterScalePuts != 1 {
		t.Fatalf("expected 1 PUT for Deployment scale change (Service untouched), got %d", afterScalePuts)
	}
	ann, _ := dep["metadata"].(map[string]any)["annotations"].(map[string]any)
	if ann["deployment.kubernetes.io/revision"] != "7" {
		t.Fatalf("expected deployment.kubernetes.io/revision annotation preserved, got %v", ann)
	}

	// Drifted extra label or security escalation must NOT be treated as a no-op and must be reverted.
	mu.Lock()
	dep["metadata"].(map[string]any)["labels"].(map[string]any)[guardClusterLabel] = ref.UID
	dep["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["hostNetwork"] = true
	mu.Unlock()
	if err := ReconcileV1Alpha2PartitionReaders(t.Context(), kube, ref, spec, profile); err != nil {
		t.Fatalf("drift revert reconcile: %v", err)
	}
	mu.Lock()
	afterDriftPuts := putCount
	revertedDep := objects["/apis/apps/v1/namespaces/ns/deployments/app-reader-tenant-a"]
	mu.Unlock()
	if afterDriftPuts != 2 {
		t.Fatalf("expected PUT to revert drifted label/hostNetwork, got total PUTs=%d", afterDriftPuts)
	}
	if _, leaked := revertedDep["metadata"].(map[string]any)["labels"].(map[string]any)[guardClusterLabel]; leaked {
		t.Fatal("extra guardClusterLabel was not reverted")
	}
	if _, leaked := revertedDep["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["hostNetwork"]; leaked {
		t.Fatal("drifted hostNetwork was not reverted")
	}
}

func TestRenewOperatorLeaseAcquiresUnclaimedEmptyRenewTime(t *testing.T) {
	lease := `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"rhiza-operator","namespace":"ns","resourceVersion":"5"},"spec":{"holderIdentity":"","leaseDurationSeconds":15,"renewTime":""}}`
	var putCalled bool
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method {
		case http.MethodGet:
			return phase2Response(200, lease), nil
		case http.MethodPut:
			putCalled = true
			var body operatorLease
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				return phase2Response(400, err.Error()), nil
			}
			body.Metadata.ResourceVersion = "6"
			b, _ := json.Marshal(body)
			return phase2Response(200, string(b)), nil
		}
		return phase2Response(404, ""), nil
	}).Kube
	kube.Namespace = "ns"
	base := "/apis/coordination.k8s.io/v1/namespaces/ns/leases"
	acquired, err := renewOperatorLease(t.Context(), kube, base, base+"/rhiza-operator", "rhiza-operator", "op-1")
	if err != nil || !acquired || !putCalled {
		t.Fatalf("expected unclaimed lease acquisition, got acquired=%v putCalled=%v err=%v", acquired, putCalled, err)
	}
}

func TestAbortLiveSourcePodsDrainPostsDrainAbort(t *testing.T) {
	var aborted atomic.Int32
	var gotOp, gotTarget, gotAuth string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/recovery/drain-abort" || r.Method != http.MethodPost {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		var body struct {
			Operation string `json:"operation"`
			TargetUID string `json:"targetUID"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		gotOp = body.Operation
		gotTarget = body.TargetUID
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		aborted.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hostPort := strings.TrimPrefix(srv.URL, "http://")
	idx := strings.LastIndex(hostPort, ":")
	ip := hostPort[:idx]
	portStr := hostPort[idx+1:]
	var port int
	_, _ = fmt.Sscanf(portStr, "%d", &port)

	op := strings.Repeat("a", 64)
	pod := object{
		"metadata": object{"name": "blue-0"},
		"spec": object{
			"containers": []any{object{
				"name":  "app",
				"ports": []any{object{"name": "http", "containerPort": float64(port)}},
			}},
		},
		"status": object{
			"phase": "Running",
			"podIP": ip,
			"containerStatuses": []any{object{
				"name":    "app",
				"started": true,
				"state":   object{"running": object{}},
			}},
		},
	}

	abortLiveSourcePodsDrain(t.Context(), srv.Client(), []object{pod}, "secret-tok", op, "green-uid")
	if aborted.Load() != 1 {
		t.Fatalf("expected 1 drain-abort POST, got %d", aborted.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if gotOp != op || gotTarget != "green-uid" || gotAuth != "Bearer secret-tok" {
		t.Fatalf("unexpected drain-abort payload/auth: op=%q target=%q auth=%q", gotOp, gotTarget, gotAuth)
	}
}
