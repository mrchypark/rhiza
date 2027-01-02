package operator

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func resetRetiredMetricsForTest(t *testing.T) {
	t.Helper()
	retiredClustersMu.Lock()
	retiredClustersByUID = map[string]retiredClusterMetricState{}
	retiredClustersMu.Unlock()
	retiredDeploymentsCleaned.Store(0)
	retiredDeleteWarned.Range(func(k, _ any) bool {
		retiredDeleteWarned.Delete(k)
		return true
	})
	retiredDeleteIssued.Range(func(k, _ any) bool {
		retiredDeleteIssued.Delete(k)
		return true
	})
	managedPDBCleanupMu.Lock()
	managedPDBCleanupByUID = map[string]managedPDBCleanupState{}
	managedPDBCleanupMu.Unlock()
	origClock := retiredClock
	t.Cleanup(func() {
		retiredClock = origClock
		retiredClustersMu.Lock()
		retiredClustersByUID = map[string]retiredClusterMetricState{}
		retiredClustersMu.Unlock()
		managedPDBCleanupMu.Lock()
		managedPDBCleanupByUID = map[string]managedPDBCleanupState{}
		managedPDBCleanupMu.Unlock()
		retiredDeploymentsCleaned.Store(0)
	})
}

type retiredMockServer struct {
	t                *testing.T
	ns               string
	serviceName      string
	selectedUID      string
	clusters         map[string]map[string]json.RawMessage
	deployments      map[string]object
	pdbs             map[string]object
	deleteStatus     int
	pdbDeleteStatus  int
	retainTerminated bool
	deletedUIDs      []string
	deletedPDBUIDs   []string
	pdbGetCalls      int
	statusUpdates    int
}

func (m *retiredMockServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+m.ns+"/services/"+m.serviceName:
			svc := object{
				"apiVersion": "v1",
				"kind":       "Service",
				"metadata": object{
					"name":            m.serviceName,
					"namespace":       m.ns,
					"uid":             "svc-uid",
					"resourceVersion": "10",
				},
				"spec": object{
					"selector": object{
						guardClusterLabel:    m.selectedUID,
						guardGenerationLabel: "0",
					},
				},
			}
			_ = json.NewEncoder(w).Encode(svc)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+m.ns+"/rhizaclusters":
			items := make([]json.RawMessage, 0, len(m.clusters))
			for _, obj := range m.clusters {
				b, _ := json.Marshal(obj)
				items = append(items, b)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+m.ns+"/rhizaclusters/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+m.ns+"/rhizaclusters/")
			obj, ok := m.clusters[name]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(obj)
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/status"):
			prefix := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + m.ns + "/rhizaclusters/"
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), "/status")
			body, _ := io.ReadAll(r.Body)
			var updated map[string]json.RawMessage
			if err := json.Unmarshal(body, &updated); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var meta map[string]any
			_ = json.Unmarshal(updated["metadata"], &meta)
			m.statusUpdates++
			meta["resourceVersion"] = string(rune('2' + m.statusUpdates))
			updated["metadata"], _ = json.Marshal(meta)
			m.clusters[name] = updated
			_ = json.NewEncoder(w).Encode(updated)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/namespaces/"+m.ns+"/deployments/"):
			depName := strings.TrimPrefix(r.URL.Path, "/apis/apps/v1/namespaces/"+m.ns+"/deployments/")
			dep, ok := m.deployments[depName]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(dep)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/namespaces/"+m.ns+"/deployments/"):
			if m.deleteStatus != 0 && m.deleteStatus != http.StatusOK {
				w.WriteHeader(m.deleteStatus)
				return
			}
			depName := strings.TrimPrefix(r.URL.Path, "/apis/apps/v1/namespaces/"+m.ns+"/deployments/")
			body, _ := io.ReadAll(r.Body)
			var opts struct {
				Preconditions struct {
					UID string `json:"uid"`
				} `json:"preconditions"`
			}
			_ = json.Unmarshal(body, &opts)
			m.deletedUIDs = append(m.deletedUIDs, opts.Preconditions.UID)
			if m.retainTerminated {
				if dep, ok := m.deployments[depName]; ok {
					asObject(dep["metadata"])["deletionTimestamp"] = "2027-01-01T02:00:00Z"
				}
			} else {
				delete(m.deployments, depName)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"Success"}`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/policy/v1/namespaces/"+m.ns+"/poddisruptionbudgets/"):
			m.pdbGetCalls++
			pdbName := strings.TrimPrefix(r.URL.Path, "/apis/policy/v1/namespaces/"+m.ns+"/poddisruptionbudgets/")
			pdb, ok := m.pdbs[pdbName]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(pdb)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/policy/v1/namespaces/"+m.ns+"/poddisruptionbudgets/"):
			if m.pdbDeleteStatus != 0 && m.pdbDeleteStatus != http.StatusOK {
				w.WriteHeader(m.pdbDeleteStatus)
				return
			}
			pdbName := strings.TrimPrefix(r.URL.Path, "/apis/policy/v1/namespaces/"+m.ns+"/poddisruptionbudgets/")
			body, _ := io.ReadAll(r.Body)
			var opts struct {
				Preconditions struct {
					UID string `json:"uid"`
				} `json:"preconditions"`
			}
			_ = json.Unmarshal(body, &opts)
			m.deletedPDBUIDs = append(m.deletedPDBUIDs, opts.Preconditions.UID)
			delete(m.pdbs, pdbName)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"Success"}`))
		default:
			m.t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	})
}

func makeRetiredTestCluster(ns, name, uid string, authorityGen int64, transition any, history []guardCompletion, retired *V1Alpha2RetiredStatus) map[string]json.RawMessage {
	meta := map[string]any{
		"name":            name,
		"namespace":       ns,
		"uid":             uid,
		"resourceVersion": "1",
	}
	auth := map[string]any{
		"owner": map[string]any{
			"apiVersion": V1Alpha2APIVersion,
			"kind":       "RhizaCluster",
			"name":       name,
			"namespace":  ns,
			"uid":        uid,
			"logicalID":  "app",
		},
		"generation":              authorityGen,
		"everApplicationReserved": true,
		"pendingWrite":            false,
		"evidence":                map[string]any{},
		"binding": map[string]any{
			"deploymentUID": "dep-" + uid,
			"storageID":     "store-" + uid,
		},
	}
	if transition != nil {
		auth["transition"] = transition
	}
	status := map[string]any{
		"authority": auth,
	}
	if len(history) > 0 {
		status["recoveryHistory"] = history
	}
	if retired != nil {
		status["retired"] = retired
	}
	spec := map[string]any{
		"logicalID": "app",
		"replicas":  3,
	}
	return map[string]json.RawMessage{
		"apiVersion": mustMarshal(V1Alpha2APIVersion),
		"kind":       mustMarshal("RhizaCluster"),
		"metadata":   mustMarshal(meta),
		"spec":       mustMarshal(spec),
		"status":     mustMarshal(status),
	}
}

func newRetiredTestKube(t *testing.T, srv *httptest.Server, ns string) *Kubernetes {
	t.Helper()
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{
		BaseURL:   srv.URL,
		Namespace: ns,
		TokenFile: tok,
		Client:    srv.Client(),
	}
	if err := k.ConfigureDeletion(ns, ns); err != nil {
		t.Fatal(err)
	}
	return k
}

func TestReconcileRetiredGuardClusterLifecycleAndTTLGC(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ns := "prod"
	srcRef := V1Alpha2ClusterRef{Namespace: ns, Name: "app", UID: "uid-old"}
	dstRef := V1Alpha2ClusterRef{Namespace: ns, Name: "rhiza-dr-new", UID: "uid-new"}
	depName, err := V1Alpha2GenesisDeploymentName(srcRef.UID)
	if err != nil {
		t.Fatal(err)
	}
	cutoverAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	mock := &retiredMockServer{
		t:           t,
		ns:          ns,
		serviceName: "app-svc",
		selectedUID: dstRef.UID,
		clusters: map[string]map[string]json.RawMessage{
			srcRef.Name: makeRetiredTestCluster(ns, srcRef.Name, srcRef.UID, 0, map[string]any{"OperationID": "op1"}, nil, nil),
			dstRef.Name: makeRetiredTestCluster(ns, dstRef.Name, dstRef.UID, 0, map[string]any{"OperationID": "in-flight"}, []guardCompletion{{
				SourceUID:   srcRef.UID,
				TargetUID:   dstRef.UID,
				OperationID: "op1",
				Anchor:      strings.Repeat("a", 64),
				CompletedAt: cutoverAt,
				Planned:     true,
			}}, nil),
		},
		deployments: map[string]object{
			depName: {
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": object{
					"name":      depName,
					"namespace": ns,
					"uid":       "dep-uid-old",
					"ownerReferences": []any{object{
						"apiVersion": V1Alpha2APIVersion,
						"kind":       "RhizaCluster",
						"name":       srcRef.Name,
						"uid":        srcRef.UID,
						"controller": true,
					}},
				},
			},
		},
		pdbs: map[string]object{
			depName + "-pdb": {
				"apiVersion": "policy/v1",
				"kind":       "PodDisruptionBudget",
				"metadata": object{
					"name":      depName + "-pdb",
					"namespace": ns,
					"uid":       "pdb-uid-old",
					"labels": object{
						guardClusterLabel:    srcRef.UID,
						guardGenerationLabel: "0",
					},
				},
				"spec": object{
					"maxUnavailable": 1,
					"selector": object{
						"matchLabels": object{
							guardClusterLabel:    srcRef.UID,
							guardGenerationLabel: "0",
						},
					},
				},
			},
		},
	}
	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()
	kube := newRetiredTestKube(t, srv, ns)
	store := &V1Alpha2StatusStore{Kube: kube}
	profile := V1Alpha2RuntimeProfile{Service: "app-svc"}
	retention := int64(3600) // 1 hour
	spec := V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &retention}

	// 1. Before retention elapses (30m after cutover): records status.retired using CompletedAt, does NOT delete Deployment.
	retiredClock = func() time.Time { return cutoverAt.Add(30 * time.Minute) }
	snap, err := store.Load(context.Background(), srcRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, spec); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedUIDs) != 0 {
		t.Fatalf("deleted deployment before retention elapsed: %v", mock.deletedUIDs)
	}
	snap, _ = store.Load(context.Background(), srcRef)
	st, ok := parseV1Alpha2RetiredStatus(snap)
	if !ok || !st.RetiredAt.Equal(cutoverAt) || st.SuccessorUID != dstRef.UID || st.DeploymentCleaned {
		t.Fatalf("unexpected retired status before TTL: ok=%v st=%+v", ok, st)
	}
	total, rem, overdue, cleaned := GuardRetiredMetrics()
	if total != 1 || rem != 1 || overdue != 0 || cleaned != 0 {
		t.Fatalf("unexpected metrics before TTL: total=%d rem=%d overdue=%d cleaned=%d", total, rem, overdue, cleaned)
	}

	// 2. Past retention (2h), but successor still has an active transition (not armed): must NOT delete, reports overdue=1.
	retiredClock = func() time.Time { return cutoverAt.Add(2 * time.Hour) }
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, spec); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedUIDs) != 0 {
		t.Fatalf("deleted deployment while successor was unarmed: %v", mock.deletedUIDs)
	}
	total, rem, overdue, cleaned = GuardRetiredMetrics()
	if total != 1 || rem != 1 || overdue != 1 || cleaned != 0 {
		t.Fatalf("unexpected metrics when unarmed overdue: total=%d rem=%d overdue=%d cleaned=%d", total, rem, overdue, cleaned)
	}

	// 3. Once successor is armed (transition cleared) and past retention: deletes retired Deployment with exact UID precondition.
	mock.clusters[dstRef.Name] = makeRetiredTestCluster(ns, dstRef.Name, dstRef.UID, 0, nil, []guardCompletion{{
		SourceUID:   srcRef.UID,
		TargetUID:   dstRef.UID,
		OperationID: "op1",
		Anchor:      strings.Repeat("a", 64),
		CompletedAt: cutoverAt,
		Planned:     true,
	}}, nil)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, spec); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedUIDs) != 1 || mock.deletedUIDs[0] != "dep-uid-old" {
		t.Fatalf("expected deployment dep-uid-old deleted, got %v", mock.deletedUIDs)
	}
	if len(mock.deletedPDBUIDs) != 1 || mock.deletedPDBUIDs[0] != "pdb-uid-old" {
		t.Fatalf("expected retired PDB pdb-uid-old deleted alongside deployment, got %v", mock.deletedPDBUIDs)
	}
	snap, _ = store.Load(context.Background(), srcRef)
	st, ok = parseV1Alpha2RetiredStatus(snap)
	if !ok || !st.DeploymentCleaned || st.CleanedAt == nil {
		t.Fatalf("expected deploymentCleaned=true after GC, got %+v", st)
	}
	total, rem, overdue, cleaned = GuardRetiredMetrics()
	if total != 1 || rem != 0 || overdue != 0 || cleaned != 1 {
		t.Fatalf("unexpected metrics after GC: total=%d rem=%d overdue=%d cleaned=%d", total, rem, overdue, cleaned)
	}

	// 4. Pruning removes metrics when retired CR is deleted.
	pruneRetiredClusters(ns, map[string]bool{})
	total, rem, overdue, cleaned = GuardRetiredMetrics()
	if total != 0 || rem != 0 || overdue != 0 || cleaned != 1 {
		t.Fatalf("unexpected metrics after prune: total=%d rem=%d overdue=%d cleaned=%d", total, rem, overdue, cleaned)
	}
}

func TestReconcileRetiredGuardClusterZeroRetentionAndForbidden(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ns := "prod"
	srcRef := V1Alpha2ClusterRef{Namespace: ns, Name: "app", UID: "uid-old2"}
	dstRef := V1Alpha2ClusterRef{Namespace: ns, Name: "rhiza-dr-new2", UID: "uid-new2"}
	depName, _ := V1Alpha2GenesisDeploymentName(srcRef.UID)
	cutoverAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	mock := &retiredMockServer{
		t:           t,
		ns:          ns,
		serviceName: "app-svc",
		selectedUID: dstRef.UID,
		clusters: map[string]map[string]json.RawMessage{
			srcRef.Name: makeRetiredTestCluster(ns, srcRef.Name, srcRef.UID, 0, map[string]any{"OperationID": "op2"}, nil, nil),
			dstRef.Name: makeRetiredTestCluster(ns, dstRef.Name, dstRef.UID, 0, nil, []guardCompletion{{
				SourceUID:   srcRef.UID,
				TargetUID:   dstRef.UID,
				OperationID: "op2",
				Anchor:      strings.Repeat("b", 64),
				CompletedAt: cutoverAt,
			}}, nil),
		},
		deployments: map[string]object{
			depName: {
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": object{
					"name":      depName,
					"namespace": ns,
					"uid":       "dep-uid-old2",
					"ownerReferences": []any{object{
						"apiVersion": V1Alpha2APIVersion,
						"kind":       "RhizaCluster",
						"name":       srcRef.Name,
						"uid":        srcRef.UID,
						"controller": true,
					}},
				},
			},
		},
	}
	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()
	kube := newRetiredTestKube(t, srv, ns)
	store := &V1Alpha2StatusStore{Kube: kube}
	profile := V1Alpha2RuntimeProfile{Service: "app-svc"}

	// provisionalRetentionSeconds=0 disables auto-delete, but reports overdue after 24h.
	zero := int64(0)
	retiredClock = func() time.Time { return cutoverAt.Add(25 * time.Hour) }
	snap, _ := store.Load(context.Background(), srcRef)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &zero}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedUIDs) != 0 {
		t.Fatalf("provisionalRetentionSeconds=0 must not auto-delete: %v", mock.deletedUIDs)
	}
	_, rem, overdue, cleaned := GuardRetiredMetrics()
	if rem != 1 || overdue != 1 || cleaned != 0 {
		t.Fatalf("expected rem=1 overdue=1 cleaned=0, got rem=%d overdue=%d cleaned=%d", rem, overdue, cleaned)
	}

	// 403 Forbidden on delete degrades gracefully to overdue=1 without failing reconcile.
	mock.deleteStatus = http.StatusForbidden
	oneHour := int64(3600)
	snap, _ = store.Load(context.Background(), srcRef)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatalf("403 on retired deployment cleanup should not fail reconcile: %v", err)
	}
	_, rem, overdue, cleaned = GuardRetiredMetrics()
	if rem != 1 || overdue != 1 || cleaned != 0 {
		t.Fatalf("expected rem=1 overdue=1 cleaned=0 on 403, got rem=%d overdue=%d cleaned=%d", rem, overdue, cleaned)
	}
}

func TestReconcileRetiredGuardClusterTwoHopAndUnrelatedCluster(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ns := "prod"
	gen1Ref := V1Alpha2ClusterRef{Namespace: ns, Name: guardTargetPrefix + "gen1", UID: "uid-gen1"}
	gen2Ref := V1Alpha2ClusterRef{Namespace: ns, Name: guardTargetPrefix + "gen2", UID: "uid-gen2"}
	unrelatedRef := V1Alpha2ClusterRef{Namespace: ns, Name: "unrelated", UID: "uid-unrelated"}
	gen1DepName, _ := V1Alpha2GenesisDeploymentName(gen1Ref.UID)
	cutoverAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	mock := &retiredMockServer{
		t:           t,
		ns:          ns,
		serviceName: "app-svc",
		selectedUID: gen2Ref.UID,
		clusters: map[string]map[string]json.RawMessage{
			gen1Ref.Name: makeRetiredTestCluster(ns, gen1Ref.Name, gen1Ref.UID, 0, map[string]any{"OperationID": "op-hop2"}, nil, nil),
			gen2Ref.Name: makeRetiredTestCluster(ns, gen2Ref.Name, gen2Ref.UID, 0, nil, []guardCompletion{
				{SourceUID: "uid-gen0", TargetUID: gen1Ref.UID, OperationID: "op-hop1", Anchor: strings.Repeat("a", 64), CompletedAt: cutoverAt.Add(-24 * time.Hour)},
				{SourceUID: gen1Ref.UID, TargetUID: gen2Ref.UID, OperationID: "op-hop2", Anchor: strings.Repeat("b", 64), CompletedAt: cutoverAt},
			}, nil),
			unrelatedRef.Name: makeRetiredTestCluster(ns, unrelatedRef.Name, unrelatedRef.UID, 0, nil, nil, nil),
		},
		deployments: map[string]object{
			gen1DepName: {
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": object{
					"name":      gen1DepName,
					"namespace": ns,
					"uid":       "dep-uid-gen1",
					"ownerReferences": []any{object{
						"apiVersion": V1Alpha2APIVersion,
						"kind":       "RhizaCluster",
						"name":       gen1Ref.Name,
						"uid":        gen1Ref.UID,
						"controller": true,
					}},
				},
			},
		},
	}
	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()
	kube := newRetiredTestKube(t, srv, ns)
	store := &V1Alpha2StatusStore{Kube: kube}
	profile := V1Alpha2RuntimeProfile{Service: "app-svc"}

	// 1. Unrelated cluster (no transition, not in successor recoveryHistory) must NOT be marked retired.
	retiredClock = func() time.Time { return cutoverAt.Add(72 * time.Hour) }
	unrelatedSnap, err := store.Load(context.Background(), unrelatedRef)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconcileRetiredGuardCluster(context.Background(), kube, unrelatedRef, profile, unrelatedSnap, V1Alpha2ClusterSpec{}); err != nil {
		t.Fatal(err)
	}
	unrelatedSnap, _ = store.Load(context.Background(), unrelatedRef)
	if _, ok := parseV1Alpha2RetiredStatus(unrelatedSnap); ok {
		t.Fatal("unrelated cluster was falsely marked retired")
	}
	total, _, _, _ := GuardRetiredMetrics()
	if total != 0 {
		t.Fatalf("expected 0 retired clusters for unrelated CR, got %d", total)
	}

	// 2. 2nd-generation retired rhiza-dr-* CR must be tracked and TTL-GC'd through reconcileV1Alpha2ManagedCluster!
	if err := reconcileV1Alpha2ManagedCluster(context.Background(), kube, gen1Ref, profile); err != nil {
		t.Fatalf("2nd-gen retired rhiza-dr-* reconcile failed: %v", err)
	}
	if len(mock.deletedUIDs) != 1 || mock.deletedUIDs[0] != "dep-uid-gen1" {
		t.Fatalf("expected 2nd-gen retired deployment dep-uid-gen1 deleted, got %v", mock.deletedUIDs)
	}
	gen1Snap, _ := store.Load(context.Background(), gen1Ref)
	st, ok := parseV1Alpha2RetiredStatus(gen1Snap)
	if !ok || !st.DeploymentCleaned || st.SuccessorUID != gen2Ref.UID {
		t.Fatalf("expected 2nd-gen retired status cleaned, got ok=%v st=%+v", ok, st)
	}
}

func TestReconcileRetiredGuardClusterTerminatingDeploymentStaysOverdueUntil404(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ns := "prod"
	srcRef := V1Alpha2ClusterRef{Namespace: ns, Name: "app-fin", UID: "uid-fin"}
	dstRef := V1Alpha2ClusterRef{Namespace: ns, Name: guardTargetPrefix + "fin", UID: "uid-fin-new"}
	depName, _ := V1Alpha2GenesisDeploymentName(srcRef.UID)
	cutoverAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	mock := &retiredMockServer{
		t:                t,
		ns:               ns,
		serviceName:      "app-svc",
		selectedUID:      dstRef.UID,
		retainTerminated: true,
		clusters: map[string]map[string]json.RawMessage{
			srcRef.Name: makeRetiredTestCluster(ns, srcRef.Name, srcRef.UID, 0, map[string]any{"OperationID": "op-fin"}, nil, nil),
			dstRef.Name: makeRetiredTestCluster(ns, dstRef.Name, dstRef.UID, 0, nil, []guardCompletion{{
				SourceUID:   srcRef.UID,
				TargetUID:   dstRef.UID,
				OperationID: "op-fin",
				Anchor:      strings.Repeat("f", 64),
				CompletedAt: cutoverAt,
			}}, nil),
		},
		deployments: map[string]object{
			depName: {
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": object{
					"name":      depName,
					"namespace": ns,
					"uid":       "dep-uid-fin",
					"ownerReferences": []any{object{
						"apiVersion": V1Alpha2APIVersion,
						"kind":       "RhizaCluster",
						"name":       srcRef.Name,
						"uid":        srcRef.UID,
						"controller": true,
					}},
				},
			},
		},
	}
	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()
	kube := newRetiredTestKube(t, srv, ns)
	store := &V1Alpha2StatusStore{Kube: kube}
	profile := V1Alpha2RuntimeProfile{Service: "app-svc"}
	oneHour := int64(3600)
	spec := V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}

	// Past retention: DELETE succeeds, but finalizer keeps Deployment terminating.
	// Must NOT mark deploymentCleaned=true or increment cleaned counter yet.
	retiredClock = func() time.Time { return cutoverAt.Add(2 * time.Hour) }
	snap, _ := store.Load(context.Background(), srcRef)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, spec); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedUIDs) != 1 {
		t.Fatalf("expected 1 delete call, got %d", len(mock.deletedUIDs))
	}
	snap, _ = store.Load(context.Background(), srcRef)
	st, ok := parseV1Alpha2RetiredStatus(snap)
	if !ok || st.DeploymentCleaned || st.CleanedAt != nil {
		t.Fatalf("terminating deployment must not be marked cleaned: %+v", st)
	}
	_, rem, overdue, cleaned := GuardRetiredMetrics()
	if rem != 1 || overdue != 1 || cleaned != 0 {
		t.Fatalf("expected rem=1 overdue=1 cleaned=0 while terminating, got rem=%d overdue=%d cleaned=%d", rem, overdue, cleaned)
	}

	// Once finalizer clears and GET returns 404: marks deploymentCleaned=true and increments cleaned counter.
	delete(mock.deployments, depName)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, spec); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.Load(context.Background(), srcRef)
	st, ok = parseV1Alpha2RetiredStatus(snap)
	if !ok || !st.DeploymentCleaned || st.CleanedAt == nil {
		t.Fatalf("expected deploymentCleaned=true after 404, got %+v", st)
	}
	_, rem, overdue, cleaned = GuardRetiredMetrics()
	if rem != 0 || overdue != 0 || cleaned != 1 {
		t.Fatalf("expected rem=0 overdue=0 cleaned=1 after 404, got rem=%d overdue=%d cleaned=%d", rem, overdue, cleaned)
	}
}

func TestReconcileRetiredGuardClusterPDBRetroactiveAndSafety(t *testing.T) {
	resetRetiredMetricsForTest(t)
	ns := "prod"
	srcRef := V1Alpha2ClusterRef{Namespace: ns, Name: "app", UID: "uid-retro"}
	dstRef := V1Alpha2ClusterRef{Namespace: ns, Name: "rhiza-dr-new", UID: "uid-new"}
	depName, err := V1Alpha2GenesisDeploymentName(srcRef.UID)
	if err != nil {
		t.Fatal(err)
	}
	cutoverAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	cleanedAt := cutoverAt.Add(time.Hour)
	makePDB := func(uid, labelUID, selectorUID string, owners []any) object {
		meta := object{
			"name":      depName + "-pdb",
			"namespace": ns,
			"uid":       uid,
			"labels": object{
				guardClusterLabel:    labelUID,
				guardGenerationLabel: "0",
			},
		}
		if len(owners) > 0 {
			meta["ownerReferences"] = owners
		}
		return object{
			"apiVersion": "policy/v1",
			"kind":       "PodDisruptionBudget",
			"metadata":   meta,
			"spec": object{
				"maxUnavailable": 1,
				"selector": object{
					"matchLabels": object{
						guardClusterLabel:    selectorUID,
						guardGenerationLabel: "0",
					},
				},
			},
		}
	}

	// 1. Already-deploymentCleaned CR with leftover PDB cleans up PDB once, then skips future GETs.
	mock := &retiredMockServer{
		t:           t,
		ns:          ns,
		serviceName: "app-svc",
		selectedUID: dstRef.UID,
		clusters: map[string]map[string]json.RawMessage{
			srcRef.Name: makeRetiredTestCluster(ns, srcRef.Name, srcRef.UID, 0, map[string]any{"OperationID": "op"}, nil, &V1Alpha2RetiredStatus{
				RetiredAt:         cutoverAt,
				SuccessorUID:      dstRef.UID,
				DeploymentCleaned: true,
				CleanedAt:         &cleanedAt,
			}),
		},
		pdbs: map[string]object{
			depName + "-pdb": makePDB("pdb-retro", srcRef.UID, srcRef.UID, nil),
		},
	}
	srv := httptest.NewTLSServer(mock.handler())
	defer srv.Close()
	kube := newRetiredTestKube(t, srv, ns)
	store := &V1Alpha2StatusStore{Kube: kube}
	profile := V1Alpha2RuntimeProfile{Service: "app-svc"}
	oneHour := int64(3600)
	zero := int64(0)

	// provisionalRetentionSeconds=0 must NOT auto-delete leftover PDB when PDB is enabled.
	snap, _ := store.Load(context.Background(), srcRef)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &zero}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 0 {
		t.Fatalf("provisionalRetentionSeconds=0 deleted PDB: %v", mock.deletedPDBUIDs)
	}

	// Explicit podDisruptionBudget.enabled=false on a retired cluster MUST delete PDB even with provisionalRetentionSeconds=0.
	disabled := false
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{
		ProvisionalRetentionSeconds: &zero,
		PodDisruptionBudget:         &V1Alpha2PodDisruptionBudgetSpec{Enabled: &disabled},
	}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 || mock.deletedPDBUIDs[0] != "pdb-retro" {
		t.Fatalf("expected disabled PDB deleted on retired cluster even with retention=0, got %v", mock.deletedPDBUIDs)
	}
	// Restore PDB and clear cache to verify retroactive cleanup with autoDelete enabled.
	clearManagedPDBCleanupState(srcRef.UID)
	mock.deletedPDBUIDs = nil
	mock.pdbs[depName+"-pdb"] = makePDB("pdb-retro", srcRef.UID, srcRef.UID, nil)

	// With autoDelete enabled, cleans up leftover PDB once, then caches checked state.
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 || mock.deletedPDBUIDs[0] != "pdb-retro" {
		t.Fatalf("expected retroactive PDB delete, got %v", mock.deletedPDBUIDs)
	}
	callsAfterClean := mock.pdbGetCalls
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if mock.pdbGetCalls != callsAfterClean {
		t.Fatalf("expected cached PDB check to avoid repeat GETs, got %d -> %d", callsAfterClean, mock.pdbGetCalls)
	}

	// 2. clearRetiredClusterMetric must NOT wipe PDB cleanup cache; pruneRetiredClusters MUST evict non-retired entries.
	clearRetiredClusterMetric(srcRef.UID)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if mock.pdbGetCalls != callsAfterClean {
		t.Fatalf("clearRetiredClusterMetric wiped PDB cleanup cache: calls %d -> %d", callsAfterClean, mock.pdbGetCalls)
	}
	pruneRetiredClusters(ns, map[string]bool{})
	managedPDBCleanupMu.Lock()
	remainingCache := len(managedPDBCleanupByUID)
	managedPDBCleanupMu.Unlock()
	if remainingCache != 0 {
		t.Fatalf("pruneRetiredClusters leaked %d PDB cleanup cache entries", remainingCache)
	}

	// 3. Mismatched selector/label, custom minAvailable/matchExpressions, or foreign ownerReference must NEVER be deleted.
	clearManagedPDBCleanupState(srcRef.UID)
	mock.pdbs[depName+"-pdb"] = makePDB("pdb-foreign", srcRef.UID, "other-cluster", nil)
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 {
		t.Fatalf("mismatched selector PDB was unexpectedly deleted: %v", mock.deletedPDBUIDs)
	}

	customMin := makePDB("pdb-min-avail", srcRef.UID, srcRef.UID, nil)
	customMin["spec"].(object)["minAvailable"] = 2
	mock.pdbs[depName+"-pdb"] = customMin
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 {
		t.Fatalf("custom minAvailable PDB was unexpectedly deleted: %v", mock.deletedPDBUIDs)
	}

	customExpr := makePDB("pdb-match-expr", srcRef.UID, srcRef.UID, nil)
	customExpr["spec"].(object)["selector"].(object)["matchExpressions"] = []any{object{"key": "env", "operator": "Exists"}}
	mock.pdbs[depName+"-pdb"] = customExpr
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 {
		t.Fatalf("custom matchExpressions PDB was unexpectedly deleted: %v", mock.deletedPDBUIDs)
	}

	mock.pdbs[depName+"-pdb"] = makePDB("pdb-foreign-owner", srcRef.UID, srcRef.UID, []any{object{
		"apiVersion": V1Alpha2APIVersion,
		"kind":       "RhizaCluster",
		"name":       "other",
		"uid":        "other-uid",
		"controller": true,
	}})
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if len(mock.deletedPDBUIDs) != 1 {
		t.Fatalf("foreign-owned PDB was unexpectedly deleted: %v", mock.deletedPDBUIDs)
	}

	// 4. 403 Forbidden on PDB delete skips with bounded backoff and self-heals once RBAC is granted.
	t0 := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	retiredClock = func() time.Time { return t0 }
	mock.pdbs[depName+"-pdb"] = makePDB("pdb-403", srcRef.UID, srcRef.UID, nil)
	mock.pdbDeleteStatus = http.StatusForbidden
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatalf("403 on PDB delete must not fail reconcile: %v", err)
	}
	if _, ok := mock.pdbs[depName+"-pdb"]; !ok {
		t.Fatal("PDB should still exist after 403")
	}
	callsAfter403 := mock.pdbGetCalls
	// Within backoff window: does not spam API.
	retiredClock = func() time.Time { return t0.Add(time.Minute) }
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if mock.pdbGetCalls != callsAfter403 {
		t.Fatalf("403 backoff should suppress repeat GETs, got %d -> %d", callsAfter403, mock.pdbGetCalls)
	}
	// Once RBAC is fixed and backoff elapses: retries and deletes the PDB automatically.
	mock.pdbDeleteStatus = 0
	retiredClock = func() time.Time { return t0.Add(managedPDBForbiddenRetryDelay + time.Second) }
	if err := reconcileRetiredGuardCluster(context.Background(), kube, srcRef, profile, snap, V1Alpha2ClusterSpec{ProvisionalRetentionSeconds: &oneHour}); err != nil {
		t.Fatal(err)
	}
	if _, ok := mock.pdbs[depName+"-pdb"]; ok {
		t.Fatal("expected PDB cleanup to self-heal after 403 backoff elapsed")
	}
}
