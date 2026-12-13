package operator

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"slices"
	"testing"
)

type transitionTransport func(http.ResponseWriter, *http.Request)

func (f transitionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	f(rec, r)
	return rec.Result(), nil
}

func TestWorkloadTransition(t *testing.T) {
	for _, kind := range []string{"Deployment", "StatefulSet"} {
		t.Run(kind, func(t *testing.T) {
			w := WorkloadTransition{Operation: "move", Kind: kind, Name: "app", UID: "u", NodeIDs: []string{"a"}}
			owner := transitionOwner{"apps/v1", kind, "app", "u", true}
			parent := owner
			if kind == "Deployment" {
				owner = transitionOwner{"apps/v1", "ReplicaSet", "app-rs", "rs", true}
			} else {
				w.NodeIDs = []string{"a", "b", "c"}
			}
			pods := map[string]object{}
			for i := range w.NodeIDs {
				name := fmt.Sprintf("app-%d", i)
				pods[name] = object{
					"metadata": object{"namespace": "test", "name": name, "uid": "uid-" + name, "resourceVersion": "123", "labels": object{"app": "x"}, "ownerReferences": []transitionOwner{owner}, "finalizers": []string{"other.io/hold"}},
					"spec":     object{"restartPolicy": "Always", "containers": []object{{"name": "db"}}},
					"status":   object{"phase": "Running", "containerStatuses": []object{{"name": "db", "containerID": "ctr-" + name, "restartCount": 0, "ready": true, "state": object{"running": object{}}}}},
				}
			}
			scaled := false
			writes := 0
			mutation := ""
			token := path.Join(t.TempDir(), "token")
			if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
				t.Fatal(err)
			}
			transport := transitionTransport(func(out http.ResponseWriter, r *http.Request) {
				name := path.Base(r.URL.Path)
				var result any
				switch name {
				case "app", "replicasets":
					obj := transitionWorkload{}
					obj.Metadata.Name, obj.Metadata.UID = "app", "u"
					obj.Metadata.Namespace = "test"
					obj.Metadata.Labels = map[string]string{"rhiza.io/mode-transition": "move"}
					obj.Spec.Selector.MatchLabels = map[string]string{"app": "x"}
					obj.Spec.PodManagementPolicy = "Parallel"
					n := len(pods)
					obj.Metadata.Generation = 5
					if scaled {
						obj.Metadata.Generation++
						n = 0
					}
					if name == "replicasets" {
						obj.Metadata.Name, obj.Metadata.UID = "app-rs", "rs"
						obj.Metadata.OwnerReferences = []transitionOwner{parent}
						if mutation == "rs-live" {
							n = 1
						}
						if mutation == "rs-new" {
							obj.Metadata.UID = "rs2"
						}
					}
					obj.Spec.Replicas = &n
					obj.Status.Replicas, obj.Status.ReadyReplicas = n, n
					if scaled && kind == "StatefulSet" {
						obj.Status.Replicas = len(pods)
					}
					obj.Status.ObservedGeneration = obj.Metadata.Generation
					result = obj
					if name == "replicasets" {
						result = object{"items": []transitionWorkload{obj}}
					}
				case "pods":
					items := []object{}
					for _, p := range pods {
						items = append(items, p)
					}
					if mutation == "missing" {
						items = items[:len(items)-1]
					}
					if mutation == "extra" {
						items = append(items, items[0])
					}
					result = object{"items": items}
				default:
					p := pods[name]
					if p == nil {
						t.Fatalf("unexpected request %s", r.URL)
					}
					if r.Method == "PUT" {
						if mutation == "partial" && name == "app-1" {
							out.WriteHeader(http.StatusConflict)
							return
						}
						writes++
						var updated object
						if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
							t.Fatal(err)
						}
						meta := updated["metadata"].(object)
						if meta["resourceVersion"] != "123" {
							t.Fatal("missing CAS")
						}
						p["metadata"].(object)["finalizers"] = meta["finalizers"]
					}
					result = p
				}
				if err := json.NewEncoder(out).Encode(result); err != nil {
					t.Fatal(err)
				}
			})
			kube := &Kubernetes{Namespace: "test", BaseURL: "https://api", Client: &http.Client{Transport: transport}, TokenFile: token}
			ctx := t.Context()
			capture, err := CaptureWorkloadTransition(ctx, kube, w)
			if err != nil {
				t.Fatal(err)
			}
			for i, p := range capture.Pods {
				if p.Pod != fmt.Sprintf("app-%d", i) || p.NodeID != w.NodeIDs[i] {
					t.Fatal("wrong voter order")
				}
			}
			if writes != 0 {
				t.Fatal("capture must be read-only")
			}
			hold := func() error { return HoldWorkloadTransition(ctx, kube, capture) }
			capture.Generation++
			if hold() == nil || writes != 0 {
				t.Fatal("held changed workload generation")
			}
			capture.Generation--
			if kind == "Deployment" {
				capture.ReplicaSets["rs"]++
				if hold() == nil || writes != 0 {
					t.Fatal("held changed ReplicaSet generation")
				}
				capture.ReplicaSets["rs"]--
			} else {
				mutation = "partial"
				if hold() == nil || writes != 1 {
					t.Fatal("expected one successful hold before conflict")
				}
				mutation = ""
				last := pods["app-2"]["metadata"].(object)
				last["uid"] = "replacement"
				if hold() == nil || writes != 1 {
					t.Fatal("retry did not reject replacement before further writes")
				}
				last["uid"] = "uid-app-2"
			}
			for range 2 {
				if err := hold(); err != nil || writes != len(pods) {
					t.Fatalf("idempotent hold: writes=%d err=%v", writes, err)
				}
			}
			scaled = true
			verify := func() error { return VerifyWorkloadTransition(ctx, kube, capture) }
			if err := verify(); !errors.Is(err, ErrWorkloadTransitionPending) {
				t.Fatalf("running: %v", err)
			}
			for name, p := range pods {
				p["metadata"].(object)["deletionTimestamp"] = "2026-12-13T00:00:00Z"
				s := p["status"].(object)
				s["phase"] = "Succeeded"
				s["containerStatuses"].([]object)[0]["state"] = object{"terminated": object{"reason": "Completed", "exitCode": 0, "containerID": "ctr-" + name}}
			}
			if err := verify(); err != nil {
				t.Fatal(err)
			}
			phase := pods["app-0"]["status"].(object)
			phase["phase"] = "Running"
			if !errors.Is(verify(), ErrWorkloadTransitionPending) {
				t.Fatal("exit before terminal phase must wait")
			}
			phase["phase"] = "Failed"
			if err := verify(); err == nil || errors.Is(err, ErrWorkloadTransitionPending) {
				t.Fatal("failed phase must block")
			}
			phase["phase"] = "Succeeded"
			cases := []string{"missing", "extra"}
			if kind == "Deployment" {
				cases = append(cases, "rs-live", "rs-new")
			}
			for _, mutation = range cases {
				if verify() == nil {
					t.Fatalf("accepted %s", mutation)
				}
			}
			mutation = ""
			p := pods["app-0"]
			m := p["metadata"].(object)
			c := p["status"].(object)["containerStatuses"].([]object)[0]
			end := c["state"].(object)["terminated"].(object)
			for _, tc := range []struct {
				obj object
				key string
				bad any
			}{
				{m, "uid", "other"}, {m, "ownerReferences", nil}, {m, "finalizers", nil}, {m, "deletionTimestamp", nil},
				{c, "restartCount", 1}, {end, "exitCode", 1}, {end, "signal", 9}, {end, "containerID", "other"},
			} {
				old := tc.obj[tc.key]
				tc.obj[tc.key] = tc.bad
				if verify() == nil {
					t.Fatalf("accepted bad %s", tc.key)
				}
				tc.obj[tc.key] = old
			}
			if err := ReleaseWorkloadTransition(ctx, kube, capture); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(m["finalizers"].([]any), []any{"other.io/hold"}) {
				t.Fatal("unrelated finalizer changed")
			}
			if verify() == nil {
				t.Fatal("released evidence accepted")
			}
		})
	}
}
