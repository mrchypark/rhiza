package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"slices"
	"testing"
)

func TestModeControllerLocalToHAReady(t *testing.T) {
	local := true
	r := modeRequest{
		Metadata: modeMetadata{Name: "move", Generation: 1},
		Spec:     modeSpec{Operation: "move", ClusterID: "source", SourceLocal: &local, Deployment: "db", StatefulSet: "ha", HAReplicas: 3, SourceNodeIDs: []string{"local"}},
		Status: modeStatus{Phase: "Starting", ObservedGeneration: 1, TargetUID: "ha", TargetGeneration: 1,
			Source: WorkloadTransition{Name: "db", Kind: "Deployment", UID: "db", Generation: 1, Operation: "move", NodeIDs: []string{"local"}, Pods: []WorkloadTransitionPod{{Pod: "db-pod", NodeID: "local", PodUID: "pod-uid"}}}},
	}
	ready := 2
	k := phase2Store(t, func(req *http.Request) (*http.Response, error) {
		name := path.Base(req.URL.Path)
		if req.Method != "GET" {
			t.Fatal("unexpected mutation while awaiting readiness")
		}
		kind, n, available := "Deployment", 0, 0
		if name == "ha" {
			kind, n, available = "StatefulSet", 3, ready
		}
		return replicaScaleResponse(200, object{
			"kind":     kind,
			"metadata": object{"name": name, "namespace": "ns", "uid": name, "resourceVersion": "3", "generation": 2, "labels": object{modeOptIn: "move"}},
			"spec":     object{"replicas": n, "podManagementPolicy": "Parallel"},
			"status":   object{"observedGeneration": 2, "replicas": n, "updatedReplicas": n, "readyReplicas": available, "availableReplicas": available},
		}), nil
	}).Kube
	if phase, err := r.advance(t.Context(), k, nil); phase != "" || err != nil {
		t.Fatalf("partial roster: %q %v", phase, err)
	}
	ready = 3
	if phase, err := r.advance(t.Context(), k, nil); phase != "Succeeded" || err != nil {
		t.Fatalf("complete roster: %q %v", phase, err)
	}
	r.Metadata.Name = "another"
	if _, err := r.advance(t.Context(), k, nil); err == nil {
		t.Fatal("allowed request name mismatch")
	}
}

func TestModeController(t *testing.T) {
	for _, failure := range []string{"none", "missing", "sign", "early", "replaced", "conflict", "optout", "ignored-scale", "interrupted", "replacement-after-interrupt", "post-hold-drift"} {
		t.Run(failure, func(t *testing.T) {
			ctx := t.Context()
			local := false
			req := modeRequest{APIVersion: modeVersion, Kind: "RhizaModeTransition",
				Metadata: modeMetadata{Name: "move", Namespace: "ns", UID: "request", ResourceVersion: "1", Generation: 1},
				Spec:     modeSpec{Operation: "move", ClusterID: "cluster", SourceLocal: &local, Deployment: "db", StatefulSet: "ha", HAReplicas: 3, SourceNodeIDs: []string{"a", "b", "c"}}}
			stopped, exited, started, ready, signed := false, false, false, false, false
			holds := 0
			partial, cancel := context.WithCancel(ctx)
			defer cancel()
			pods := map[string]object{}
			for _, name := range []string{"ha-0", "ha-1", "ha-2"} {
				pods[name] = object{
					"metadata": object{"name": name, "namespace": "ns", "uid": name, "resourceVersion": "1", "labels": object{"app": "ha"}, "ownerReferences": []transitionOwner{{"apps/v1", "StatefulSet", "ha", "ha", true}}},
					"spec":     object{"restartPolicy": "Always", "containers": []object{{"name": "db"}}},
					"status":   object{"phase": "Running", "containerStatuses": []object{{"name": "db", "containerID": name, "ready": true, "restartCount": 0, "state": object{"running": object{}}}}},
				}
			}
			kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				name := path.Base(r.URL.Path)
				var out any
				switch name {
				case "rhizamodetransitions":
					out = object{"items": []modeRequest{req}}
				case "move":
					out = req
				case "status":
					var next modeRequest
					if err := json.NewDecoder(r.Body).Decode(&next); err != nil || next.Metadata.ResourceVersion != req.Metadata.ResourceVersion {
						t.Fatalf("bad status CAS: %v", err)
					}
					req = next
					req.Metadata.ResourceVersion += "1"
					out = req
				case "ha", "db":
					gen, n, kind := 1, 0, "Deployment"
					if name == "ha" {
						kind = "StatefulSet"
						n = 3
						if stopped {
							gen++
							n = 0
						}
					} else if started || failure == "early" && signed {
						gen++
						n = 1
					}
					uid, label := name, "move"
					if name == "db" && failure == "replaced" && stopped {
						uid = "other"
					}
					if failure == "optout" {
						label = ""
					}
					avail := n
					if started && !ready {
						avail = 0
					}
					replicas := n
					if name == "ha" && stopped && !started {
						for _, pod := range pods {
							if f := pod["metadata"].(object)["finalizers"]; f != nil && len(f.([]any)) > 0 {
								replicas = 3
								break
							}
						}
					}
					out = object{"kind": kind,
						"metadata": object{"name": name, "namespace": "ns", "uid": uid, "generation": gen, "resourceVersion": "37", "labels": object{modeOptIn: label}},
						"spec":     object{"replicas": n, "podManagementPolicy": "Parallel", "selector": object{"matchLabels": object{"app": name}}},
						"status":   object{"observedGeneration": gen, "replicas": replicas, "updatedReplicas": n, "readyReplicas": avail, "availableReplicas": avail}}
				case "scale":
					name = path.Base(path.Dir(r.URL.Path))
					var scale modeWorkload
					if err := json.NewDecoder(r.Body).Decode(&scale); err != nil || scale.Metadata.UID != name || scale.Metadata.ResourceVersion != "37" || scale.Spec.Replicas == nil {
						t.Fatalf("bad scale CAS: %v", err)
					}
					if failure == "conflict" {
						return replicaScaleResponse(409, object{}), nil
					}
					if name == "ha" {
						if stopped || req.Status.Phase != "Captured" || *scale.Spec.Replicas != 0 || holds != 3 || failure == "post-hold-drift" {
							t.Fatal("unsafe stop")
						}
						stopped = failure != "ignored-scale"
					} else {
						if started || !signed || req.Status.Phase != "Approved" || *scale.Spec.Replicas != 1 {
							t.Fatal("unsafe start")
						}
						started = true
					}
					if name == "ha" {
						out = object{"metadata": scale.Metadata, "spec": object{}}
					} else {
						out = scale
					}
				case "pods":
					items := []object{}
					for _, pod := range pods {
						items = append(items, pod)
					}
					if exited && failure == "missing" {
						items = items[:2]
					}
					out = object{"items": items}
				default:
					if pods[name] == nil {
						t.Fatalf("unexpected request %s", r.URL)
					}
					if r.Method == "PUT" {
						var update object
						if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
							t.Fatal(err)
						}
						if stopped && req.Status.Phase != "Approved" {
							t.Fatal("released before persisted approval")
						}
						if !stopped {
							if req.Status.Phase != "Captured" || len(req.Status.Source.Pods) != 3 || pods[name]["metadata"].(object)["uid"] != name {
								t.Fatal("hold before durable capture or on replacement")
							}
							holds++
						}
						pods[name]["metadata"].(object)["finalizers"] = update["metadata"].(object)["finalizers"]
						if !stopped && holds == 1 && (failure == "interrupted" || failure == "replacement-after-interrupt") {
							cancel()
							return nil, context.Canceled
						}
						if !stopped && holds == 3 && failure == "post-hold-drift" {
							pods["ha-0"]["metadata"].(object)["uid"] = "other"
						}
					}
					out = pods[name]
				}
				return replicaScaleResponse(200, out), nil
			}).Kube
			finalize := func(_ context.Context, cluster string, w WorkloadTransition) error {
				if !exited || signed || req.Status.Phase != "Signing" || cluster != "cluster" || len(w.Pods) != 3 || !slices.Equal(w.NodeIDs, req.Spec.SourceNodeIDs) {
					t.Fatal("unsafe approval")
				}
				if failure == "sign" {
					return errors.New("bad receipt")
				}
				signed = true
				return nil
			}
			if err := pollModes(ctx, kube, finalize); err != nil {
				t.Fatal(err)
			}
			step := func(phase string) {
				t.Helper()
				done, err := reconcileMode(ctx, kube, "move", finalize)
				if (err != nil) != (phase == "Failed") || done != (phase == "Succeeded") || req.Status.Phase != phase {
					t.Fatalf("want %s, got %s, done=%t err=%v", phase, req.Status.Phase, done, err)
				}
			}
			if failure == "interrupted" || failure == "replacement-after-interrupt" {
				if _, err := reconcileMode(partial, kube, "move", finalize); !errors.Is(err, context.Canceled) || req.Status.Phase != "Captured" || stopped || holds != 1 {
					t.Fatalf("partial hold: %s, %v", req.Status.Phase, err)
				}
				if failure == "replacement-after-interrupt" {
					pods["ha-1"]["metadata"].(object)["uid"] = "replacement"
					step("Failed")
					if stopped || holds != 1 {
						t.Fatal("accepted replacement roster")
					}
					return
				}
			}
			if failure == "optout" || failure == "conflict" || failure == "ignored-scale" || failure == "post-hold-drift" {
				step("Failed")
				return
			}
			step("Stopping")
			if failure == "replaced" {
				step("Failed")
				return
			}
			step("Stopping")
			for name, pod := range pods {
				pod["metadata"].(object)["deletionTimestamp"] = "now"
				status := pod["status"].(object)
				status["phase"] = "Succeeded"
				status["containerStatuses"].([]object)[0]["state"] = object{"terminated": object{"containerID": name, "exitCode": 0, "reason": "Completed"}}
			}
			exited = true
			if failure == "missing" || failure == "sign" {
				step("Failed")
				if signed {
					t.Fatal("unexpected signature")
				}
				return
			}
			step("Approved")
			if failure == "early" {
				step("Failed")
				return
			}
			step("Starting")
			step("Starting")
			ready = true
			step("Succeeded")
			step("Succeeded")
		})
	}
}
