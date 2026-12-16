package operator

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func replicaRefreshFixture(t *testing.T) (*replicaScaleTestServer, V1Alpha2ReplicaStep) {
	t.Helper()
	cluster, authority, name := replicaScaleFixture(t)
	step := V1Alpha2ReplicaStep{Generation: authority.Generation, DeploymentUID: authority.Binding.DeploymentUID, DeploymentResourceVersion: "91", ConfigID: 1, From: 3, To: 4, ExpiresAt: time.Now().Add(time.Minute)}
	asObject(cluster["status"])["replicaStep"] = step
	s, _ := replicaScaleServerFor(t, cluster, name)
	status := asObject(s.deployment["status"])
	status["replicas"], status["readyReplicas"], status["updatedReplicas"] = 3, 3, 3
	status["observedGeneration"] = nested(s.deployment, "metadata", "generation")
	return s, step
}

func TestReplicaScaleRefreshAfterHostReapproval(t *testing.T) {
	s, step := replicaRefreshFixture(t)
	// The controller has read approval 91. A Deployment status update changes
	// only RV, and the Host reapproves the same intent before the workload GET.
	refreshed := false
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if !refreshed && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/") {
			refreshed = true
			asObject(s.deployment["metadata"])["resourceVersion"] = "92"
			asObject(s.deployment["status"])["availableReplicas"] = 3
			step.DeploymentResourceVersion = "92"
			asObject(s.cluster["status"])["replicaStep"] = step
			meta := asObject(s.cluster["metadata"])
			meta["resourceVersion"] = replicaScaleNextVersion(t, str(meta["resourceVersion"]))
		}
		return s.roundTrip(r)
	})
	if err := ReconcileV1Alpha2ReplicaScale(t.Context(), store, phase2Ref); err != nil {
		t.Fatalf("fresh Host approval after status churn: %v", err)
	}
	if !refreshed || s.scalePuts != 1 || number(nested(s.deployment, "spec", "replicas")) != 4 {
		t.Fatalf("refresh=%t scale writes=%d", refreshed, s.scalePuts)
	}
}

func TestReplicaScaleRefreshAfterHostReapprovalWithReadinessDip(t *testing.T) {
	s, step := replicaRefreshFixture(t)
	asObject(s.deployment["status"])["readyReplicas"] = 2
	refreshed := false
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if !refreshed && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/") {
			refreshed = true
			asObject(s.deployment["metadata"])["resourceVersion"] = "92"
			step.DeploymentResourceVersion = "92"
			asObject(s.cluster["status"])["replicaStep"] = step
			meta := asObject(s.cluster["metadata"])
			meta["resourceVersion"] = replicaScaleNextVersion(t, str(meta["resourceVersion"]))
		}
		return s.roundTrip(r)
	})
	if err := ReconcileV1Alpha2ReplicaScale(t.Context(), store, phase2Ref); err != nil {
		t.Fatalf("Host renewal while a Ready probe dips: %v", err)
	}
	if !refreshed || s.scalePuts != 1 || number(nested(s.deployment, "spec", "replicas")) != 4 {
		t.Fatalf("refresh=%t scale writes=%d", refreshed, s.scalePuts)
	}
}

func TestReplicaScaleRecoversExpiredStepAfterHostRenewal(t *testing.T) {
	s, step := replicaRefreshFixture(t)
	step.ExpiresAt = time.Now().Add(-time.Second)
	asObject(s.cluster["status"])["replicaStep"] = step
	workloadSeen, renewed := false, false
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/") {
			workloadSeen = true
		}
		if workloadSeen && !renewed && r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/rhizaclusters/") {
			renewed = true
			step.ExpiresAt = time.Now().Add(time.Minute)
			asObject(s.cluster["status"])["replicaStep"] = step
			meta := asObject(s.cluster["metadata"])
			meta["resourceVersion"] = replicaScaleNextVersion(t, str(meta["resourceVersion"]))
		}
		return s.roundTrip(r)
	})
	if err := ReconcileV1Alpha2ReplicaScale(t.Context(), store, phase2Ref); err != nil {
		t.Fatalf("expired step after Host renewal: %v", err)
	}
	if !renewed || s.scalePuts != 1 || number(nested(s.deployment, "spec", "replicas")) != 4 {
		t.Fatalf("renewed=%t scale writes=%d", renewed, s.scalePuts)
	}
}

func TestReplicaScaleRefreshGuards(t *testing.T) {
	for _, tc := range []string{"count", "expired", "revision", "replacement", "transition", "changed-config", "withdrawn", "workload-changed", "conflict"} {
		t.Run(tc, func(t *testing.T) {
			s, step := replicaRefreshFixture(t)
			wantError := ""
			switch tc {
			case "count":
				asObject(s.deployment["spec"])["replicas"] = 5
				wantError = "prior count changed"
			case "expired":
				step.ExpiresAt = time.Now().Add(-time.Minute)
				wantError = "expired"
			case "revision":
				asObject(s.deployment["metadata"])["resourceVersion"] = "92"
				wantError = "revision changed"
			case "replacement":
				asObject(s.deployment["metadata"])["uid"] = "other"
			case "transition":
				asObject(nested(s.cluster, "status", "authority"))["transition"] = map[string]any{"id": "repair"}
			}
			asObject(s.cluster["status"])["replicaStep"] = step
			attempts := 0
			workloadGets := 0
			rereadApproval := false
			refresh := tc == "changed-config" || tc == "withdrawn" || tc == "workload-changed"
			store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				if workloadGets > 0 && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/rhizaclusters/"+phase2Ref.Name) {
					rereadApproval = true
				}
				if refresh && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/apps/v1/") {
					workloadGets++
					if workloadGets == 1 {
						asObject(s.deployment["metadata"])["resourceVersion"] = "92"
						step.DeploymentResourceVersion = "92"
						if tc == "changed-config" {
							step.ConfigID++
						}
						status := asObject(s.cluster["status"])
						if tc == "withdrawn" {
							delete(status, "replicaStep")
						} else {
							status["replicaStep"] = step
						}
						meta := asObject(s.cluster["metadata"])
						meta["resourceVersion"] = replicaScaleNextVersion(t, str(meta["resourceVersion"]))
					} else if tc == "workload-changed" {
						asObject(s.deployment["metadata"])["resourceVersion"] = "93"
						asObject(s.deployment["status"])["readyReplicas"] = 2
					}
				}
				if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/scale") {
					attempts++
					if tc == "conflict" {
						asObject(s.deployment["metadata"])["resourceVersion"] = "92"
						asObject(s.deployment["spec"])["replicas"] = 5
					}
				}
				return s.roundTrip(r)
			})
			err := ReconcileV1Alpha2ReplicaScale(t.Context(), store, phase2Ref)
			want := 0
			if tc == "conflict" {
				want = 1
			}
			if err == nil || !strings.Contains(err.Error(), wantError) || s.scalePuts != 0 || attempts != want {
				t.Fatalf("error=%v want substring=%q attempts=%d committed=%d", err, wantError, attempts, s.scalePuts)
			}
			if refresh && workloadGets == 0 || tc == "workload-changed" && workloadGets < 2 {
				t.Fatalf("change not exercised: workload GETs=%d", workloadGets)
			}
			if refresh && !rereadApproval {
				t.Fatal("Host approval not re-read after workload revision changed")
			}
		})
	}
}
