package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

type incidentChecks struct{ testBeforeAckGuards }

func (incidentChecks) verifyActivationAccess(context.Context) error     { return nil }
func (incidentChecks) verifyTargetHostLiveAccess(context.Context) error { return nil }

const incidentPath = "/api/v1/namespaces/ns/services/sql"

func incidentClient(t *testing.T, handler http.HandlerFunc) *Kubernetes {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("operator"), 0600); err != nil {
		t.Fatal(err)
	}
	return &Kubernetes{Namespace: "ns", BaseURL: srv.URL, Client: srv.Client(), TokenFile: token}
}

func incidentService(uid string, annotations object) object {
	return object{"apiVersion": "v1", "kind": "Service",
		"metadata": object{"name": "sql", "namespace": "ns", "uid": "original", "resourceVersion": "7", "annotations": annotations},
		"spec":     object{"selector": object{guardClusterLabel: uid, guardGenerationLabel: "0"}}}
}

func TestGuardIncidentFinalQuorumResetsGrace(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	since := time.Now().Add(-time.Minute)
	svc := incidentService(ref.UID, object{guardSource: ref.UID, guardSuspect: since.Format(time.RFC3339Nano)})
	puts := make(chan object, 1)
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			var updated object
			if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
				t.Error(err)
			}
			puts <- updated
			return
		}
		live := incidentService(ref.UID, object{guardSource: ref.UID, guardSuspect: since.Format(time.RFC3339Nano), "other": "preserved"})
		asObject(live["metadata"])["resourceVersion"] = "8"
		_ = json.NewEncoder(w).Encode(live)
	})
	healthy := false
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{Quorum: healthy}, healthy
	}
	auto := &V1Alpha2AutomaticAttempt{Authority: a.Authority(), AdminToken: "admin", Policy: AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}, SuspectedSince: since}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: "incident", Target: stagedBeforeAckTarget(t, a.status), Automatic: auto,
		Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { healthy = true; return nil })}
	_, err = executeBeforeAckRecovery(ctx, store, bucket, req, probe)
	if !healthy || !errors.Is(err, errGuardObservationReset) {
		t.Fatalf("late sample: %v", err)
	}
	if err := clearGuardClock(ctx, k, incidentPath, svc); err != nil {
		t.Fatal(err)
	}
	select {
	case updated := <-puts:
		meta := asObject(updated["metadata"])
		ann := asObject(meta["annotations"])
		if meta["resourceVersion"] != "8" || ann["other"] != "preserved" || ann[guardSource] != nil || ann[guardSuspect] != nil {
			t.Fatal("stale clock or overwritten metadata")
		}
		auto.SuspectedSince, _ = time.Parse(time.RFC3339Nano, str(ann[guardSuspect]))
	default:
		t.Fatal("no clock reset")
	}
	healthy = false
	if err := req.authorize(ctx, store, a, probe); err == nil {
		t.Fatal("instant recovery after healthy sample")
	}
}

func TestGuardIncidentRecheck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		at     int32
		mutate func(object)
	}{
		{"replaced", 1, func(s object) { asObject(s["metadata"])["uid"] = "replacement" }},
		{"rerouted", 1, func(s object) { asObject(nested(s, "spec", "selector"))[guardClusterLabel] = "other" }},
		{"post-reservation", 2, func(s object) { asObject(s["metadata"])["uid"] = "replacement" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
			a, err := LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			service := func() object { return incidentService(ref.UID, object{}) }
			var gets atomic.Int32
			k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
				s := service()
				if gets.Add(1) >= tc.at {
					tc.mutate(s)
				}
				_ = json.NewEncoder(w).Encode(s)
			})
			g := &guardIntent{version: GuardOnlyVersion, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority(), guardChecks: incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}}
			if err := g.bind(service(), ref, nil); err != nil {
				t.Fatal(err)
			}
			req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: "incident", Target: stagedBeforeAckTarget(t, a.status), Guards: g}
			_, err = ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
			if err == nil || gets.Load() != tc.at {
				t.Fatalf("checks=%d: %v", gets.Load(), err)
			}
			after, err := LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil || hasV1Alpha2Transition(after.Transition()) != (tc.at == 2) {
				t.Fatalf("reservation: %v", err)
			}
			archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			if err := archive.CheckUnsealed(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.at == 2 {
				replacement := service()
				asObject(replacement["metadata"])["uid"] = "replacement"
				if err := g.bind(replacement, ref, after.Transition()); err == nil {
					t.Fatal("replacement accepted after reservation")
				}
				if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); err == nil {
					t.Fatal("replacement initiated a new seal")
				}
				if err := archive.CheckUnsealed(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestGuardIncidentSealedManualAdoption(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	svc := incidentService(ref.UID, object{})
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(svc) })
	g := &guardIntent{version: GuardOnlyVersion, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority(), guardChecks: incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}}
	if err := g.bind(svc, ref, nil); err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: g.requestID(ref), Target: stagedBeforeAckTarget(t, a.status), Guards: g}
	faulty := &lostSealResponseBucket{Bucket: bucket, head: prefix + "/archive/head.bin", fault: errors.New("lost seal response")}
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, faulty, req); !errors.Is(err, faulty.fault) {
		t.Fatalf("seal: %v", err)
	}
	reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil || a.Authority() != reserved.Authority() {
		t.Fatalf("authority changed: %v", err)
	}
	// Compare the entire original, not just the ID and fingerprint returned by Pending.
	if a.pending == nil || len(a.pending.OriginalSQL) == 0 || a.pending.Reservation == nil {
		t.Fatal("fixture lacks a reserved SQL original")
	}
	checkPending := func(snapshot V1Alpha2AdmissionSnapshot) {
		t.Helper()
		if !reflect.DeepEqual(a.pending, snapshot.pending) || !sameJSON(a.Evidence(), snapshot.Evidence()) {
			t.Fatal("seal or adoption changed the pending original, reservation or evidence")
		}
	}
	checkPending(reserved)
	restored := &guardIntent{version: GuardOnlyVersion, kube: k, path: incidentPath, sourceSpec: reserved.status.object["spec"], sourceAuthority: reserved.Authority(), guardChecks: g.guardChecks}
	replacement := incidentService(ref.UID, object{})
	asObject(replacement["metadata"])["uid"] = "replacement"
	if err := restored.bind(replacement, ref, reserved.Transition()); err == nil {
		t.Fatal("silent adoption")
	}
	if err := restored.bind(svc, ref, reserved.Transition()); err != nil {
		t.Fatal(err)
	}
	if restored.originalUID != "original" || restored.requestID(ref) != req.RequestID || restored.reservedTarget != req.Target.Ref.UID {
		t.Fatal("lost original reservation")
	}
	req.Guards = restored
	result, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, faulty, req)
	if err != nil || faulty.writes != 1 {
		t.Fatalf("resume: %v, HEAD writes=%d", err, faulty.writes)
	}
	if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
		t.Fatal(err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	checkPending(after)
}

func TestClearGuardClockWhenDisabled(t *testing.T) {
	ctx := t.Context()
	const clusterUID = "cluster-uid"
	since := time.Now().UTC().Format(time.RFC3339Nano)

	t.Run("noop without suspect annotation", func(t *testing.T) {
		svc := incidentService(clusterUID, object{"other": "preserved"})
		called := false
		k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
			called = true
			t.Errorf("unexpected HTTP %s %s", r.Method, r.URL.Path)
		})
		if err := clearGuardClockWhenDisabled(ctx, k, incidentPath, svc); err != nil {
			t.Fatal(err)
		}
		if called {
			t.Fatal("expected no API calls when quorum-lost-since is absent")
		}
	})

	t.Run("clears stale clock and preserves other annotations", func(t *testing.T) {
		svc := incidentService(clusterUID, object{guardSource: clusterUID, guardSuspect: since, "other": "preserved"})
		puts := make(chan object, 1)
		k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				var updated object
				if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
					t.Error(err)
				}
				puts <- updated
				return
			}
			live := incidentService(clusterUID, object{guardSource: clusterUID, guardSuspect: since, "other": "preserved"})
			asObject(live["metadata"])["resourceVersion"] = "12"
			_ = json.NewEncoder(w).Encode(live)
		})
		if err := clearGuardClockWhenDisabled(ctx, k, incidentPath, svc); err != nil {
			t.Fatal(err)
		}
		select {
		case updated := <-puts:
			meta := asObject(updated["metadata"])
			ann := asObject(meta["annotations"])
			if meta["resourceVersion"] != "12" || ann["other"] != "preserved" || ann[guardSource] != nil || ann[guardSuspect] != nil {
				t.Fatalf("unexpected updated metadata: %+v", meta)
			}
		default:
			t.Fatal("expected PUT clearing stale quorum-lost-since")
		}
	})
}
