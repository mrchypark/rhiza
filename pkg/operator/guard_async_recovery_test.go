package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func asyncGuardProfile() V1Alpha2RuntimeProfile {
	p := testGuardProfile()
	p.Storage.ObjStoreDurability = types.ObjectStoreDurabilityAsync
	p.GuardOnly.Version = AsyncGuardVersion
	p.GuardOnly.Policy.AllowDataLoss = true
	return p
}

func TestAsyncGuardRetainsOriginalAssignmentAndNoSQLSecret(t *testing.T) {
	p := asyncGuardProfile()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "async", UID: "target-uid"}
	plan, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	g := p.GuardOnly
	want := guardAssignmentPrefix + hashJSON([]string{g.Version, ref.Namespace, ref.Name, ref.UID, "dep", p.InitImage, g.WriterImage, p.ProfileSecretName, p.ApplicationProtocol, g.Service, "embedded-v1"})
	if plan.AssignmentID != want {
		t.Fatal("async assignment changed")
	}
	pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "sql", Image: g.WriterImage, Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}}, ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080, Path: "/readyz"}}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, vol := range pod["volumes"].([]any) {
		if asObject(vol)["name"] == "rhiza-sql-credential" {
			t.Fatal("async acquired SQL secret mount")
		}
	}
	args := pod["initContainers"].([]map[string]any)[0]["args"].([]string)
	for _, arg := range args {
		if arg == "--guard-sql-secret" {
			t.Fatal("async acquired SQL secret preflight")
		}
	}
}

func TestGuardAsyncProfileAndStagedEnv(t *testing.T) {
	ctx := t.Context()
	for _, change := range []func(*V1Alpha2RuntimeProfile){
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.Policy.AllowDataLoss = false },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.Version = GuardOnlyVersion },
		func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreDurability = types.ObjectStoreDurabilityBeforeAck },
		func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreDurability = "" },
	} {
		p := asyncGuardProfile()
		change(&p)
		if validateGuardProfile(p) == nil {
			t.Fatal("unsafe Async combination")
		}
	}
	p := asyncGuardProfile()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "source", UID: "source-uid"}
	plan, boot, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil || boot.Durability != types.ObjectStoreDurabilityAsync {
		t.Fatalf("bootstrap: %v", err)
	}
	if _, _, err := ManagedGenerationGuard(ctx, nil, ref, p, plan, GuardOnlyVersion); err == nil {
		t.Fatal("wrong guard env")
	}
	if ok, _, err := ManagedGenerationGuard(ctx, nil, ref, p, plan, AsyncGuardVersion); err != nil || !ok {
		t.Fatalf("original: %v", err)
	}
	legacy := p
	legacy.GuardOnly = nil
	old, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", legacy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ManagedGenerationGuard(ctx, nil, ref, p, old, AsyncGuardVersion); err == nil {
		t.Fatal("upgraded unguarded deployment")
	}
	ref.Name = guardTargetPrefix + "test"
	ref.UID = "target-uid"
	plan, _, err = BuildV1Alpha2RuntimePlan(ref, "logical", "dep2", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "sql", Image: p.GuardOnly.WriterImage}})
	if err != nil {
		t.Fatal(err)
	}
	var pod object
	if err := json.Unmarshal(mustMarshal(spec), &pod); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, entry := range list(asObject(list(pod["containers"])[0])["env"]) {
		if asObject(entry)["name"] == GenerationGuardEnv && asObject(entry)["value"] == AsyncGuardVersion {
			n++
		}
	}
	if n != 1 {
		t.Fatal("wrong staged guard")
	}
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(object{"metadata": object{"name": guardPinName(ref), "namespace": ref.Namespace}, "immutable": true,
			"data": object{"assignment": hashJSON(plan), "anchor": strings.Repeat("1", 64)}})
	})
	if ok, pin, err := ManagedGenerationGuard(ctx, k, ref, p, plan, AsyncGuardVersion); err != nil || !ok || pin[0] != 0x11 {
		t.Fatalf("target pin: %v", err)
	}
}

func TestGuardAsyncTargetHealth(t *testing.T) {
	pods := []object{}
	target := V1Alpha2BeforeAckTarget{Bootstrap: V1Alpha2BootstrapPlan{Durability: types.ObjectStoreDurabilityAsync}}
	for _, id := range []string{"one", "two", "three"} {
		pods = append(pods, runningGuardTestPod(id))
		target.Bootstrap.Members = append(target.Bootstrap.Members, V1Alpha2BootstrapMember{PodUID: id})
	}
	for _, durability := range []string{"async", "before-ack", ""} {
		probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
			return network.VoterRecoveryStatus{Quorum: true, Ready: true, Durability: durability, CertifiedTip: 3, AppliedTip: 2}, true
		}
		if err := checkGuardTargetReady(t.Context(), pods, target, "admin", 2, probe); (err == nil) != (durability == "async") {
			t.Fatalf("durability=%q err=%v", durability, err)
		}
		if err := checkGuardTargetReady(t.Context(), pods, target, "admin", 3, probe); err == nil {
			t.Fatal("unapplied cut accepted")
		}
	}
}

func TestGuardMembershipMismatchBeforeReservation(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, cluster, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: "mismatch", Target: stagedBeforeAckTarget(t, a.status),
		Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })}
	record := recovery.NewMembershipRecord(path.Base(prefix), cluster.Members, "async")
	if err := bucket.Upload(ctx, path.Join(prefix, "voters", "membership.json"), strings.NewReader(string(mustMarshal(record)))); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); err == nil || !strings.Contains(err.Error(), "preflight immutable managed source") {
		t.Fatalf("unexpected preflight: %v", err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil || hasV1Alpha2Transition(after.Transition()) {
		t.Fatalf("reserved despite invalid membership: %v", err)
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.CheckUnsealed(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestGuardRecoveryPreservesArchiveCodec(t *testing.T) {
	for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityAsync} {
		for _, codec := range []string{recovery.ArchiveCodecS2, recovery.ArchiveCodecInlineS2} {
			t.Run(string(mode)+"/"+codec, func(t *testing.T) {
				ctx := t.Context()
				store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithCodec(t, mode, codec)
				a, err := LoadV1Alpha2Admission(ctx, store, ref)
				if err != nil {
					t.Fatal(err)
				}
				svc := incidentService(ref.UID, object{guardManual: ref.UID})
				k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(svc) })
				checks := incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}
				g := &guardIntent{archiveCodec: codec, version: guardVersionFor(mode), guardChecks: checks, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority()}
				if err := g.bind(svc, ref, nil); err != nil {
					t.Fatal(err)
				}
				req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: g.requestID(ref), Target: stagedBeforeAckTarget(t, a.status), Guards: g}
				result, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
				if err != nil {
					t.Fatal(err)
				}
				if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
					t.Fatal(err)
				}
				g.archiveCodec = ""
				if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err == nil {
					t.Fatal("accepted recovery with changed archive format")
				}
			})
		}
	}
}

func TestGuardAsyncPublishedCut(t *testing.T) {
	for _, mode := range []string{"manual", "automatic"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var published uint64
			store, ref, bucket, prefix, _, replicas := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityAsync, func(m *recovery.Manager, c *quepaxa.Core) {
				published = uint64(m.Tip())
				if _, _, err := c.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{9})); err != nil || uint64(c.Tip()) <= published {
					t.Fatalf("unpublished tail: %v", err)
				}
			})
			a, err := LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			annotations := object{}
			if mode == "manual" {
				annotations[guardManual] = ref.UID
			}
			svc := incidentService(ref.UID, annotations)
			k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(svc) })
			checks := incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}
			g := &guardIntent{version: AsyncGuardVersion, guardChecks: checks, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority()}
			if err := g.bind(svc, ref, nil); err != nil {
				t.Fatal(err)
			}
			req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: g.requestID(ref), Target: stagedBeforeAckTarget(t, a.status), Guards: checks}
			if _, err := req.bindTarget(a); err == nil {
				t.Fatal("generic BeforeAck verifier authorized Async")
			}
			req.Guards = g
			mixed := req
			mixed.Target.Bootstrap.Durability = types.ObjectStoreDurabilityBeforeAck
			if _, err := mixed.bindTarget(a); err == nil {
				t.Fatal("mixed durability")
			}
			if mode == "automatic" {
				req.Automatic = &V1Alpha2AutomaticAttempt{Authority: a.Authority(), AdminToken: "admin", Policy: asyncGuardProfile().GuardOnly.Policy, SuspectedSince: time.Now().Add(-time.Minute)}
			}
			probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
				return network.VoterRecoveryStatus{}, false
			}
			faulty := &lostSealResponseBucket{Bucket: bucket, head: prefix + "/archive/head.bin", fault: errors.New("lost seal")}
			if _, err := executeBeforeAckRecovery(ctx, store, faulty, req, probe); !errors.Is(err, faulty.fault) {
				t.Fatalf("seal: %v", err)
			}
			reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			var fields object
			if err := json.Unmarshal(reserved.Transition(), &fields); err != nil || fields["guardVersion"] != AsyncGuardVersion || fields["acceptedUnpublishedTailLoss"] != true || fields["durability"] != "async" {
				t.Fatalf("missing loss receipt: %v", err)
			}
			resume := *g
			if err := resume.bind(svc, ref, reserved.Transition()); err != nil {
				t.Fatal(err)
			}
			fields["acceptedUnpublishedTailLoss"] = false
			bad := resume
			if err := bad.bind(svc, ref, mustMarshal(fields)); err == nil {
				t.Fatal("loss acceptance removed")
			}
			req.Guards = &resume
			req.Automatic = nil
			result, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, faulty, req)
			if err != nil {
				t.Fatalf("resume Async fork: %v", err)
			}
			if result.Cut.Tip != published || faulty.writes != 1 || replicas() != 3 || !strings.HasPrefix(result.OperationID, "managed-async/v1/") {
				t.Fatal("wrong cut, reseal or physical shutdown")
			}
			if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
				t.Fatal(err)
			}
		})
	}
}
