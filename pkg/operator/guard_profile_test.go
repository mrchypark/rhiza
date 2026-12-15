package operator

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func testGuardProfile() V1Alpha2RuntimeProfile {
	p := phase9RuntimeProfile()
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("1", 64)
	p.Storage.ObjStoreDurability = types.ObjectStoreDurabilityBeforeAck
	p.GuardOnly = &V1Alpha2GuardOnlyProfile{Version: GuardOnlyVersion, WriterImage: "example.com/host@sha256:" + strings.Repeat("2", 64), Service: "public-sql", Policy: AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}}
	p.GuardOnly.SQLSecret = &V1Alpha2GuardSQLSecret{Name: "sql-only", Key: "token", UID: "sql-secret-uid", SHA256: strings.Repeat("a", 64)}
	return p
}

func TestGuardOnlyCannotUpgradeLegacyAssignment(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "test", UID: "uid"}
	p := testGuardProfile()
	plan, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	guarded, pin, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, GuardOnlyVersion)
	if err != nil || !guarded || pin != ([32]byte{}) {
		t.Fatalf("guarded genesis: %v", err)
	}
	legacy := p
	legacy.GuardOnly = nil
	old, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", legacy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if old.AssignmentID == plan.AssignmentID || old.PhysicalBinding == plan.PhysicalBinding {
		t.Fatal("legacy namespace reused")
	}
	if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, old, GuardOnlyVersion); err == nil {
		t.Fatal("legacy upgraded")
	}
	if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, legacy, plan, ""); err == nil {
		t.Fatal("guard removed")
	}
	if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, ""); err == nil {
		t.Fatal("missing env accepted")
	}
	ref.Name = guardTargetPrefix + "next"
	plan, _, err = BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, GuardOnlyVersion); err == nil {
		t.Fatal("replacement without pin accepted")
	}
}

func TestGuardWriterContract(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "test", UID: "uid"}
	p := testGuardProfile()
	spec, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "app", Image: p.GuardOnly.WriterImage}})
	if err != nil {
		t.Fatal(err)
	}
	var want object
	if err := json.Unmarshal(mustMarshal(spec), &want); err != nil {
		t.Fatal(err)
	}
	if err := checkGuardPod(want, want); err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(object){
		func(pod object) { pod["containers"] = append(list(pod["containers"]), object{"name": "other"}) },
		func(pod object) { asObject(list(pod["containers"])[0])["image"] = "host:legacy" },
		func(pod object) { asObject(list(pod["containers"])[0])["env"] = nil },
		func(pod object) { pod["initContainers"] = nil },
		func(pod object) {
			for _, entry := range list(pod["volumes"]) {
				v := asObject(entry)
				if v["name"] == V1Alpha2GuardSQLSecretVolume {
					asObject(v["secret"])["secretName"] = "other"
				}
			}
		},
	} {
		var live object
		if err := json.Unmarshal(mustMarshal(spec), &live); err != nil {
			t.Fatal(err)
		}
		alter(live)
		if err := checkGuardPod(live, want); err == nil {
			t.Fatal("unknown writer accepted")
		}
	}
	for _, alter := range []func(*V1Alpha2RuntimeProfile){
		func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreDurability = types.ObjectStoreDurabilityAsync },
		func(p *V1Alpha2RuntimeProfile) { p.EmbeddedRuntime = true },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.WriterImage = "host:latest" },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.Version = "legacy" },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.SQLSecret = nil },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.SQLSecret.Name = p.ProfileSecretName },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.SQLSecret.UID = "" },
		func(p *V1Alpha2RuntimeProfile) { p.GuardOnly.SQLSecret.SHA256 = "bad" },
	} {
		q := testGuardProfile()
		alter(&q)
		if err := validateGuardProfile(q); err == nil {
			t.Fatal("invalid profile accepted")
		}
	}
}

func TestGuardAdminBearerValidatedAtAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, token string
		valid       bool
	}{
		{"short printable", "a", true}, {"max bytes", strings.Repeat("a", 4096), true},
		{"empty", "", false}, {"space", "valid token", false}, {"tab", "valid\ttoken", false},
		{"newline", "valid\ntoken", false}, {"non-ascii", "valid한글", false}, {"over limit", strings.Repeat("a", 4097), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testGuardProfile()
			p.Storage.AdminToken = tc.token
			_, _, err := BuildV1Alpha2RuntimePlan(V1Alpha2ClusterRef{UID: "uid"}, "logical", "deployment", p, nil)
			if (err == nil) != tc.valid {
				t.Fatalf("admission valid=%t error=%v", tc.valid, err)
			}
			if ValidGuardBearerToken(tc.token) != tc.valid {
				t.Fatal("host credential validation differs")
			}
			wire, marshalErr := json.Marshal(p)
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			_, decodeErr := DecodeV1Alpha2RuntimeProfile(strings.NewReader(string(wire)))
			if (decodeErr == nil) != tc.valid {
				t.Fatalf("profile decode valid=%t error=%v", tc.valid, decodeErr)
			}
		})
	}
}

func TestAsyncGuardAdminBearerPolicyUnchanged(t *testing.T) {
	for _, token := range []string{"valid token", strings.Repeat("a", 4097)} {
		p := asyncGuardProfile()
		p.Storage.AdminToken = token
		if err := validateGuardProfile(p); err != nil {
			t.Fatalf("async policy changed: %v", err)
		}
	}
}

func TestGuardAssignmentBindsSQLSecretAcrossTargets(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "source", UID: "source-uid"}
	p := testGuardProfile()
	before, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*V1Alpha2GuardSQLSecret){
		func(s *V1Alpha2GuardSQLSecret) { s.Name = "other" },
		func(s *V1Alpha2GuardSQLSecret) { s.Key = "other" },
		func(s *V1Alpha2GuardSQLSecret) { s.UID = "recreated" },
		func(s *V1Alpha2GuardSQLSecret) { s.SHA256 = strings.Repeat("b", 64) },
	} {
		other := testGuardProfile()
		alter(other.GuardOnly.SQLSecret)
		after, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", other, nil)
		if err != nil || before.AssignmentID == after.AssignmentID {
			t.Fatalf("binding not reflected in assignment: %v", err)
		}
		if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, other, before, GuardOnlyVersion); err == nil {
			t.Fatal("mismatched secret accepted for source")
		}
	}
	target := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "target", UID: "target-uid"}
	plan, _, err := BuildV1Alpha2RuntimePlan(target, "logical", "target-dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(object{"metadata": object{"name": guardPinName(target), "namespace": target.Namespace}, "immutable": true, "data": object{"assignment": hashJSON(plan), "anchor": strings.Repeat("1", 64)}})
	})
	if ok, _, err := ManagedGenerationGuard(t.Context(), k, target, p, plan, GuardOnlyVersion); err != nil || !ok {
		t.Fatalf("target anchor rejected: %v", err)
	}
	changed := testGuardProfile()
	changed.GuardOnly.SQLSecret.UID = "recreated"
	if _, _, err := ManagedGenerationGuard(t.Context(), k, target, changed, plan, GuardOnlyVersion); err == nil {
		t.Fatal("target accepted replaced SQL Secret identity")
	}
}

func TestGuardServiceRequiresExactControlledSelector(t *testing.T) {
	selector := object{guardClusterLabel: "uid", guardGenerationLabel: "0"}
	svc := object{"spec": object{"selector": selector}}
	if !guardSelector(svc, "uid") || guardSelector(svc, "other") {
		t.Fatal("service binding mismatch")
	}
	selector["app"] = "other"
	if guardSelector(svc, "uid") {
		t.Fatal("ambiguous selector accepted")
	}
}
