package operator

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestV1Alpha2ClusterExplicitApplicationProtocols(t *testing.T) {
	for _, protocol := range []string{"", types.ManagedApplicationProtocolSQLKV, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedRequestApplicationProtocol, sqlpolicy.ManagedGraphRequestApplicationProtocol, "rhiza-managed-request/v2", "rhiza-managed-graph/v1", "unknown"} {
		c := phase1Cluster()
		create := "Create"
		c.Spec.GenesisIntent, c.Spec.ApplicationProtocol = &create, protocol
		valid := protocol == "" || protocol == types.ManagedApplicationProtocolSQLKV || protocol == sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol || protocol == sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
		if err := ValidateV1Alpha2Cluster(c); (err == nil) != valid {
			t.Fatalf("protocol=%q valid=%t error=%v", protocol, valid, err)
		}
		if protocol != "" && valid {
			c.Spec.GenesisIntent = nil
			if err := ValidateV1Alpha2Cluster(c); err == nil {
				t.Fatalf("explicit protocol %q accepted without new genesis intent", protocol)
			}
		}
	}
}

func phase1Int32(v int32) *int32 { return &v }
func phase1Int64(v int64) *int64 { return &v }

func phase1Recovery() V1Alpha2Recovery {
	return V1Alpha2Recovery{APIVersion: V1Alpha2APIVersion, Kind: "RhizaRecovery", Spec: V1Alpha2RecoverySpec{Target: V1Alpha2Target{Name: "cluster", UID: "uid"}, ExpectedGeneration: 1}}
}

func phase1Cluster() V1Alpha2Cluster {
	return V1Alpha2Cluster{APIVersion: V1Alpha2APIVersion, Kind: "RhizaCluster", Spec: V1Alpha2ClusterSpec{LogicalID: "cluster", Replicas: phase1Int32(3), Workload: V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: []V1Alpha2Container{{Name: "app", Image: "image"}}}}}}}
}

func TestNoPVCSidecarUpdates(t *testing.T) {
	app := V1Alpha2Container{Name: "app", Image: "app:v1", Ports: []V1Alpha2ContainerPort{{Name: "peer-quic", Protocol: "UDP", ContainerPort: 9090}}}
	legacy := V1Alpha2Container{Name: "logs", Image: "logs:v1"}
	metrics := V1Alpha2Container{Name: "metrics", Image: "metrics@sha256:" + strings.Repeat("a", 64)}
	cluster := func(containers ...V1Alpha2Container) V1Alpha2Cluster {
		c := phase1Cluster()
		c.Spec.Workload.PodTemplate.Spec.Containers = containers
		return c
	}
	old := cluster(app, legacy, metrics)
	newSidecar := V1Alpha2Container{Name: "proxy", Image: metrics.Image}
	tag := V1Alpha2Container{Name: "proxy", Image: legacy.Image}
	changed := legacy
	changed.Args = []string{"--debug"}
	peer := newSidecar
	peer.Ports = app.Ports
	for _, tc := range []struct {
		name  string
		next  V1Alpha2Cluster
		valid bool
	}{
		{"add", cluster(app, legacy, metrics, newSidecar), true},
		{"remove", cluster(app, legacy), true},
		{"remove all", cluster(app), true},
		{"rename", cluster(app, legacy, newSidecar), true},
		{"reorder", cluster(app, metrics, legacy), true},
		{"modify", cluster(app, changed, metrics), true},
		{"promote", cluster(metrics, app, legacy), false},
		{"duplicate", cluster(app, metrics, metrics), false},
		{"rename tag", cluster(app, tag, metrics), false},
		{"add tag", cluster(app, legacy, metrics, tag), false},
		{"add peer", cluster(app, legacy, metrics, peer), false},
		{"remove peer", cluster(V1Alpha2Container{Name: app.Name, Image: app.Image}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateV1Alpha2ClusterUpdate(old, tc.next); (err == nil) != tc.valid {
				t.Fatalf("want valid=%v, got %v", tc.valid, err)
			}
		})
	}
}

func TestPhase1RecoveryValidation(t *testing.T) {
	tests := []struct {
		name    string
		change  func(*V1Alpha2Recovery)
		wantErr bool
	}{
		{"valid", func(*V1Alpha2Recovery) {}, false},
		{"version", func(r *V1Alpha2Recovery) { r.APIVersion = "v1alpha1" }, true},
		{"kind", func(r *V1Alpha2Recovery) { r.Kind = "RhizaCluster" }, true},
		{"missing name", func(r *V1Alpha2Recovery) { r.Spec.Target.Name = "" }, true},
		{"missing uid", func(r *V1Alpha2Recovery) { r.Spec.Target.UID = "" }, true},
		{"invalid target dots", func(r *V1Alpha2Recovery) { r.Spec.Target.Name = "a..b" }, true},
		{"uid nbsp", func(r *V1Alpha2Recovery) { r.Spec.Target.UID = "\u00a0" }, true},
		{"uid em space", func(r *V1Alpha2Recovery) { r.Spec.Target.UID = "\u2003" }, true},
		{"uid unicode", func(r *V1Alpha2Recovery) { r.Spec.Target.UID = "\u00a0한\u2003" }, false},
		{"zero backoff", func(r *V1Alpha2Recovery) { r.Spec.BackoffLimit = phase1Int32(0) }, false},
		{"negative backoff", func(r *V1Alpha2Recovery) { r.Spec.BackoffLimit = phase1Int32(-1) }, true},
		{"zero deadline", func(r *V1Alpha2Recovery) { r.Spec.ActiveDeadlineSeconds = phase1Int64(0) }, true},
		{"negative ttl", func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(-1) }, true},
		{"zero ttl", func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(0) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := phase1Recovery()
			tt.change(&r)
			if err := ValidateV1Alpha2Recovery(r); (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestPhase1RecoveryUpdates(t *testing.T) {
	tests := []struct {
		name      string
		old, next func(*V1Alpha2Recovery)
		wantErr   bool
	}{
		{"old version", func(r *V1Alpha2Recovery) { r.APIVersion = "rhiza.mrchypark.dev/v1alpha1" }, nil, true},
		{"old kind", func(r *V1Alpha2Recovery) { r.Kind = "RhizaCluster" }, nil, true},
		{"target name", nil, func(r *V1Alpha2Recovery) { r.Spec.Target.Name = "other" }, true},
		{"target uid", nil, func(r *V1Alpha2Recovery) { r.Spec.Target.UID = "other" }, true},
		{"generation", nil, func(r *V1Alpha2Recovery) { r.Spec.ExpectedGeneration++ }, true},
		{"default backoff to six", nil, func(r *V1Alpha2Recovery) { r.Spec.BackoffLimit = phase1Int32(6) }, false},
		{"six to default backoff", func(r *V1Alpha2Recovery) { r.Spec.BackoffLimit = phase1Int32(6) }, nil, false},
		{"backoff change", nil, func(r *V1Alpha2Recovery) { r.Spec.BackoffLimit = phase1Int32(0) }, true},
		{"unlimited to finite", nil, func(r *V1Alpha2Recovery) { r.Spec.ActiveDeadlineSeconds = phase1Int64(60) }, true},
		{"finite to unlimited", func(r *V1Alpha2Recovery) { r.Spec.ActiveDeadlineSeconds = phase1Int64(60) }, nil, true},
		{"finite deadline change", func(r *V1Alpha2Recovery) { r.Spec.ActiveDeadlineSeconds = phase1Int64(60) }, func(r *V1Alpha2Recovery) { r.Spec.ActiveDeadlineSeconds = phase1Int64(61) }, true},
		{"ttl add zero", nil, func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(0) }, false},
		{"ttl remove", func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(1) }, nil, false},
		{"ttl change", func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(1) }, func(r *V1Alpha2Recovery) { r.Spec.TTLSecondsAfterFinished = phase1Int64(2) }, false},
		{"metadata and status", nil, func(r *V1Alpha2Recovery) {
			r.Metadata = map[string]json.RawMessage{"labels": json.RawMessage(`{"key":"value"}`)}
			r.Status = json.RawMessage(`{"phase":"Complete"}`)
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old, next := phase1Recovery(), phase1Recovery()
			if tt.old != nil {
				tt.old(&old)
			}
			if tt.next != nil {
				tt.next(&next)
			}
			if err := ValidateV1Alpha2RecoveryUpdate(old, next); (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestPhase1ClusterValidation(t *testing.T) {
	containers := func(count int) func(*V1Alpha2Cluster) {
		return func(c *V1Alpha2Cluster) {
			c.Spec.Workload.PodTemplate.Spec.Containers = make([]V1Alpha2Container, count)
			for i := range c.Spec.Workload.PodTemplate.Spec.Containers {
				c.Spec.Workload.PodTemplate.Spec.Containers[i] = V1Alpha2Container{Name: fmt.Sprintf("app-%d", i), Image: fmt.Sprintf("image-%d", i)}
			}
		}
	}
	tests := []struct {
		name    string
		change  func(*V1Alpha2Cluster)
		wantErr bool
	}{
		{"valid", func(*V1Alpha2Cluster) {}, false}, {"version", func(c *V1Alpha2Cluster) { c.APIVersion = "v1alpha1" }, true}, {"kind", func(c *V1Alpha2Cluster) { c.Kind = "RhizaRecovery" }, true},
		{"missing replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = nil }, true},
		{"external replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(4) }, false},
		{"two replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(2) }, true},
		{"64 replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(64) }, false},
		{"65 replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(65) }, true},
		{"64 containers", containers(64), false}, {"65 containers", containers(65), true},
		{"2048 character image", func(c *V1Alpha2Cluster) {
			c.Spec.Workload.PodTemplate.Spec.Containers[0].Image = strings.Repeat("a", 2048)
		}, false},
		{"2049 character image", func(c *V1Alpha2Cluster) {
			c.Spec.Workload.PodTemplate.Spec.Containers[0].Image = strings.Repeat("a", 2049)
		}, true},
		{"off", func(c *V1Alpha2Cluster) { c.Spec.AutomaticRecovery = "OFF" }, false}, {"A", func(c *V1Alpha2Cluster) { c.Spec.AutomaticRecovery = "A" }, false}, {"B", func(c *V1Alpha2Cluster) { c.Spec.AutomaticRecovery = "B" }, false}, {"unknown automatic", func(c *V1Alpha2Cluster) { c.Spec.AutomaticRecovery = "C" }, true},
		{"orphan", func(c *V1Alpha2Cluster) { c.Spec.DeletionPolicy = "Orphan" }, false}, {"delete", func(c *V1Alpha2Cluster) { c.Spec.DeletionPolicy = "Delete" }, false}, {"unknown deletion", func(c *V1Alpha2Cluster) { c.Spec.DeletionPolicy = "Other" }, true},
		{"48 hours", func(c *V1Alpha2Cluster) { c.Spec.ProvisionalRetentionSeconds = phase1Int64(48 * 60 * 60) }, false}, {"negative retention", func(c *V1Alpha2Cluster) { c.Spec.ProvisionalRetentionSeconds = phase1Int64(-1) }, true},
		{"retention max", func(c *V1Alpha2Cluster) { c.Spec.ProvisionalRetentionSeconds = phase1Int64(9223372036) }, false},
		{"retention over max", func(c *V1Alpha2Cluster) { c.Spec.ProvisionalRetentionSeconds = phase1Int64(9223372037) }, true},
		{"pdb enabled false", func(c *V1Alpha2Cluster) {
			v := false
			c.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &v}
		}, false},
		{"pdb enabled true", func(c *V1Alpha2Cluster) {
			v := true
			c.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &v}
		}, false},
		{"pdb missing enabled", func(c *V1Alpha2Cluster) {
			c.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{}
		}, true},
		{"logical id nbsp", func(c *V1Alpha2Cluster) { c.Spec.LogicalID = "\u00a0" }, true},
		{"logical id em space", func(c *V1Alpha2Cluster) { c.Spec.LogicalID = "\u2003" }, true},
		{"logical id unicode", func(c *V1Alpha2Cluster) { c.Spec.LogicalID = "\u00a0한\u2003" }, false},
		{"image nbsp", func(c *V1Alpha2Cluster) { c.Spec.Workload.PodTemplate.Spec.Containers[0].Image = "\u00a0" }, true},
		{"image em space", func(c *V1Alpha2Cluster) { c.Spec.Workload.PodTemplate.Spec.Containers[0].Image = "\u2003" }, true},
		{"image unicode", func(c *V1Alpha2Cluster) { c.Spec.Workload.PodTemplate.Spec.Containers[0].Image = "\u00a0한\u2003" }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := phase1Cluster()
			tt.change(&c)
			if err := ValidateV1Alpha2Cluster(c); (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestPhase1UpdatePreservesMetadataIdentity(t *testing.T) {
	for _, field := range []string{"uid", "name", "namespace"} {
		for _, mutation := range []string{"remove", "null", "change"} {
			t.Run(field+"/"+mutation, func(t *testing.T) {
				metadata := func() map[string]json.RawMessage {
					return map[string]json.RawMessage{"uid": json.RawMessage(`"uid"`), "name": json.RawMessage(`"name"`), "namespace": json.RawMessage(`"namespace"`)}
				}
				change := func(m map[string]json.RawMessage) {
					switch mutation {
					case "remove":
						delete(m, field)
					case "null":
						m[field] = json.RawMessage(`null`)
					case "change":
						m[field] = json.RawMessage(`"different"`)
					}
				}
				oldCluster, nextCluster := phase1Cluster(), phase1Cluster()
				oldCluster.Metadata, nextCluster.Metadata = metadata(), metadata()
				change(nextCluster.Metadata)
				if err := ValidateV1Alpha2ClusterUpdate(oldCluster, nextCluster); err == nil {
					t.Error("cluster accepted changed identity")
				}
				oldRecovery, nextRecovery := phase1Recovery(), phase1Recovery()
				oldRecovery.Metadata, nextRecovery.Metadata = metadata(), metadata()
				change(nextRecovery.Metadata)
				if err := ValidateV1Alpha2RecoveryUpdate(oldRecovery, nextRecovery); err == nil {
					t.Error("recovery accepted changed identity")
				}
			})
		}
	}
}

func TestPhase1ClusterUpdateRejectsOldProvenance(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*V1Alpha2Cluster)
	}{
		{"old version", func(c *V1Alpha2Cluster) { c.APIVersion = "rhiza.mrchypark.dev/v1alpha1" }},
		{"old kind", func(c *V1Alpha2Cluster) { c.Kind = "RhizaRecovery" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, next := phase1Cluster(), phase1Cluster()
			tt.change(&old)
			if err := ValidateV1Alpha2ClusterUpdate(old, next); err == nil {
				t.Fatal("accepted old identity")
			}
		})
	}
}

func TestV1Alpha2SingleReplicaTarget(t *testing.T) {
	original := phase1Cluster()
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeV1Alpha2Cluster(encoded); err != nil {
		t.Fatal(err)
	}
	for _, replacement := range []string{"\"voterCount\"", "\"voterCount\":3,\"replicas\""} {
		obsolete := strings.Replace(string(encoded), "\"replicas\"", replacement, 1)
		if _, err := DecodeV1Alpha2Cluster([]byte(obsolete)); err == nil {
			t.Fatalf("accepted obsolete size: %s", replacement)
		}
	}
	next := original
	next.Spec.Replicas = nil
	if ValidateV1Alpha2ClusterUpdate(original, next) == nil {
		t.Fatal("accepted removing replica target")
	}
	next.Spec.Replicas = phase1Int32(5)
	if ValidateV1Alpha2ClusterUpdate(original, next) == nil {
		t.Fatal("scaled without genesis")
	}
	original.Status = mustManagedJSON(map[string]any{"genesis": map[string]any{}})
	next.Status = original.Status
	if err := ValidateV1Alpha2ClusterUpdate(original, next); err != nil {
		t.Fatal(err)
	}
	if err := ValidateV1Alpha2ClusterUpdate(next, original); err != nil {
		t.Fatal(err)
	}
}

func TestV1Alpha2ApplicationProtocolIsImmutable(t *testing.T) {
	old, next := phase1Cluster(), phase1Cluster()
	create := "Create"
	old.Spec.GenesisIntent, next.Spec.GenesisIntent = &create, &create
	old.Spec.ApplicationProtocol = types.ManagedApplicationProtocolSQLKV
	next.Spec.ApplicationProtocol = types.ManagedApplicationProtocolSQLKV
	if err := ValidateV1Alpha2ClusterUpdate(old, next); err != nil {
		t.Fatalf("stable protocol update: %v", err)
	}
	next.Spec.ApplicationProtocol = ""
	if err := ValidateV1Alpha2ClusterUpdate(old, next); err == nil {
		t.Fatal("accepted application protocol removal")
	}
}

func TestPhase1StrictDecode(t *testing.T) {
	valid := `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaRecovery","metadata":{"name":"r","namespace":"ns","uid":"r-uid"},"spec":{"target":{"name":"cluster","uid":"cluster-uid"},"expectedGeneration":1}}`
	if _, err := DecodeV1Alpha2Recovery([]byte(valid)); err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaRecovery","spec":{"target":{"name":"cluster","uid":"uid","namespace":"other"},"expectedGeneration":1}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaRecovery","spec":{"target":{"name":"cluster","uid":"uid"},"expectedGeneration":1,"statefulSet":"legacy"}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaRecovery","spec":{"target":{"name":"cluster","uid":"uid"}}}`,
	} {
		if _, err := DecodeV1Alpha2Recovery([]byte(input)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
	for _, input := range []string{
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image"}],"volumes":[{"name":"rhiza-data","persistentVolumeClaim":{"claimName":"data"}}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image"}],"initContainers":[{"name":"init","image":"image"}]}}}}}`,
	} {
		if _, err := DecodeV1Alpha2Cluster([]byte(input)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
}

func TestV1Alpha2ContainerStandardFieldsAndImmutablePeerPort(t *testing.T) {
	period := int32(10)
	baseJSON := `{
		"apiVersion":"rhiza.mrchypark.dev/v1alpha2",
		"kind":"RhizaCluster",
		"metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"},
		"spec":{
			"logicalID":"c",
			"replicas":3,
			"workload":{"podTemplate":{"spec":{"containers":[{
				"name":"app",
				"image":"img:v1",
				"resources":{"requests":{"cpu":"250m","memory":"256Mi"},"limits":{"cpu":"2","memory":"4Gi"}},
				"ports":[{"name":"http","containerPort":8081,"protocol":"TCP"},{"name":"peer-quic","containerPort":9090,"protocol":"UDP"}],
				"readinessProbe":{"periodSeconds":10,"failureThreshold":4}
			}]}}}
		}
	}`
	base, err := DecodeV1Alpha2Cluster([]byte(baseJSON))
	if err != nil {
		t.Fatalf("decode valid container fields: %v", err)
	}
	if err := ValidateV1Alpha2Cluster(base); err != nil {
		t.Fatalf("validate base cluster: %v", err)
	}

	// Updating resources, http port, and readinessProbe timing with the same image is allowed.
	next := base
	next.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:           "app",
		Image:          base.Spec.Workload.PodTemplate.Spec.Containers[0].Image,
		Resources:      json.RawMessage(`{"requests":{"cpu":"500m"}}`),
		Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8082, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9090, Protocol: "UDP"}},
		ReadinessProbe: &V1Alpha2Probe{PeriodSeconds: &period},
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, next); err != nil {
		t.Fatalf("expected resources/http/probe update to pass, got: %v", err)
	}

	// Changing image in place on NoPVC is rejected.
	badImage := next
	badImage.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:  "app",
		Image: "img:v2",
		Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8082, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9090, Protocol: "UDP"}},
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, badImage); err == nil {
		t.Fatal("expected in-place image change on NoPVC update to fail")
	}

	// Modifying peer-quic port after creation is rejected.
	badPeer := next
	badPeer.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:  "app",
		Image: base.Spec.Workload.PodTemplate.Spec.Containers[0].Image,
		Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8082, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9091, Protocol: "UDP"}},
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, badPeer); err == nil {
		t.Fatal("expected peer-quic port mutation on update to fail")
	}

	// HTTP readiness is supported for applications embedding the runtime.
	if _, err := DecodeV1Alpha2Cluster([]byte(`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"img:v1","readinessProbe":{"httpGet":{"path":"/ready","port":8080}}}]}}}}}`)); err != nil {
		t.Fatalf("expected HTTP readiness probe: %v", err)
	}

	// V1Alpha2ManagedSQLPodSpec preserves command, args, ports, and HTTP readinessProbe timing.
	profile := V1Alpha2RuntimeProfile{ProfileSecretName: "runtime", InitImage: "init:v1", PeerPort: 9090}
	containers := append([]V1Alpha2Container(nil), next.Spec.Workload.PodTemplate.Spec.Containers...)
	containers[0].Command = []string{"/app"}
	containers[0].Args = []string{"serve"}
	containers[0].ReadinessProbe.HTTPGet = &V1Alpha2HTTPGet{Port: 8082, Path: "/readyz"}
	pod, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}, profile, containers)
	if err != nil {
		t.Fatalf("build managed SQL pod spec: %v", err)
	}
	mainCtr := pod["containers"].([]map[string]any)[0]
	if !slices.Equal(mainCtr["command"].([]string), []string{"/app"}) || !slices.Equal(mainCtr["args"].([]string), []string{"serve"}) {
		t.Fatalf("expected preserved command/args, got command=%v args=%v", mainCtr["command"], mainCtr["args"])
	}
	probe := mainCtr["readinessProbe"].(*V1Alpha2Probe)
	if probe.PeriodSeconds == nil || *probe.PeriodSeconds != 10 || probe.HTTPGet == nil || probe.HTTPGet.Port != 8082 {
		t.Fatalf("expected timing wired with HTTP readinessProbe, got %+v", probe)
	}
	// Mismatched peer-quic vs profile.PeerPort fails closed.
	if _, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}, profile, badPeer.Spec.Workload.PodTemplate.Spec.Containers); err == nil {
		t.Fatal("expected mismatched peer-quic vs profile.PeerPort to fail")
	}
}

func TestV1Alpha2AuxiliaryVolumesAndPodTemplate(t *testing.T) {
	validJSON := `{
		"apiVersion":"rhiza.mrchypark.dev/v1alpha2",
		"kind":"RhizaCluster",
		"metadata":{"name":"c","namespace":"ns","uid":"uid"},
		"spec":{
			"logicalID":"c",
			"replicas":3,
			"workload":{
				"podTemplate":{
					"metadata":{
						"labels":{"team":"platform"},
						"annotations":{"prometheus.io/scrape":"true"}
					},
					"spec":{
						"nodeSelector":{"disktype":"nvme"},
						"tolerations":[{"key":"dedicated","operator":"Equal","value":"rhiza","effect":"NoSchedule"}],
						"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"zone","operator":"In","values":["a"]}]}]}}},
						"priorityClassName":"high-priority",
						"terminationGracePeriodSeconds":60,
						"volumes":[{"name":"extra-cfg","configMap":{"name":"app-cfg"}}],
						"containers":[{
							"name":"app",
							"image":"img:v1",
							"volumeMounts":[{"name":"extra-cfg","mountPath":"/etc/app/cfg","readOnly":true}]
						}]
					}
				}
			}
		}
	}`
	c, err := DecodeV1Alpha2Cluster([]byte(validJSON))
	if err != nil {
		t.Fatalf("expected valid auxiliary volume and podTemplate to pass, got: %v", err)
	}
	profile := V1Alpha2RuntimeProfile{ProfileSecretName: "runtime", InitImage: "init:v1", PeerPort: 9090}
	podSpec, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}, profile, c.Spec.Workload.PodTemplate.Spec.Containers)
	if err != nil {
		t.Fatalf("build managed SQL pod spec: %v", err)
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, c.Spec.Workload.PodTemplate); err != nil {
		t.Fatalf("ApplyV1Alpha2PodTemplate: %v", err)
	}
	if podSpec["priorityClassName"] != "high-priority" {
		t.Fatalf("expected priorityClassName high-priority, got %v", podSpec["priorityClassName"])
	}
	if podSpec["terminationGracePeriodSeconds"] != int64(60) {
		t.Fatalf("expected terminationGracePeriodSeconds 60, got %v", podSpec["terminationGracePeriodSeconds"])
	}
	vols := podSpec["volumes"].([]any)
	if len(vols) != 4 { // rhiza-data, tmp, rhiza-runtime-profile, extra-cfg
		t.Fatalf("expected 4 volumes (3 managed + 1 aux), got %d", len(vols))
	}
	mainMounts := podSpec["containers"].([]map[string]any)[0]["volumeMounts"].([]any)
	if len(mainMounts) != 4 { // rhiza-data, tmp, extra-cfg, rhiza-runtime-profile
		t.Fatalf("expected 4 volumeMounts (3 managed + 1 aux), got %d", len(mainMounts))
	}
	sysLabels := map[string]string{"rhiza.mrchypark.dev/cluster-uid": "uid", "rhiza.mrchypark.dev/generation": "0"}
	tplMeta := map[string]any{"labels": sysLabels}
	if err := ApplyV1Alpha2PodTemplateMetadata(tplMeta, c.Spec.Workload.PodTemplate); err != nil {
		t.Fatalf("ApplyV1Alpha2PodTemplateMetadata: %v", err)
	}
	gotLabels := tplMeta["labels"].(map[string]string)
	if gotLabels["rhiza.mrchypark.dev/cluster-uid"] != "uid" || gotLabels["team"] != "platform" {
		t.Fatalf("unexpected merged pod labels: %+v", gotLabels)
	}
	if _, ok := sysLabels["team"]; ok {
		t.Fatal("ApplyV1Alpha2PodTemplateMetadata must not mutate caller's selector labels map")
	}

	invalidCases := []string{
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"metadata":{"labels":{"rhiza.mrchypark.dev/role":"fake"}},"spec":{"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"metadata":{"annotations":{"rhiza.mrchypark.dev/override":"true"}},"spec":{"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"terminationGracePeriodSeconds":10,"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"tmp","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/var/lib/rhiza/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/etc/rhiza/managed/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/tmp/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","replicas":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"missing","mountPath":"/etc/extra"}]}]}}}}}`,
	}
	for _, tc := range invalidCases {
		if _, err := DecodeV1Alpha2Cluster([]byte(tc)); err == nil {
			t.Errorf("expected invalid case to be rejected: %s", tc)
		}
	}
}

func TestValidateV1Alpha2ClusterUpdatePodDisruptionBudget(t *testing.T) {
	f, tr := false, true
	// ManagedPVC allows toggling podDisruptionBudget and preserves normalizePVCDefaults parity.
	base := phase1Cluster()
	create := "Create"
	base.Spec.GenesisIntent = &create
	base.Spec.ApplicationProtocol = "rhiza-managed-request-append-only/v1"
	base.Spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: "runtime", Key: "runtime.json"}
	base.Spec.PersistentVolume = &V1Alpha2PersistentVolume{Size: "20Gi"}
	base.Spec.AutomaticRecovery = "OFF"

	disable := base
	disable.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &f}
	if err := ValidateV1Alpha2ClusterUpdate(base, disable); err != nil {
		t.Fatalf("ManagedPVC disable PDB update failed: %v", err)
	}
	enable := disable
	enable.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &tr}
	if err := ValidateV1Alpha2ClusterUpdate(disable, enable); err != nil {
		t.Fatalf("ManagedPVC re-enable PDB update failed: %v", err)
	}
	missingEnabled := base
	missingEnabled.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{}
	if err := ValidateV1Alpha2ClusterUpdate(base, missingEnabled); err == nil {
		t.Fatal("expected podDisruptionBudget without enabled field to be rejected")
	}
	// Explicit PVC defaults match omitted defaults; non-default deletionPolicy change is rejected.
	explicitDefaults := base
	grace := int64(30)
	ret := int64(172800)
	explicitDefaults.Spec.FailureGraceSeconds = &grace
	explicitDefaults.Spec.ProvisionalRetentionSeconds = &ret
	explicitDefaults.Spec.DeletionPolicy = "Orphan"
	if err := ValidateV1Alpha2ClusterUpdate(base, explicitDefaults); err != nil {
		t.Fatalf("explicit PVC defaults should match omitted defaults: %v", err)
	}
	changedPolicy := base
	changedPolicy.Spec.DeletionPolicy = "Delete"
	if err := ValidateV1Alpha2ClusterUpdate(base, changedPolicy); err == nil {
		t.Fatal("changing deletionPolicy on ManagedPVC must be rejected")
	}
}

func TestDecodeV1Alpha2ClusterBootstrapProbe(t *testing.T) {
	baseObj := func(extraSpec map[string]any) []byte {
		spec := map[string]any{
			"logicalID":           "logical",
			"genesisIntent":       "Create",
			"applicationProtocol": "rhiza-managed-request-append-only/v1",
			"replicas":            3,
			"workload": map[string]any{
				"podTemplate": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "app", "image": "app:v1"}},
					},
				},
			},
		}
		for k, v := range extraSpec {
			spec[k] = v
		}
		raw, err := json.Marshal(map[string]any{
			"apiVersion": V1Alpha2APIVersion,
			"kind":       "RhizaCluster",
			"metadata":   map[string]any{"name": "c", "namespace": "ns", "uid": "uid", "resourceVersion": "1"},
			"spec":       spec,
			"status":     map[string]any{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	// PDB omitted, enabled: true, and enabled: false all pass both full operator
	// decoding and narrow embedded bootstrap probe decoding.
	for _, tc := range []struct {
		name  string
		extra map[string]any
	}{
		{"pdb omitted", nil},
		{"pdb enabled true", map[string]any{"podDisruptionBudget": map[string]any{"enabled": true}}},
		{"pdb enabled false", map[string]any{"podDisruptionBudget": map[string]any{"enabled": false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := baseObj(tc.extra)
			if _, err := DecodeV1Alpha2Cluster(raw); err != nil {
				t.Fatalf("DecodeV1Alpha2Cluster(%s): %v", tc.name, err)
			}
			got, err := DecodeV1Alpha2ClusterBootstrapProbe(raw)
			if err != nil {
				t.Fatalf("DecodeV1Alpha2ClusterBootstrapProbe(%s): %v", tc.name, err)
			}
			if got.LogicalID != "logical" || got.GenesisIntent != "Create" || got.Replicas != 3 {
				t.Fatalf("unexpected probe decode: %+v", got)
			}
		})
	}

	// Future operator-only spec fields must be tolerated by the narrow embedded
	// bootstrap probe while remaining strictly rejected by the operator decoder.
	futureRaw := baseObj(map[string]any{
		"podDisruptionBudget": map[string]any{"enabled": false},
		"futureOperatorField": map[string]any{"mode": "strict", "limit": 2},
	})
	if _, err := DecodeV1Alpha2Cluster(futureRaw); err == nil {
		t.Fatal("DecodeV1Alpha2Cluster must keep rejecting unknown operator spec fields")
	}
	if _, err := DecodeV1Alpha2ClusterBootstrapProbe(futureRaw); err != nil {
		t.Fatalf("DecodeV1Alpha2ClusterBootstrapProbe rejected future operator-only spec field: %v", err)
	}

	// Seed intent and omitted applicationProtocol also succeed.
	if got, err := DecodeV1Alpha2ClusterBootstrapProbe(baseObj(map[string]any{"genesisIntent": "Seed"})); err != nil || got.GenesisIntent != "Seed" {
		t.Fatalf("expected Seed intent to pass bootstrap probe: got=%+v err=%v", got, err)
	}
	noProtocolRaw, err := json.Marshal(map[string]any{
		"apiVersion": V1Alpha2APIVersion,
		"kind":       "RhizaCluster",
		"metadata":   map[string]any{"name": "c", "namespace": "ns", "uid": "uid", "resourceVersion": "1"},
		"spec":       map[string]any{"logicalID": "logical", "genesisIntent": "Create", "replicas": 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeV1Alpha2ClusterBootstrapProbe(noProtocolRaw); err != nil || got.ApplicationProtocol != "" {
		t.Fatalf("expected omitted applicationProtocol to pass bootstrap probe: got=%+v err=%v", got, err)
	}

	// Managed PVC with PDB and future operator-only spec field passes bootstrap probe.
	pvcRaw := baseObj(map[string]any{
		"persistentVolume":    map[string]any{"size": "20Gi", "storageClassName": "fast-ssd"},
		"runtimeProfileRef":   map[string]any{"name": "runtime", "key": "runtime.json"},
		"podDisruptionBudget": map[string]any{"enabled": false},
		"futureOperatorField": map[string]any{"enabled": true},
	})
	if got, err := DecodeV1Alpha2ClusterBootstrapProbe(pvcRaw); err != nil || !got.ManagedPVC() || got.PersistentVolume.Size != "20Gi" || got.PersistentVolume.StorageClassName != "fast-ssd" {
		t.Fatalf("expected Managed PVC with future operator field to pass bootstrap probe: got=%+v err=%v", got, err)
	}

	// Fail-closed negative cases.
	negCases := []struct {
		name string
		raw  string
	}{
		{"unknown top-level key", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"},"spec":{"logicalID":"l","genesisIntent":"Create","replicas":3},"extra":true}`},
		{"trailing json", string(baseObj(nil)) + `{}`},
		{"wrong apiVersion", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha1","kind":"RhizaCluster","metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"},"spec":{"logicalID":"l","genesisIntent":"Create","replicas":3}}`},
		{"wrong kind", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaRecovery","metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"},"spec":{"logicalID":"l","genesisIntent":"Create","replicas":3}}`},
		{"missing metadata", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"l","genesisIntent":"Create","replicas":3}}`},
		{"missing spec", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"}}`},
		{"blank logicalID", string(baseObj(map[string]any{"logicalID": "   "}))},
		{"null logicalID", string(baseObj(map[string]any{"logicalID": nil}))},
		{"logicalID over 256 runes", string(baseObj(map[string]any{"logicalID": strings.Repeat("a", 257)}))},
		{"invalid genesisIntent", string(baseObj(map[string]any{"genesisIntent": "Attach"}))},
		{"null genesisIntent", string(baseObj(map[string]any{"genesisIntent": nil}))},
		{"replicas too small", string(baseObj(map[string]any{"replicas": 2}))},
		{"replicas too large", string(baseObj(map[string]any{"replicas": 65}))},
		{"replicas null", string(baseObj(map[string]any{"replicas": nil}))},
		{"replicas float", string(baseObj(map[string]any{"replicas": 3.5}))},
		{"replicas string", string(baseObj(map[string]any{"replicas": "3"}))},
		{"replicas int32 overflow", string(baseObj(map[string]any{"replicas": int64(4294967299)}))},
		{"invalid applicationProtocol", string(baseObj(map[string]any{"applicationProtocol": "unknown/v99"}))},
		{"empty applicationProtocol", string(baseObj(map[string]any{"applicationProtocol": ""}))},
		{"null applicationProtocol", string(baseObj(map[string]any{"applicationProtocol": nil}))},
		{"case variant ApplicationProtocol", `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"c","namespace":"ns","uid":"uid","resourceVersion":"1"},"spec":{"logicalID":"l","genesisIntent":"Create","replicas":3,"ApplicationProtocol":"invalid"}}`},
		{"case variant Membership", string(baseObj(map[string]any{"Membership": map[string]any{}}))},
		{"case collision spec key", string(baseObj(map[string]any{"LogicalID": "other"}))},
		{"pvc missing runtimeProfileRef", string(baseObj(map[string]any{"persistentVolume": map[string]any{"size": "20Gi"}}))},
		{"pvc invalid size", string(baseObj(map[string]any{"persistentVolume": map[string]any{"size": "bad"}, "runtimeProfileRef": map[string]any{"name": "runtime"}}))},
		{"pvc unknown subfield", string(baseObj(map[string]any{"persistentVolume": map[string]any{"size": "20Gi", "extra": true}, "runtimeProfileRef": map[string]any{"name": "runtime"}}))},
		{"pvc automaticRecovery A", string(baseObj(map[string]any{"persistentVolume": map[string]any{"size": "20Gi"}, "runtimeProfileRef": map[string]any{"name": "runtime"}, "automaticRecovery": "A"}))},
		{"pvc seed intent", string(baseObj(map[string]any{"genesisIntent": "Seed", "persistentVolume": map[string]any{"size": "20Gi"}, "runtimeProfileRef": map[string]any{"name": "runtime"}}))},
	}
	for _, retired := range []string{
		"membership", "fence", "statefulSet", "container", "adoptClusterID",
		"automatic", "policy", "bootstrap", "clusterDomain", "anchorID",
		"httpPort", "peerPort", "voterPods", "voterCount",
	} {
		negCases = append(negCases, struct{ name, raw string }{
			name: "retired_" + retired,
			raw:  string(baseObj(map[string]any{retired: map[string]any{}})),
		})
	}
	for _, tc := range negCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			if _, err := DecodeV1Alpha2ClusterBootstrapProbe([]byte(tc.raw)); err == nil {
				t.Fatalf("expected DecodeV1Alpha2ClusterBootstrapProbe to reject %s", tc.name)
			}
		})
	}
}
