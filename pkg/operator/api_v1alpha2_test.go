package operator

import (
	"encoding/json"
	"fmt"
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
	return V1Alpha2Cluster{APIVersion: V1Alpha2APIVersion, Kind: "RhizaCluster", Spec: V1Alpha2ClusterSpec{LogicalID: "cluster", VoterCount: 3, Workload: V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: []V1Alpha2Container{{Name: "app", Image: "image"}}}}}}}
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
		{"two voters", func(c *V1Alpha2Cluster) { c.Spec.VoterCount = 2 }, true}, {"64 voters", func(c *V1Alpha2Cluster) { c.Spec.VoterCount = 64 }, false}, {"65 voters", func(c *V1Alpha2Cluster) { c.Spec.VoterCount = 65 }, true},
		{"external replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(4) }, false}, {"two replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(2) }, true}, {"64 replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(64) }, false}, {"65 replicas", func(c *V1Alpha2Cluster) { c.Spec.Replicas = phase1Int32(65) }, true},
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

func TestV1Alpha2VoterCountUpdateAllowsBoundedReduction(t *testing.T) {
	old, increase, decrease, invalid := phase1Cluster(), phase1Cluster(), phase1Cluster(), phase1Cluster()
	old.Spec.VoterCount = 5
	decrease.Spec.VoterCount = 4
	if err := ValidateV1Alpha2ClusterUpdate(old, decrease); err != nil {
		t.Fatalf("rejected voterCount reduction: %v", err)
	}
	increase.Spec.VoterCount = 6
	if err := ValidateV1Alpha2ClusterUpdate(old, increase); err != nil {
		t.Fatalf("rejected voterCount growth: %v", err)
	}
	invalid.Spec.VoterCount = 3
	if err := ValidateV1Alpha2ClusterUpdate(old, invalid); err == nil {
		t.Fatal("accepted voterCount decrease greater than one")
	}
}

func TestV1Alpha2ReplicasOptInPresenceIsImmutable(t *testing.T) {
	external, same, changed, manual := phase1Cluster(), phase1Cluster(), phase1Cluster(), phase1Cluster()
	external.Spec.Replicas = phase1Int32(3)
	same.Spec.Replicas = phase1Int32(3)
	changed.Spec.Replicas = phase1Int32(4)
	if err := ValidateV1Alpha2ClusterUpdate(external, same); err != nil {
		t.Fatalf("stable opt-in: %v", err)
	}
	if err := ValidateV1Alpha2ClusterUpdate(external, changed); err != nil {
		t.Fatalf("scale proposal update: %v", err)
	}
	if err := ValidateV1Alpha2ClusterUpdate(external, manual); err == nil {
		t.Fatal("accepted opt-in removal")
	}
	if err := ValidateV1Alpha2ClusterUpdate(manual, external); err == nil {
		t.Fatal("accepted late opt-in")
	}
	if err := ValidateV1Alpha2ClusterUpdate(manual, phase1Cluster()); err != nil {
		t.Fatalf("changed manual path: %v", err)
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
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image"}],"volumes":[{"name":"rhiza-data","persistentVolumeClaim":{"claimName":"data"}}]}}}}}` ,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image","env":[{"name":"X","value":"x"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image"}],"initContainers":[{"name":"init","image":"image"}]}}}}}`,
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
			"voterCount":3,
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

	// Updating resources, http port, and readinessProbe timing is allowed.
	next := base
	next.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:           "app",
		Image:          "img:v2",
		Resources:      json.RawMessage(`{"requests":{"cpu":"500m"}}`),
		Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8082, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9090, Protocol: "UDP"}},
		ReadinessProbe: &V1Alpha2Probe{PeriodSeconds: &period},
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, next); err != nil {
		t.Fatalf("expected resources/http/probe update to pass, got: %v", err)
	}

	// Modifying peer-quic port after creation is rejected.
	badPeer := next
	badPeer.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:  "app",
		Image: "img:v2",
		Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8082, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9091, Protocol: "UDP"}},
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, badPeer); err == nil {
		t.Fatal("expected peer-quic port mutation on update to fail")
	}

	// Custom readinessProbe handler (exec/httpGet) is rejected by strict decoder.
	if _, err := DecodeV1Alpha2Cluster([]byte(`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"img:v1","readinessProbe":{"httpGet":{"path":"/ready","port":8080}}}]}}}}}`)); err == nil {
		t.Fatal("expected custom readinessProbe handler to be rejected")
	}

	// V1Alpha2ManagedSQLPodSpec wires --listen, resources, ports, and readinessProbe timing.
	profile := V1Alpha2RuntimeProfile{ProfileSecretName: "runtime", InitImage: "init:v1", PeerPort: 9090}
	pod, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}, profile, next.Spec.Workload.PodTemplate.Spec.Containers)
	if err != nil {
		t.Fatalf("build managed SQL pod spec: %v", err)
	}
	mainCtr := pod["containers"].([]map[string]any)[0]
	args := mainCtr["args"].([]string)
	if args[len(args)-1] != "0.0.0.0:8082" {
		t.Fatalf("expected --listen 0.0.0.0:8082, got %v", args)
	}
	probe := mainCtr["readinessProbe"].(map[string]any)
	if probe["periodSeconds"] != int32(10) || probe["exec"] == nil {
		t.Fatalf("expected timing wired with preserved exec check-ready, got %+v", probe)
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
			"voterCount":3,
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
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"metadata":{"labels":{"rhiza.mrchypark.dev/role":"fake"}},"spec":{"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"metadata":{"annotations":{"rhiza.mrchypark.dev/override":"true"}},"spec":{"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"terminationGracePeriodSeconds":10,"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"tmp","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1"}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/var/lib/rhiza/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/etc/rhiza/managed/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"volumes":[{"name":"extra","emptyDir":{}}],"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"extra","mountPath":"/tmp/sub"}]}]}}}}}`,
		`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","spec":{"logicalID":"c","voterCount":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"img:v1","volumeMounts":[{"name":"missing","mountPath":"/etc/extra"}]}]}}}}}`,
	}
	for _, tc := range invalidCases {
		if _, err := DecodeV1Alpha2Cluster([]byte(tc)); err == nil {
			t.Errorf("expected invalid case to be rejected: %s", tc)
		}
	}
}
