package operator

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	"github.com/mrchypark/rhiza/internal/types"
)

type guardStage struct {
	Target                   V1Alpha2BeforeAckTarget
	Spec                     V1Alpha2ClusterSpec
	Deployment, DeploymentRV string
}

type guardWriters struct {
	kube           *Kubernetes
	profile        V1Alpha2RuntimeProfile
	source, target guardStage
}

// Revalidate the entire inventory before fan-out. Never send a bearer to
// a second, label-only list or treat an unknown destination as a failed vote.
func (g *guardIntent) verifiedProbePods(ctx context.Context, s V1Alpha2StatusSnapshot, boot V1Alpha2BootstrapPlan) ([]object, error) {
	w, ok := g.guardChecks.(*guardWriters)
	if !ok || s.ref != w.source.Target.Ref || s.Authority() != g.sourceAuthority || !reflect.DeepEqual(boot, w.source.Target.Bootstrap) {
		return nil, fmt.Errorf("guard probe authority changed")
	}
	live, err := w.verifyWriters(ctx, w.source)
	if err != nil {
		return nil, err
	}
	if err := matchGuardProbePods(g.sourcePods, live); err != nil {
		return nil, err
	}
	return live, nil
}

// A terminal Pod can retain its old IP. Check current process state only at
// probe boundaries: staged targets are init-gated and a sealed source need
// not be running or Ready to resume its reserved transition.
func guardProbeRunning(pod object) bool {
	if nested(pod, "metadata", "deletionTimestamp") != nil || nested(pod, "status", "phase") != "Running" {
		return false
	}
	main := list(nested(pod, "spec", "containers"))
	statuses := list(nested(pod, "status", "containerStatuses"))
	if len(main) != 1 || len(statuses) != 1 {
		return false
	}
	name := str(asObject(main[0])["name"])
	status := asObject(statuses[0])
	state := asObject(status["state"])
	return name != "" && status["name"] == name && len(state) == 1 && asObject(state["running"]) != nil
}

func matchGuardProbePods(verified, live []object) error {
	invalid := fmt.Errorf("guard probe inventory changed")
	if len(live) < 3 || len(live) != len(verified) {
		return invalid
	}
	expected := map[string]object{}
	for _, pod := range verified {
		expected[str(nested(pod, "metadata", "uid"))] = pod
	}
	for _, pod := range live {
		uid := str(nested(pod, "metadata", "uid"))
		old := expected[uid]
		if uid == "" || old == nil || !guardProbeRunning(pod) || nested(old, "status", "podIP") != nested(pod, "status", "podIP") || podRecoveryProbePort(old) != podRecoveryProbePort(pod) || !reflect.DeepEqual(nested(old, "metadata", "ownerReferences"), nested(pod, "metadata", "ownerReferences")) {
			return invalid
		}
		delete(expected, uid)
	}
	return nil
}

func (g *guardWriters) VerifyBeforeAckGuards(ctx context.Context, s V1Alpha2GuardScope) error {
	if s.Source.Owner.UID != g.source.Target.Ref.UID || s.Source.Binding.DeploymentUID != g.source.Target.Assignment.DeploymentUID ||
		s.SourceBinding != g.source.Target.Assignment.PhysicalBinding || s.Target != g.target.Target.Ref || s.TargetAssignment != g.target.Target.Assignment {
		return fmt.Errorf("writer scope differs from recovery request")
	}
	for _, stage := range []guardStage{g.source, g.target} {
		if _, err := g.verifyWriters(ctx, stage); err != nil {
			return err
		}
	}
	return nil
}

// Guarded assignments are created only after collecting every original Pod
// while still in the bootstrap gate. Deployment revision one, immutable image
// pins and the exact original Pod identities exclude an upgrade or replacement.
// Unknown, deleted and recreated writers cannot attest the complete history.
func (g *guardWriters) verifyWriters(ctx context.Context, stage guardStage) ([]object, error) {
	k, p := g.kube, g.profile
	t := stage.Target
	ref := t.Ref
	if err := validateGuardWorkload(stage.Spec, p); err != nil {
		return nil, err
	}
	if stage.Spec.Replicas == nil || int(*stage.Spec.Replicas) != len(t.Bootstrap.Members) || len(t.Bootstrap.Members) < 3 {
		return nil, fmt.Errorf("writer count differs from bootstrap")
	}
	plan, boot, err := BuildV1Alpha2RuntimePlan(ref, stage.Spec.LogicalID, t.Assignment.DeploymentUID, p, t.Bootstrap.Members)
	if err != nil || plan != t.Assignment || !reflect.DeepEqual(boot, t.Bootstrap) {
		return nil, fmt.Errorf("unverified guard genesis")
	}
	var secret struct {
		Immutable bool
		Metadata  v1alpha2BootstrapMetadata
		Data      map[string][]byte
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/secrets/"+p.ProfileSecretName, &secret); err != nil {
		return nil, err
	}
	installed, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[runtimeProfileKey(stage.Spec.RuntimeProfileRef)]))
	if err != nil || !secret.Immutable || secret.Metadata.Name != p.ProfileSecretName || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(installed, p) {
		return nil, fmt.Errorf("writer profile Secret changed")
	}
	if guardRequiresSQLSecret(p) {
		if err := verifyGuardedSQLSecret(ctx, k, *p.GuardOnly.SQLSecret, p.ProfileSecretName, p.Storage.AdminToken); err != nil {
			return nil, err
		}
	}
	var dep object
	base := "/apis/apps/v1/namespaces/" + ref.Namespace
	if err := k.Get(ctx, base+"/deployments/"+stage.Deployment, &dep); err != nil {
		return nil, err
	}
	if !guardOwner(dep, "RhizaCluster", ref.UID) || str(nested(dep, "metadata", "uid")) != plan.DeploymentUID || number(nested(dep, "metadata", "generation")) != 1 ||
		str(nested(dep, "metadata", "annotations", "deployment.kubernetes.io/revision")) != "1" || number(nested(dep, "spec", "replicas")) != int64(len(boot.Members)) {
		return nil, fmt.Errorf("unverified writer deployment history")
	}
	expected, err := V1Alpha2ManagedSQLPodSpec(ref, p, stage.Spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(stage.Spec.RuntimeProfileRef))
	if err != nil {
		return nil, err
	}
	if err := ApplyV1Alpha2PodTemplate(expected, stage.Spec.Workload.PodTemplate); err != nil {
		return nil, err
	}
	var template object
	if err := decodeV1Alpha2(mustMarshal(expected), &template); err != nil {
		return nil, err
	}
	if err := checkGuardPod(asObject(nested(dep, "spec", "template", "spec")), template); err != nil {
		return nil, err
	}
	selector := "?labelSelector=" + url.QueryEscape(guardClusterLabel+"="+ref.UID)
	var sets struct {
		Metadata struct{ Continue string }
		Items    []object
	}
	if err := k.Get(ctx, base+"/replicasets"+selector, &sets); err != nil {
		return nil, err
	}
	if sets.Metadata.Continue != "" || len(sets.Items) != 1 || !guardOwner(sets.Items[0], "Deployment", plan.DeploymentUID) {
		return nil, fmt.Errorf("ambiguous writer ReplicaSet")
	}
	rs := sets.Items[0]
	rsUID := str(nested(rs, "metadata", "uid"))
	if rsUID == "" || str(nested(rs, "metadata", "annotations", "deployment.kubernetes.io/revision")) != "1" {
		return nil, fmt.Errorf("invalid writer revision")
	}
	if err := checkGuardPod(asObject(nested(rs, "spec", "template", "spec")), template); err != nil {
		return nil, err
	}
	var pods struct {
		Metadata struct{ Continue string }
		Items    []object
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods"+selector, &pods); err != nil {
		return nil, err
	}
	if pods.Metadata.Continue != "" || len(pods.Items) != len(boot.Members) {
		return nil, fmt.Errorf("writer inventory incomplete")
	}
	roster := map[string]string{}
	for _, m := range boot.Members {
		roster[m.PodUID] = m.Member.PeerURL
	}
	for _, pod := range pods.Items {
		uid := str(nested(pod, "metadata", "uid"))
		ip := net.ParseIP(str(nested(pod, "status", "podIP")))
		if ip == nil || !ip.IsGlobalUnicast() || roster[uid] != "quic://"+net.JoinHostPort(ip.String(), strconv.Itoa(p.PeerPort)) || !guardOwner(pod, "ReplicaSet", rsUID) || str(nested(pod, "metadata", "labels", guardGenerationLabel)) != "0" || str(nested(pod, "metadata", "labels", guardClusterLabel)) != ref.UID {
			return nil, fmt.Errorf("unknown or replaced writer")
		}
		delete(roster, uid)
		if err := checkGuardPod(asObject(pod["spec"]), template); err != nil {
			return nil, err
		}
	}
	return pods.Items, nil
}

func guardOwner(obj object, kind, uid string) bool {
	refs := list(nested(obj, "metadata", "ownerReferences"))
	if len(refs) != 1 || uid == "" || nested(obj, "metadata", "deletionTimestamp") != nil {
		return false
	}
	ref := asObject(refs[0])
	return ref["kind"] == kind && ref["uid"] == uid && ref["controller"] == true
}

func checkGuardPod(live, expected object) error {
	if live["serviceAccountName"] != V1Alpha2ManagedHostServiceAccount || len(list(live["ephemeralContainers"])) != 0 {
		return fmt.Errorf("unsupported writer pod")
	}
	for _, expectedVolume := range list(expected["volumes"]) {
		want := asObject(expectedVolume)
		if want["name"] != V1Alpha2ManagedRuntimeProfileVolume && want["name"] != V1Alpha2GuardSQLSecretVolume {
			continue
		}
		found := false
		for _, entry := range list(live["volumes"]) {
			volume := asObject(entry)
			if volume["name"] == want["name"] {
				if found || !sameJSON(mustMarshal(volume), mustMarshal(want)) {
					return fmt.Errorf("writer Secret projection differs")
				}
				found = true
			}
		}
		if !found {
			return fmt.Errorf("writer Secret projection missing")
		}
	}
	for _, key := range []string{"initContainers", "containers"} {
		got, want := list(live[key]), list(expected[key])
		if len(got) != len(want) || len(want) == 0 {
			return fmt.Errorf("mixed writer containers")
		}
		for i, entry := range got {
			c, w := asObject(entry), asObject(want[i])
			if len(list(c["envFrom"])) != 0 || c["workingDir"] != nil || c["lifecycle"] != nil {
				return fmt.Errorf("unverified writer environment")
			}
			var mounts []any
			for _, entry := range list(c["volumeMounts"]) {
				mount := asObject(entry)
				if strings.HasPrefix(str(mount["name"]), "kube-api-access-") && mount["mountPath"] == "/var/run/secrets/kubernetes.io/serviceaccount" && mount["readOnly"] == true {
					continue
				}
				mounts = append(mounts, entry)
			}
			if !sameJSON(mustMarshal(mounts), mustMarshal(w["volumeMounts"])) {
				return fmt.Errorf("writer mounts changed")
			}
			if key == "containers" && !sameJSON(mustMarshal(c["ports"]), mustMarshal(w["ports"])) {
				return fmt.Errorf("writer ports changed")
			}
			if key == "containers" && nested(w, "readinessProbe", "httpGet") != nil {
				if !embeddedReadinessJSONEqual(mustMarshal(c["readinessProbe"]), mustMarshal(w["readinessProbe"])) {
					return fmt.Errorf("writer application probe changed")
				}
			}
			for _, field := range []string{"name", "image", "args", "command", "env"} {
				if field == "env" && key == "containers" && nested(w, "readinessProbe", "httpGet") != nil && embeddedEnvironmentJSONEqual(mustMarshal(c[field]), mustMarshal(w[field])) {
					continue
				}
				if !sameJSON(mustMarshal(c[field]), mustMarshal(w[field])) {
					return fmt.Errorf("writer %s changed", field)
				}
			}
		}
	}
	return nil
}

func guardTargetReady(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64) error {
	return checkGuardTargetReady(ctx, pods, t, token, tip, defaultV1Alpha2RecoveryProbe(guardHTTPClient()))
}

func checkGuardTargetReady(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64, probe V1Alpha2ProbeFunc) error {
	if tip == 0 {
		return ErrV1Alpha2BootstrapPending
	}
	return checkGuardVoters(ctx, pods, t, token, tip, probe)
}

func checkGuardVoters(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64, probe V1Alpha2ProbeFunc) error {
	if guardVersionFor(t.Bootstrap.Durability) == "" || len(pods) < 3 || len(pods) != len(t.Bootstrap.Members) {
		return ErrV1Alpha2BootstrapPending
	}
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			return ErrV1Alpha2BootstrapPending
		}
	}
	for _, pod := range pods {
		id, err := types.ManagedNodeID(str(nested(pod, "metadata", "uid")))
		if err != nil {
			return err
		}
		status, ok := probe(ctx, pod, t.Bootstrap.ClusterID, id, token)
		if !ok || !status.Ready || !status.Quorum || status.Durability != string(t.Bootstrap.Durability) || status.AppliedTip < tip || status.CertifiedTip < tip {
			return ErrV1Alpha2BootstrapPending
		}
	}
	return nil
}
