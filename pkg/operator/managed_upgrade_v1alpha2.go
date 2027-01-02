package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

type managedDeploymentTemplate struct {
	Metadata *V1Alpha2PodMetadata `json:"metadata,omitempty"`
	Spec     struct {
		Containers                    []V1Alpha2Container `json:"containers"`
		Volumes                       []json.RawMessage   `json:"volumes,omitempty"`
		NodeSelector                  map[string]string   `json:"nodeSelector,omitempty"`
		Tolerations                   []json.RawMessage   `json:"tolerations,omitempty"`
		Affinity                      json.RawMessage     `json:"affinity,omitempty"`
		PriorityClassName             string              `json:"priorityClassName,omitempty"`
		TerminationGracePeriodSeconds *int64              `json:"terminationGracePeriodSeconds,omitempty"`
	} `json:"spec"`
}

func managedPodTemplateChanged(live managedDeploymentTemplate, wantTpl V1Alpha2PodTemplate, profile V1Alpha2RuntimeProfile, checkGuardEnv, requirePinnedImageChange, verifiedSource bool) (bool, error) {
	liveContainers := live.Spec.Containers
	wantContainers := wantTpl.Spec.Containers
	if requirePinnedImageChange {
		if err := validateBlueGreenContainers(liveContainers, wantContainers); err != nil {
			return false, err
		}
		if !slices.EqualFunc(liveContainers, wantContainers, func(a, b V1Alpha2Container) bool { return a.Name == b.Name }) {
			if !verifiedSource {
				return false, fmt.Errorf("managed container list changed without a committed source identity")
			}
			return true, nil
		}
	}
	if len(liveContainers) != len(wantContainers) || len(wantContainers) == 0 {
		return false, fmt.Errorf("managed workload container set changed")
	}
	changed := false
	for i, c := range liveContainers {
		want := wantContainers[i]
		if c.Name != want.Name {
			return false, fmt.Errorf("managed workload container identity changed")
		}
		if c.Image != want.Image {
			changed = true
		}
		envEqual := userEnvEqual(c.Env, want.Env)
		if i == 0 {
			envEqual = embeddedEnvEqual(c.Env, want.Env)
		}
		changed = changed ||
			!containerResourcesEqual(c.Resources, want.Resources) ||
			!normalizedPortsEqual(c.Ports, want.Ports) ||
			!volumeMountsEqual(auxVolumeMounts(c.VolumeMounts), want.VolumeMounts) ||
			!slices.Equal(c.Command, want.Command) ||
			!slices.Equal(c.Args, want.Args) ||
			!envEqual
		if i == 0 {
			wantProbe := want.ReadinessProbe
			if wantProbe == nil {
				wantProbe = &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: managedHTTPPort(want), Path: "/readyz"}}
			}
			changed = changed || !embeddedProbeEqual(c.ReadinessProbe, wantProbe)
			if checkGuardEnv {
				changed = changed || !embeddedGenerationGuardEqual(c.Env, profile)
			}
		} else {
			changed = changed || !embeddedProbeEqual(c.ReadinessProbe, want.ReadinessProbe)
		}
	}
	if !changed {
		changed = !podMetadataEqual(live.Metadata, wantTpl.Metadata) ||
			!auxVolumesEqual(live.Spec.Volumes, wantTpl.Spec.Volumes) ||
			!stringMapEqual(live.Spec.NodeSelector, wantTpl.Spec.NodeSelector) ||
			!tolerationsEqual(live.Spec.Tolerations, wantTpl.Spec.Tolerations) ||
			!optionalJSONEqual(live.Spec.Affinity, wantTpl.Spec.Affinity) ||
			live.Spec.PriorityClassName != wantTpl.Spec.PriorityClassName ||
			effectiveGracePeriod(live.Spec.TerminationGracePeriodSeconds) != effectiveGracePeriod(wantTpl.Spec.TerminationGracePeriodSeconds)
	}
	return changed, nil
}

// ReconcileV1Alpha2ManagedImageUpgrade applies one workload image generation
// only while membership is idle. The Deployment retires one Pod at a time;
// the surviving quorum admits and restores its replacement before the next Pod.
func ReconcileV1Alpha2ManagedImageUpgrade(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile) error {
	store := &V1Alpha2StatusStore{Kube: kube}
	snapshot, err := store.Load(ctx, ref)
	if err != nil {
		return err
	}
	if _, err := snapshot.BootstrapPlan(); err != nil {
		return err
	}
	if profile.HasGuardProfile() {
		// Guarded Rolling owns even same-image template changes. Never let
		// this generic path bypass a deferred or refused admission.
		if strategy, err := guardDeploymentStrategy(snapshot); err != nil || strategy != "BlueGreen" {
			return err
		}
	}
	admission, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return err
	}
	_, pending := admission.Pending()
	_, scaling, err := admission.ReplicaStep()
	if err != nil {
		return err
	}
	repair, hasRepair := admission.Repair()
	if pending || hasV1Alpha2Transition(admission.Transition()) || admission.SQLReservationsClosed() || scaling || (hasRepair && repair.State == "Closed") || guardRolloutPending(admission.status) {
		return nil
	}
	rawCluster, err := json.Marshal(snapshot.object)
	if err != nil {
		return err
	}
	cluster, err := DecodeV1Alpha2Cluster(rawCluster)
	if err != nil {
		return err
	}
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return err
	}
	base := "/apis/apps/v1/namespaces/" + ref.Namespace + "/deployments/" + name
	var live map[string]json.RawMessage
	if err := kube.Get(ctx, base, &live); err != nil {
		return err
	}
	var dep struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Spec             struct {
			Replicas *int32                    `json:"replicas"`
			Strategy json.RawMessage           `json:"strategy"`
			Template managedDeploymentTemplate `json:"template"`
		} `json:"spec"`
		Status struct {
			Replicas           int32 `json:"replicas"`
			ReadyReplicas      int32 `json:"readyReplicas"`
			UpdatedReplicas    int32 `json:"updatedReplicas"`
			ObservedGeneration int64 `json:"observedGeneration"`
		} `json:"status"`
	}
	b, _ := json.Marshal(live)
	if json.Unmarshal(b, &dep) != nil || dep.APIVersion != "apps/v1" || dep.Kind != "Deployment" || dep.Metadata.Name != name || dep.Metadata.Namespace != ref.Namespace || dep.Metadata.UID != admission.Authority().Binding.DeploymentUID || dep.Metadata.DeletionTimestamp != nil || !bootstrapOwner(dep.Metadata, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) || dep.Spec.Replicas == nil {
		return fmt.Errorf("managed image upgrade Deployment identity mismatch")
	}
	if dep.Status.ObservedGeneration != dep.Metadata.Generation || dep.Status.ReadyReplicas != *dep.Spec.Replicas || dep.Status.UpdatedReplicas != *dep.Spec.Replicas {
		return nil
	}
	wantTpl := cluster.Spec.Workload.PodTemplate
	if len(dep.Spec.Template.Spec.Containers) != len(wantTpl.Spec.Containers) {
		return fmt.Errorf("managed image upgrade container set changed")
	}
	for i, c := range dep.Spec.Template.Spec.Containers {
		want := wantTpl.Spec.Containers[i]
		if c.Name != want.Name {
			return fmt.Errorf("managed image upgrade container identity changed")
		}
		if !cluster.Spec.ManagedPVC() && c.Image != want.Image {
			return fmt.Errorf("in-place image upgrade is unsupported for NoPVC clusters; use blue-green replacement")
		}
	}
	tplChanged, err := managedPodTemplateChanged(dep.Spec.Template, wantTpl, profile, true, false, false)
	if err != nil {
		return err
	}
	changed := !managedRolloutStrategyMatches(dep.Spec.Strategy) || tplChanged
	if !changed {
		return nil
	}
	var next map[string]any
	if json.Unmarshal(b, &next) != nil {
		return fmt.Errorf("invalid managed image upgrade Deployment")
	}
	if err := setManagedUpgradeTemplate(ref, profile, cluster.Spec, asObject(next["spec"])); err != nil {
		return err
	}
	meta := asObject(next["metadata"])
	delete(meta, "generation")
	delete(meta, "managedFields")
	delete(meta, "creationTimestamp")
	var written map[string]json.RawMessage
	if err := kube.Put(ctx, base, next, &written); err != nil {
		return err
	}
	writtenMeta, _ := json.Marshal(written["metadata"])
	var wm v1alpha2BootstrapMetadata
	var writtenSpec map[string]json.RawMessage
	if json.Unmarshal(writtenMeta, &wm) != nil || wm.UID != dep.Metadata.UID || wm.ResourceVersion == dep.Metadata.ResourceVersion || json.Unmarshal(written["spec"], &writtenSpec) != nil || !managedRolloutStrategyMatches(writtenSpec["strategy"]) {
		return fmt.Errorf("managed image upgrade readback mismatch")
	}
	return nil
}

func setManagedUpgradeTemplate(ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile, cluster V1Alpha2ClusterSpec, spec object) error {
	wantTpl := cluster.Workload.PodTemplate
	podSpec, err := V1Alpha2ManagedSQLPodSpec(ref, profile, wantTpl.Spec.Containers, runtimeProfileKey(cluster.RuntimeProfileRef))
	if err != nil {
		return err
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, wantTpl); err != nil {
		return err
	}
	tpl := asObject(spec["template"])
	if tpl == nil {
		return fmt.Errorf("missing Deployment template")
	}
	spec["strategy"] = managedRolloutStrategy()
	tplMeta := asObject(tpl["metadata"])
	if tplMeta == nil {
		tplMeta = map[string]any{}
		tpl["metadata"] = tplMeta
	}
	if err := ApplyV1Alpha2PodTemplateMetadata(tplMeta, wantTpl); err != nil {
		return err
	}
	tpl["spec"] = podSpec
	return nil
}

// A new learner can replace a voter only after that voter is absent. A surge
// Pod would wait for admission while Kubernetes waits for it to become Ready.
// Remove one Pod first, retaining quorum while its replacement catches up.
func managedRolloutStrategy() map[string]any {
	return map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 0, "maxUnavailable": 1}}
}

func managedRolloutStrategyMatches(raw json.RawMessage) bool {
	expected, _ := json.Marshal(managedRolloutStrategy())
	return sameJSON(raw, expected)
}

func stripOperatorInjectedEnv(env []V1Alpha2EnvVar) []V1Alpha2EnvVar {
	var out []V1Alpha2EnvVar
	for _, e := range env {
		switch e.Name {
		case "POD_UID", "POD_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", GenerationGuardEnv:
			continue
		}
		out = append(out, e)
	}
	return out
}

// embeddedEnvEqual compares user-supplied primary container env vars only.
// Operator-injected identity vars and GenerationGuardEnv are skipped here;
// GenerationGuardEnv is validated separately by embeddedGenerationGuardEqual
// and enforced on guarded NoPVC clusters by checkGuardPod.
func embeddedEnvEqual(live, want []V1Alpha2EnvVar) bool {
	return userEnvEqual(stripOperatorInjectedEnv(live), want)
}

func userEnvEqual(live, want []V1Alpha2EnvVar) bool {
	if len(live) != len(want) {
		return false
	}
	for i := range live {
		if live[i].Name != want[i].Name || !embeddedEnvValueEqual(live[i], want[i]) || !embeddedEnvValueFromEqual(live[i].ValueFrom, want[i].ValueFrom) {
			return false
		}
	}
	return true
}

func embeddedGenerationGuardEqual(live []V1Alpha2EnvVar, profile V1Alpha2RuntimeProfile) bool {
	found := false
	value := ""
	for _, e := range live {
		if e.Name != GenerationGuardEnv {
			continue
		}
		if found || len(e.ValueFrom) != 0 {
			return false
		}
		found = true
		if e.Value != nil {
			value = *e.Value
		}
	}
	if !profile.HasGuardProfile() {
		return !found
	}
	return found && value == profile.GuardVersion()
}

func embeddedEnvValueEqual(a, b V1Alpha2EnvVar) bool {
	if len(a.ValueFrom) == 0 && len(b.ValueFrom) == 0 {
		value := func(p *string) string {
			if p == nil {
				return ""
			}
			return *p
		}
		return value(a.Value) == value(b.Value)
	}
	return reflect.DeepEqual(a.Value, b.Value)
}

func embeddedEnvValueFromEqual(a, b json.RawMessage) bool {
	if len(a) == 0 || len(b) == 0 {
		return len(a) == 0 && len(b) == 0
	}
	normalize := func(raw json.RawMessage) ([]byte, error) {
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
		normalizeEmbeddedEnvValueFrom(value)
		return json.Marshal(value)
	}
	left, errA := normalize(a)
	right, errB := normalize(b)
	return errA == nil && errB == nil && sameJSON(left, right)
}

func embeddedProbeEqual(live, want *V1Alpha2Probe) bool {
	if live == nil || want == nil {
		return live == nil && want == nil
	}
	if live.HTTPGet == nil || want.HTTPGet == nil {
		return live.HTTPGet == nil && want.HTTPGet == nil && normalizedProbeEqual(live, want)
	}
	path := func(p string) string {
		if p == "" {
			return "/"
		}
		return p
	}
	def := func(v *int32, d int32) int32 {
		if v == nil {
			return d
		}
		return *v
	}
	return live.HTTPGet.Port == want.HTTPGet.Port && path(live.HTTPGet.Path) == path(want.HTTPGet.Path) && def(live.InitialDelaySeconds, 0) == def(want.InitialDelaySeconds, 0) && def(live.PeriodSeconds, 10) == def(want.PeriodSeconds, 10) && def(live.TimeoutSeconds, 1) == def(want.TimeoutSeconds, 1) && def(live.SuccessThreshold, 1) == def(want.SuccessThreshold, 1) && def(live.FailureThreshold, 3) == def(want.FailureThreshold, 3)
}

func isReservedPodVolume(name string) bool {
	return name == V1Alpha2BootstrapVolume || name == V1Alpha2ManagedRuntimeProfileVolume || name == "tmp"
}

func auxVolumeMounts(mounts []V1Alpha2VolumeMount) []V1Alpha2VolumeMount {
	var out []V1Alpha2VolumeMount
	for _, m := range mounts {
		if !isReservedPodVolume(m.Name) {
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func stripReservedVolumes(volumes []json.RawMessage) []json.RawMessage {
	var out []json.RawMessage
	for _, raw := range volumes {
		var vol struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &vol) == nil && isReservedPodVolume(vol.Name) {
			continue
		}
		out = append(out, raw)
	}
	return out
}

func auxVolumesEqual(live, want []json.RawMessage) bool {
	filtered := stripReservedVolumes(live)
	for i, raw := range filtered {
		filtered[i] = normalizeAuxVolumeJSON(raw)
	}
	normWant := make([]json.RawMessage, len(want))
	for i, raw := range want {
		normWant[i] = normalizeAuxVolumeJSON(raw)
	}
	return jsonSliceEqual(filtered, normWant)
}

func normalizeTolerationJSON(raw json.RawMessage) json.RawMessage {
	var tol map[string]json.RawMessage
	if json.Unmarshal(raw, &tol) != nil {
		return raw
	}
	if sameJSON(tol["operator"], json.RawMessage(`"Equal"`)) {
		delete(tol, "operator")
		if b, err := json.Marshal(tol); err == nil {
			return b
		}
	}
	return raw
}

func tolerationsEqual(live, want []json.RawMessage) bool {
	if len(live) != len(want) {
		return false
	}
	for i := range live {
		if !sameJSON(normalizeTolerationJSON(live[i]), normalizeTolerationJSON(want[i])) {
			return false
		}
	}
	return true
}

func normalizeAuxVolumeJSON(raw json.RawMessage) json.RawMessage {
	var v map[string]json.RawMessage
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	changed := false
	for _, srcKey := range []string{"configMap", "secret", "projected", "downwardAPI"} {
		var src map[string]json.RawMessage
		if len(v[srcKey]) > 0 && json.Unmarshal(v[srcKey], &src) == nil {
			if sameJSON(src["defaultMode"], json.RawMessage("420")) {
				delete(src, "defaultMode")
				v[srcKey], _ = json.Marshal(src)
				changed = true
			}
		}
	}
	if !changed {
		return raw
	}
	b, err := json.Marshal(v)
	if err != nil {
		return raw
	}
	return b
}

const kubectlRestartedAtAnnotation = "kubectl.kubernetes.io/restartedAt"

func userPodMetadata(meta *V1Alpha2PodMetadata) (labels, annotations map[string]string) {
	if meta == nil {
		return nil, nil
	}
	if len(meta.Labels) > 0 {
		labels = map[string]string{}
		for k, v := range meta.Labels {
			if !strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				labels[k] = v
			}
		}
		if len(labels) == 0 {
			labels = nil
		}
	}
	annotations = rolloutIndependentAnnotations(meta.Annotations)
	if len(annotations) == 0 {
		annotations = nil
	}
	return labels, annotations
}

func podMetadataEqual(live, want *V1Alpha2PodMetadata) bool {
	liveLabels, liveAnn := userPodMetadata(live)
	wantLabels, wantAnn := userPodMetadata(want)
	return stringMapEqual(liveLabels, wantLabels) && stringMapEqual(liveAnn, wantAnn)
}

func rolloutIndependentAnnotations(annotations map[string]string) map[string]string {
	result := make(map[string]string, len(annotations))
	for key, value := range annotations {
		if key != kubectlRestartedAtAnnotation {
			result[key] = value
		}
	}
	return result
}

func stringMapEqual(a, b map[string]string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func jsonSliceEqual(a, b []json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameJSON(a[i], b[i]) {
			return false
		}
	}
	return true
}

func optionalJSONEqual(a, b json.RawMessage) bool {
	ta := bytes.TrimSpace(a)
	tb := bytes.TrimSpace(b)
	if len(ta) == 0 && len(tb) == 0 {
		return true
	}
	return sameJSON(a, b)
}

func effectiveGracePeriod(v *int64) int64 {
	if v == nil {
		return 30
	}
	return *v
}

func containerResourcesEqual(live, want json.RawMessage) bool {
	isEmpty := func(raw json.RawMessage) bool {
		t := bytes.TrimSpace(raw)
		return len(t) == 0 || string(t) == "null" || string(t) == "{}"
	}
	if isEmpty(want) {
		if isEmpty(live) {
			return true
		}
		defaultRes, _ := json.Marshal(V1Alpha2ManagedResources(false))
		return semanticResourcesEqual(live, defaultRes)
	}
	if isEmpty(live) {
		return false
	}
	return semanticResourcesEqual(live, want)
}

func parseSemanticResourceMap(raw json.RawMessage) (map[string]map[string]string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, false
	}
	var outer map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &outer); err != nil || outer == nil {
		return nil, false
	}
	out := make(map[string]map[string]string, len(outer))
	for section, secRaw := range outer {
		if section != "requests" && section != "limits" {
			return nil, false
		}
		secTrim := bytes.TrimSpace(secRaw)
		if string(secTrim) == "null" {
			continue
		}
		var entries map[string]any
		d := json.NewDecoder(bytes.NewReader(secTrim))
		d.UseNumber()
		if err := d.Decode(&entries); err != nil {
			return nil, false
		}
		if len(entries) == 0 {
			continue
		}
		secMap := make(map[string]string, len(entries))
		for k, v := range entries {
			switch val := v.(type) {
			case string:
				secMap[k] = val
			case json.Number:
				if _, ok := managedQuantity(val.String()); !ok {
					return nil, false
				}
				secMap[k] = val.String()
			default:
				return nil, false
			}
		}
		out[section] = secMap
	}
	return out, true
}

func canonicalizeSemanticResources(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, true
	}
	parsed, ok := parseSemanticResourceMap(trimmed)
	if !ok {
		return nil, false
	}
	if len(parsed) == 0 {
		return nil, true
	}
	canonical := make(map[string]map[string]string, len(parsed))
	for section, entries := range parsed {
		sec := make(map[string]string, len(entries))
		for k, v := range entries {
			if q, ok := managedQuantity(v); ok {
				sec[k] = q.RatString()
			} else {
				sec[k] = v
			}
		}
		canonical[section] = sec
	}
	b, err := json.Marshal(canonical)
	if err != nil {
		return nil, false
	}
	return b, false
}

func semanticResourcesEqual(a, b json.RawMessage) bool {
	if sameJSON(a, b) {
		return true
	}
	am, okA := parseSemanticResourceMap(a)
	bm, okB := parseSemanticResourceMap(b)
	if !okA || !okB || len(am) != len(bm) {
		return false
	}
	for section, aEntries := range am {
		bEntries, ok := bm[section]
		if !ok || len(aEntries) != len(bEntries) {
			return false
		}
		for k, av := range aEntries {
			bv, ok := bEntries[k]
			if !ok {
				return false
			}
			if av == bv {
				continue
			}
			aq, okAQ := managedQuantity(av)
			bq, okBQ := managedQuantity(bv)
			if !okAQ || !okBQ || aq.Cmp(bq) != 0 {
				return false
			}
		}
	}
	return true
}

func normalizedPortsEqual(live, want []V1Alpha2ContainerPort) bool {
	if len(live) == 0 && len(want) == 0 {
		return true
	}
	if len(live) != len(want) {
		return false
	}
	norm := func(p V1Alpha2ContainerPort) V1Alpha2ContainerPort {
		if p.Protocol == "" {
			p.Protocol = "TCP"
		} else {
			p.Protocol = strings.ToUpper(p.Protocol)
		}
		return p
	}
	for i := range live {
		if norm(live[i]) != norm(want[i]) {
			return false
		}
	}
	return true
}

func normalizedProbeEqual(live, want *V1Alpha2Probe) bool {
	norm := func(p *V1Alpha2Probe) (initialDelay, period, timeout, success, failure int32) {
		period, timeout, success, failure = 5, 2, 1, 3
		if p == nil {
			return
		}
		if p.InitialDelaySeconds != nil {
			initialDelay = *p.InitialDelaySeconds
		}
		if p.PeriodSeconds != nil {
			period = *p.PeriodSeconds
		}
		if p.TimeoutSeconds != nil {
			timeout = *p.TimeoutSeconds
		}
		if p.SuccessThreshold != nil {
			success = *p.SuccessThreshold
		}
		if p.FailureThreshold != nil {
			failure = *p.FailureThreshold
		}
		return
	}
	li, lp, lt, ls, lf := norm(live)
	wi, wp, wt, ws, wf := norm(want)
	return li == wi && lp == wp && lt == wt && ls == ws && lf == wf
}

func volumeMountsEqual(live, want []V1Alpha2VolumeMount) bool {
	if len(live) == 0 && len(want) == 0 {
		return true
	}
	return reflect.DeepEqual(live, want)
}
