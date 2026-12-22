package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// WorkloadTransition records the approved workload and the pre-stop roster.
// Persist the returned capture before scaling to zero. All methods use kube.Namespace.
type WorkloadTransition struct {
	Operation   string
	Kind        string // Deployment or StatefulSet
	Name        string
	UID         string
	NodeIDs     []string
	Pods        []WorkloadTransitionPod
	Generation  int64
	ReplicaSets map[string]int64
}

type WorkloadTransitionPod struct {
	Pod, PodUID, NodeID, ContainerID, OwnerName, OwnerUID string
}

type transitionOwner struct {
	APIVersion, Kind, Name, UID string
	Controller                  bool
}

type transitionWorkload struct {
	Metadata struct {
		Namespace, Name, UID string
		Generation           int64
		Labels               map[string]string
		DeletionTimestamp    *string
		OwnerReferences      []transitionOwner
	}
	Spec struct {
		Replicas            *int
		PodManagementPolicy string
		Paused              bool
		Selector            struct {
			MatchLabels      map[string]string
			MatchExpressions []json.RawMessage
		}
	}
	Status struct {
		ObservedGeneration      int64
		Replicas, ReadyReplicas int
	}
}

func transitionList[T any](ctx context.Context, kube *Kubernetes, path string) ([]T, error) {
	var list struct {
		Metadata struct{ Continue string }
		Items    []T
	}
	if err := kube.Get(ctx, path, &list); err != nil {
		return nil, err
	}
	if list.Items == nil || list.Metadata.Continue != "" {
		return nil, fmt.Errorf("incomplete transition inventory: %s", path)
	}
	return list.Items, nil
}

func (w WorkloadTransition) check(kube *Kubernetes) error {
	if kube == nil || !validNamespace(kube.Namespace) || !validNamespace(w.Name) || !validNamespace(w.Operation) || w.UID == "" ||
		!(w.Kind == "Deployment" && len(w.NodeIDs) == 1 || w.Kind == "StatefulSet" && len(w.NodeIDs) >= 3) {
		return fmt.Errorf("invalid transition workload identity or voter count")
	}
	for i, id := range w.NodeIDs {
		if strings.TrimSpace(id) == "" || slices.Contains(w.NodeIDs[:i], id) {
			return fmt.Errorf("invalid transition voter roster")
		}
	}
	return nil
}

func (obj transitionWorkload) stable(namespace string, replicas, retained int) bool {
	m, s := obj.Metadata, obj.Status
	return m.Namespace == namespace && m.Name != "" && m.UID != "" && m.DeletionTimestamp == nil && m.Generation > 0 &&
		s.ObservedGeneration == m.Generation && obj.Spec.Replicas != nil && *obj.Spec.Replicas == replicas &&
		(s.Replicas == replicas || s.Replicas == replicas+retained) && s.ReadyReplicas == replicas
}

// Read the workload and every controlled ReplicaSet, including old revisions.
// Only the one expected scale generation is permitted between snapshots.
func (w *WorkloadTransition) controllers(ctx context.Context, kube *Kubernetes, stopped bool) (map[string]string, map[string]transitionOwner, error) {
	root := "/apis/apps/v1/namespaces/" + kube.Namespace + "/"
	var obj transitionWorkload
	if err := kube.Get(ctx, root+strings.ToLower(w.Kind)+"s/"+w.Name, &obj); err != nil {
		return nil, nil, err
	}
	count := len(w.NodeIDs)
	if stopped {
		count = 0
	}
	meta, sel := obj.Metadata, obj.Spec.Selector
	if meta.Name != w.Name || meta.UID != w.UID || meta.Labels["rhiza.io/mode-transition"] != w.Operation ||
		meta.DeletionTimestamp != nil || obj.Spec.Replicas == nil || *obj.Spec.Replicas != count ||
		len(sel.MatchLabels) == 0 || len(sel.MatchExpressions) != 0 || obj.Spec.Paused || w.Kind == "StatefulSet" && obj.Spec.PodManagementPolicy != "Parallel" {
		return nil, nil, fmt.Errorf("transition workload is not opted in and stable at %d replicas", count)
	}
	if stopped && (w.Generation <= 0 || meta.Generation != w.Generation+1) {
		return nil, nil, fmt.Errorf("transition workload generation changed")
	}
	// StatefulSet counts created Pods, even those held during deletion, in
	// status.replicas. Only permit that exact count alongside zero desired
	// and ready replicas; readRoster must still verify every terminal UID.
	retained := 0
	if stopped && w.Kind == "StatefulSet" {
		retained = len(w.NodeIDs)
	}
	if !obj.stable(kube.Namespace, count, retained) {
		return nil, nil, ErrWorkloadTransitionPending
	}
	if !stopped {
		w.Generation = meta.Generation
	}
	owners := map[string]transitionOwner{}
	owner := transitionOwner{"apps/v1", w.Kind, w.Name, w.UID, true}
	if w.Kind == "StatefulSet" {
		owners[w.UID] = owner
		return sel.MatchLabels, owners, nil
	}
	sets, err := transitionList[transitionWorkload](ctx, kube, root+"replicasets")
	if err != nil {
		return nil, nil, err
	}
	active := 0
	for _, rs := range sets {
		m := rs.Metadata
		if !slices.ContainsFunc(m.OwnerReferences, func(o transitionOwner) bool { return o.UID == w.UID }) {
			continue
		}
		if stopped && w.ReplicaSets[m.UID] > 0 && (m.Generation < w.ReplicaSets[m.UID] || m.Generation == w.ReplicaSets[m.UID] && !rs.stable(kube.Namespace, 0, 0)) {
			return nil, nil, ErrWorkloadTransitionPending
		}
		if len(m.OwnerReferences) != 1 || m.OwnerReferences[0] != owner || rs.Spec.Replicas == nil || !rs.stable(kube.Namespace, *rs.Spec.Replicas, 0) ||
			*rs.Spec.Replicas < 0 || *rs.Spec.Replicas > count {
			return nil, nil, fmt.Errorf("unstable transition ReplicaSet")
		}
		if stopped {
			if w.ReplicaSets[m.UID] != m.Generation {
				return nil, nil, fmt.Errorf("transition ReplicaSet generation changed")
			}
		} else {
			w.ReplicaSets[m.UID] = m.Generation + int64(*rs.Spec.Replicas)
		}
		active += *rs.Spec.Replicas
		owners[m.UID] = transitionOwner{"apps/v1", "ReplicaSet", m.Name, m.UID, true}
	}
	if active != count || len(owners) != len(w.ReplicaSets) || len(owners) == 0 {
		return nil, nil, fmt.Errorf("transition ReplicaSet roster mismatch")
	}
	return sel.MatchLabels, owners, nil
}

// ErrWorkloadTransitionPending means controllers or kubelets have not converged yet.
var ErrWorkloadTransitionPending = errors.New("waiting for transition workload evidence")

func (w WorkloadTransition) hold() string { return "transition.rhiza.io/" + w.Operation }

func (w *WorkloadTransition) readRoster(ctx context.Context, kube *Kubernetes, stopped bool) ([]WorkloadTransitionPod, error) {
	labels, owners, err := w.controllers(ctx, kube, stopped)
	if err != nil {
		return nil, err
	}
	list, err := transitionList[transitionPod](ctx, kube, "/api/v1/namespaces/"+kube.Namespace+"/pods")
	if err != nil {
		return nil, err
	}
	roster := make([]WorkloadTransitionPod, len(w.NodeIDs))
	seen := map[string]bool{}
	for _, p := range list {
		m := p.Metadata
		selected := true
		for k, v := range labels {
			if got, ok := m.Labels[k]; !ok || got != v {
				selected = false
				break
			}
		}
		var owner transitionOwner
		owned := false
		for _, raw := range m.OwnerReferences {
			if err := json.Unmarshal(raw, &owner); err != nil {
				return nil, err
			}
			if _, ok := owners[owner.UID]; ok {
				owned = true
			}
		}
		if !owned && !selected {
			continue
		}
		if !owned || !selected || len(m.OwnerReferences) != 1 || owners[owner.UID] != owner || m.Namespace != kube.Namespace ||
			m.UID == "" || seen[m.UID] || !transitionPodName(m.Name) {
			return nil, fmt.Errorf("ambiguous transition Pod ownership")
		}
		seen[m.UID] = true
		i := 0
		if w.Kind == "StatefulSet" {
			i, err = strconv.Atoi(strings.TrimPrefix(m.Name, w.Name+"-"))
			if err != nil || i < 0 || i >= len(roster) || m.Name != w.Name+"-"+strconv.Itoa(i) {
				return nil, fmt.Errorf("invalid transition voter ordinal")
			}
		}
		if roster[i].Pod != "" {
			return nil, fmt.Errorf("duplicate transition Pod")
		}
		if err := w.checkPod(p, stopped); err != nil {
			return nil, err
		}
		containerID, ok := primaryContainerStatusID(p)
		if !ok {
			return nil, fmt.Errorf("ambiguous transition container identity")
		}
		roster[i] = WorkloadTransitionPod{m.Name, m.UID, w.NodeIDs[i], containerID, owner.Name, owner.UID}
	}
	if len(seen) != len(roster) {
		return nil, fmt.Errorf("incomplete transition Pod roster")
	}
	return roster, nil
}

func transitionPodName(name string) bool {
	for _, part := range strings.Split(name, ".") {
		if !validNamespace(part) {
			return false
		}
	}
	return len(name) <= 253
}

func primaryContainerStatusID(p transitionPod) (string, bool) {
	if len(p.Spec.Containers) == 0 || p.Spec.Containers[0].Name == "" {
		return "", false
	}
	name := p.Spec.Containers[0].Name
	for _, s := range p.Status.ContainerStatuses {
		if s.Name == name && s.ContainerID != "" {
			return s.ContainerID, true
		}
	}
	return "", false
}

func (w WorkloadTransition) checkPod(p transitionPod, stopped bool) error {
	m, s, t := p.Metadata, p.Spec, p.Status
	if s.RestartPolicy != "Always" || len(s.Containers) == 0 || len(s.InitContainers)+len(s.EphemeralContainers) != 0 ||
		len(t.ContainerStatuses) != len(s.Containers) || len(t.InitContainerStatuses)+len(t.EphemeralContainerStatuses) != 0 {
		return fmt.Errorf("transition requires at least one application container with matching statuses")
	}
	statuses := make(map[string]int, len(t.ContainerStatuses))
	for i, st := range t.ContainerStatuses {
		if st.Name == "" {
			return fmt.Errorf("ambiguous transition container identity or restart history")
		}
		if _, dup := statuses[st.Name]; dup {
			return fmt.Errorf("ambiguous transition container identity or restart history")
		}
		statuses[st.Name] = i
	}
	for _, c := range s.Containers {
		idx, ok := statuses[c.Name]
		if c.Name == "" || !ok || c.RestartPolicy != nil || len(c.RestartPolicyRules) > 0 {
			return fmt.Errorf("ambiguous transition container identity or restart history")
		}
		r := t.ContainerStatuses[idx]
		if r.ContainerID == "" || r.RestartCount == nil || *r.RestartCount != 0 || len(r.LastState) > 0 || r.State.Waiting != nil {
			return fmt.Errorf("ambiguous transition container identity or restart history")
		}
		if !stopped {
			if m.DeletionTimestamp != nil || t.Phase != "Running" || !r.Ready || r.State.Running == nil || r.State.Terminated != nil {
				return fmt.Errorf("transition Pod is not running and ready")
			}
			continue
		}
		if !slices.Contains(m.Finalizers, w.hold()) {
			return fmt.Errorf("transition Pod hold missing")
		}
		if t.Phase == "Running" && r.State.Running != nil && r.State.Terminated == nil {
			return ErrWorkloadTransitionPending
		}
		if m.DeletionTimestamp == nil || *m.DeletionTimestamp == "" || r.State.Terminated == nil || r.State.Terminated.ContainerID != r.ContainerID {
			return fmt.Errorf("transition Pod lacks terminal evidence for captured container")
		}
	}
	if !stopped {
		return nil
	}
	if err := verifyCleanTransitionExit(p); err != nil {
		return err
	}
	switch t.Phase {
	case "Running":
		// The kubelet can publish the container exit before the terminal phase.
		return ErrWorkloadTransitionPending
	case "Succeeded":
		return nil
	default:
		return fmt.Errorf("unexpected transition Pod phase %q", t.Phase)
	}
}

// CaptureWorkloadTransition reads the complete running roster without modifying Pods.
// Persist this result before HoldWorkloadTransition and keep exclusive scale authority.
func CaptureWorkloadTransition(ctx context.Context, kube *Kubernetes, w WorkloadTransition) (WorkloadTransition, error) {
	if err := w.check(kube); err != nil {
		return WorkloadTransition{}, err
	}
	w.ReplicaSets = map[string]int64{}
	pods, err := w.readRoster(ctx, kube, false)
	if err != nil {
		return WorkloadTransition{}, err
	}
	w.Pods = pods
	return w, nil
}

// HoldWorkloadTransition pins only the persisted roster. A retry after a partial
// write must never adopt a replacement, even for a Pod not yet held.
func HoldWorkloadTransition(ctx context.Context, kube *Kubernetes, w WorkloadTransition) error {
	current, err := CaptureWorkloadTransition(ctx, kube, w)
	if err != nil {
		return err
	}
	if current.Generation != w.Generation || !maps.Equal(current.ReplicaSets, w.ReplicaSets) || !slices.Equal(current.Pods, w.Pods) {
		return fmt.Errorf("transition source changed before hold")
	}
	for _, p := range w.Pods {
		if err := w.setHold(ctx, kube, p, true); err != nil {
			return err
		}
	}
	return nil
}

// VerifyWorkloadTransition verifies process exit and recreation prevention.
// It does not replace FinalizeTransition's storage and membership checks.
func VerifyWorkloadTransition(ctx context.Context, kube *Kubernetes, w WorkloadTransition) error {
	if err := w.check(kube); err != nil {
		return err
	}
	pods, err := w.readRoster(ctx, kube, true)
	if err != nil {
		return err
	}
	if !slices.Equal(w.Pods, pods) {
		return fmt.Errorf("transition source identity changed")
	}
	return ctx.Err()
}

// ReleaseWorkloadTransition removes only this operation's holds after approval.
// Already removed Pods are tolerated here only, never as evidence of exit.
func ReleaseWorkloadTransition(ctx context.Context, kube *Kubernetes, w WorkloadTransition) error {
	if err := w.check(kube); err != nil {
		return err
	}
	for _, p := range w.Pods {
		if err := w.setHold(ctx, kube, p, false); err != nil {
			return err
		}
	}
	return nil
}

func (w WorkloadTransition) setHold(ctx context.Context, kube *Kubernetes, p WorkloadTransitionPod, add bool) error {
	if !transitionPodName(p.Pod) || p.PodUID == "" {
		return fmt.Errorf("invalid transition Pod identity")
	}
	path := "/api/v1/namespaces/" + kube.Namespace + "/pods/" + p.Pod
	var raw json.RawMessage
	if err := kube.Get(ctx, path, &raw); err != nil {
		if !add && apiNotFound(err) {
			return nil
		}
		return err
	}
	var pod transitionPod
	if err := json.Unmarshal(raw, &pod); err != nil {
		return err
	}
	m := pod.Metadata
	if m.Name != p.Pod || m.Namespace != kube.Namespace || m.UID != p.PodUID || m.ResourceVersion == "" {
		return fmt.Errorf("transition Pod changed before hold update")
	}
	if !add && !slices.Contains(m.Finalizers, w.hold()) {
		return nil
	}
	if err := w.checkPod(pod, !add); err != nil {
		return err
	}
	containerID, ok := primaryContainerStatusID(pod)
	if !ok || containerID != p.ContainerID {
		return fmt.Errorf("transition container changed before hold update")
	}
	if add {
		var owner transitionOwner
		kind := w.Kind
		if kind == "Deployment" {
			kind = "ReplicaSet"
		}
		if len(m.OwnerReferences) != 1 || json.Unmarshal(m.OwnerReferences[0], &owner) != nil ||
			owner != (transitionOwner{"apps/v1", kind, p.OwnerName, p.OwnerUID, true}) {
			return fmt.Errorf("transition Pod owner changed before hold")
		}
		if slices.Contains(m.Finalizers, w.hold()) {
			return nil
		}
		m.Finalizers = append(m.Finalizers, w.hold())
	} else {
		m.Finalizers = slices.DeleteFunc(m.Finalizers, func(f string) bool { return f == w.hold() })
	}
	// Preserve resourceVersion for CAS and opaque fields (including large integers).
	var obj, metadata map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return err
	}
	if err := json.Unmarshal(obj["metadata"], &metadata); err != nil {
		return err
	}
	finals, err := json.Marshal(m.Finalizers)
	if err != nil {
		return err
	}
	metadata["finalizers"] = finals
	obj["metadata"], err = json.Marshal(metadata)
	if err != nil {
		return err
	}
	var updated transitionPod
	if err := kube.Put(ctx, path, obj, &updated); err != nil {
		return err
	}
	if updated.Metadata.UID != p.PodUID || slices.Contains(updated.Metadata.Finalizers, w.hold()) != add {
		return fmt.Errorf("transition Pod hold update not acknowledged")
	}
	return nil
}
