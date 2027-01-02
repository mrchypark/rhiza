package operator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"time"
)

type modeSpec struct {
	Operation     string   `json:"operation"`
	ClusterID     string   `json:"clusterID"`
	SourceLocal   *bool    `json:"sourceLocal"`
	Deployment    string   `json:"deployment"`
	StatefulSet   string   `json:"statefulSet"`
	HAReplicas    int      `json:"haReplicas"`
	SourceNodeIDs []string `json:"sourceNodeIDs"`
}

type modeStatus struct {
	Phase              string             `json:"phase"`
	Reason             string             `json:"reason,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration"`
	Source             WorkloadTransition `json:"source"`
	TargetUID          string             `json:"targetUID"`
	TargetGeneration   int64              `json:"targetGeneration"`
}

type modeRequest struct {
	APIVersion string       `json:"apiVersion"`
	Kind       string       `json:"kind"`
	Metadata   modeMetadata `json:"metadata"`
	Spec       modeSpec     `json:"spec"`
	Status     modeStatus   `json:"status"`
}

const modeVersion = "rhiza.mrchypark.dev/v1alpha1"

func modeRequests(k *Kubernetes) string {
	return "/apis/" + modeVersion + "/namespaces/" + k.Namespace + "/rhizamodetransitions"
}

type modeFinalizer func(context.Context, string, WorkloadTransition) error

// RunModeController polls one immutable request to completion, or watches a
// dedicated namespace when name is empty. Run one exclusive controller; never
// combine it with other scalers, GitOps reconciliation, or automatic recovery.
func RunModeController(ctx context.Context, k *Kubernetes, name string, finalize modeFinalizer) error {
	if k == nil || !validNamespace(k.Namespace) || name != "" && !validNamespace(name) || finalize == nil {
		return errors.New("invalid mode controller configuration")
	}
	tick := time.NewTicker(operatorTimeouts().ModePollInterval)
	defer tick.Stop()
	for {
		if name != "" {
			done, err := reconcileMode(ctx, k, name, finalize)
			if err != nil || done {
				return err
			}
		} else if err := pollModes(ctx, k, finalize); err != nil {
			log.Printf("mode controller: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func pollModes(ctx context.Context, k *Kubernetes, finalize modeFinalizer) error {
	requests, err := transitionList[modeRequest](ctx, k, modeRequests(k))
	if err != nil {
		return err
	}
	for _, r := range requests {
		if r.Metadata.DeletionTimestamp != nil || !validNamespace(r.Metadata.Name) || r.Status.Phase == "Succeeded" || r.Status.Phase == "Failed" {
			continue
		}
		if _, err := reconcileMode(ctx, k, r.Metadata.Name, finalize); err != nil {
			log.Printf("mode transition %s: %v", r.Metadata.Name, err)
		}
	}
	return nil
}

func (r *modeRequest) persist(ctx context.Context, k *Kubernetes, phase string) error {
	next := *r
	next.Status.Phase = phase
	next.Status.ObservedGeneration = r.Metadata.Generation
	var saved modeRequest
	if err := k.Put(ctx, modeRequests(k)+"/"+r.Metadata.Name+"/status", &next, &saved); err != nil {
		return err
	}
	m := saved.Metadata
	if m.UID != r.Metadata.UID || m.Generation != r.Metadata.Generation || m.DeletionTimestamp != nil || m.ResourceVersion == "" || m.ResourceVersion == r.Metadata.ResourceVersion || saved.Status.Phase != phase {
		return errors.New("unconfirmed mode transition status")
	}
	r.Status.Phase = phase
	r.Status.ObservedGeneration = r.Metadata.Generation
	r.Metadata.ResourceVersion = m.ResourceVersion
	return nil
}

func reconcileMode(ctx context.Context, k *Kubernetes, name string, finalize modeFinalizer) (bool, error) {
	var r modeRequest
	if err := k.Get(ctx, modeRequests(k)+"/"+name, &r); err != nil {
		return false, err
	}
	m := r.Metadata
	if r.APIVersion != modeVersion || r.Kind != "RhizaModeTransition" || m.Name != name || m.Namespace != k.Namespace || m.UID == "" || m.ResourceVersion == "" || m.Generation <= 0 || m.DeletionTimestamp != nil {
		return false, errors.New("invalid mode request identity")
	}
	switch r.Status.Phase {
	case "Succeeded":
		return true, nil
	case "Failed":
		return false, errors.New("transition failed; manual inspection required")
	}
	next, err := r.advance(ctx, k, finalize)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		r.Status.Reason = "BlockedDuring" + r.Status.Phase
		if r.Status.Phase == "" {
			r.Status.Reason = "PreflightFailed"
		}
		return false, errors.Join(err, r.persist(ctx, k, "Failed"))
	}
	if next == "" {
		return false, nil
	}
	return next == "Succeeded", r.persist(ctx, k, next)
}

func (s modeSpec) valid() bool {
	if s.SourceLocal == nil || !validNamespace(s.Operation) || !validNamespace(s.Deployment) || !validNamespace(s.StatefulSet) || strings.TrimSpace(s.ClusterID) == "" || s.HAReplicas < 3 || s.HAReplicas > 128 {
		return false
	}
	expected := s.HAReplicas
	if *s.SourceLocal {
		expected = 1
	}
	if len(s.SourceNodeIDs) != expected {
		return false
	}
	for i, id := range s.SourceNodeIDs {
		if strings.TrimSpace(id) == "" || slices.Contains(s.SourceNodeIDs[:i], id) {
			return false
		}
	}
	return true
}

// advance performs at most one external action per pass. An empty phase means
// explicit pending evidence, not permission to ignore a verification error.
func (r *modeRequest) advance(ctx context.Context, k *Kubernetes, finalize modeFinalizer) (string, error) {
	s, st := r.Spec, &r.Status
	if !s.valid() || s.Operation != r.Metadata.Name {
		return "", errors.New("invalid mode request spec")
	}
	source, err := readModeWorkload(ctx, k, "Deployment", s.Deployment, s.Operation)
	if err != nil {
		return "", err
	}
	target, err := readModeWorkload(ctx, k, "StatefulSet", s.StatefulSet, s.Operation)
	if err != nil {
		return "", err
	}
	n := s.HAReplicas
	if !*s.SourceLocal {
		source, target = target, source
		n = 1
	}
	sm, tm := source.Metadata, target.Metadata
	if sm.UID == tm.UID {
		return "", errors.New("overlapping workload identities")
	}
	if st.Phase == "" {
		if !source.settled(len(s.SourceNodeIDs)) || !target.settled(0) {
			return "", errors.New("source not ready or target not idle")
		}
		w := WorkloadTransition{Operation: s.Operation, Kind: source.Kind, Name: sm.Name, UID: sm.UID, NodeIDs: s.SourceNodeIDs}
		captured, err := CaptureWorkloadTransition(ctx, k, w)
		if err != nil {
			return "", err
		}
		if captured.Generation != sm.Generation {
			return "", errors.New("source changed during capture")
		}
		st.Source, st.TargetUID, st.TargetGeneration = captured, tm.UID, tm.Generation
		return "Captured", nil
	}
	w := st.Source
	if st.ObservedGeneration != r.Metadata.Generation || w.Operation != s.Operation || w.Kind != source.Kind || w.Name != sm.Name || w.UID != sm.UID ||
		!slices.Equal(w.NodeIDs, s.SourceNodeIDs) || len(w.Pods) != len(w.NodeIDs) || st.TargetUID != tm.UID || st.TargetGeneration <= 0 || w.Generation <= 0 {
		return "", errors.New("transition identity drift")
	}
	if st.Phase != "Starting" && (st.TargetGeneration != tm.Generation || !target.settled(0)) {
		return "", errors.New("transition target changed or started early")
	}
	if st.Phase == "Captured" && sm.Generation == w.Generation && source.settled(len(w.NodeIDs)) {
		// Hold only identities read back from the persisted capture. A restart
		// during a partial hold must never select a replacement Pod.
		if err := HoldWorkloadTransition(ctx, k, w); err != nil {
			return "", err
		}
		current, err := CaptureWorkloadTransition(ctx, k, w)
		if err != nil {
			return "", err
		}
		if current.Generation != w.Generation || !maps.Equal(w.ReplicaSets, current.ReplicaSets) || !slices.Equal(w.Pods, current.Pods) {
			return "", errors.New("source changed before stop")
		}
		return "Stopping", source.scale(ctx, k, 0)
	}
	if *source.Spec.Replicas != 0 || sm.Generation != w.Generation+1 {
		return "", errors.New("source scale or generation drift")
	}
	switch st.Phase {
	case "Stopping":
		if err := VerifyWorkloadTransition(ctx, k, w); err != nil {
			if errors.Is(err, ErrWorkloadTransitionPending) {
				return "", nil
			}
			return "", err
		}
		// Reserve approval with a status CAS before the non-repeatable ready write.
		if err := r.persist(ctx, k, "Signing"); err != nil {
			return "", err
		}
		if err := finalize(ctx, s.ClusterID, w); err != nil {
			return "", fmt.Errorf("finalize mode transition: %w", err)
		}
		return "Approved", nil
	case "Signing":
		return "", errors.New("interrupted approval; verify retained evidence manually")
	case "Approved":
		if err := ReleaseWorkloadTransition(ctx, k, w); err != nil {
			return "", err
		}
		// Held terminating Pods can still count towards StatefulSet replicas.
		// Observe the workload after releasing them, before touching the target.
		offline, err := readModeWorkload(ctx, k, w.Kind, w.Name, w.Operation)
		if err != nil {
			return "", err
		}
		if offline.Metadata.UID != w.UID || offline.Metadata.Generation != w.Generation+1 || *offline.Spec.Replicas != 0 {
			return "", errors.New("source changed after release")
		}
		if !offline.settled(0) {
			return "", nil
		}
		// Persist Starting only after our RV-guarded scale was acknowledged.
		// An already started target is never adopted, even after a crash.
		return "Starting", target.scale(ctx, k, n)
	case "Starting":
		if tm.Generation != st.TargetGeneration+1 || *target.Spec.Replicas != n {
			return "", errors.New("target scale or generation drift")
		}
		if !source.settled(0) || !target.settled(n) {
			return "", nil
		}
		return "Succeeded", nil
	default:
		return "", errors.New("invalid transition phase")
	}
}
