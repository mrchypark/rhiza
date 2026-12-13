package operator

import (
	"context"
	"errors"
	"fmt"
)

const modeOptIn = "rhiza.io/mode-transition"

type modeMetadata struct {
	Name              string            `json:"name"`
	Namespace         string            `json:"namespace"`
	UID               string            `json:"uid"`
	ResourceVersion   string            `json:"resourceVersion"`
	Generation        int64             `json:"generation"`
	DeletionTimestamp *string           `json:"deletionTimestamp,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
}

type modeWorkload struct {
	Kind     string
	Metadata modeMetadata
	Spec     struct {
		Replicas                             *int
		Paused                               bool
		PodManagementPolicy                  string
		Ordinals                             struct{ Start int }
		PersistentVolumeClaimRetentionPolicy struct{ WhenScaled string }
	}
	Status struct {
		ObservedGeneration                                                               int64
		Replicas, ReadyReplicas, UpdatedReplicas, AvailableReplicas, TerminatingReplicas int
	}
}

func modePath(ns, kind, name string) string {
	resource := "deployments"
	if kind == "StatefulSet" {
		resource = "statefulsets"
	}
	return "/apis/apps/v1/namespaces/" + ns + "/" + resource + "/" + name
}

func readModeWorkload(ctx context.Context, k *Kubernetes, kind, name, op string) (modeWorkload, error) {
	var w modeWorkload
	if err := k.Get(ctx, modePath(k.Namespace, kind, name), &w); err != nil {
		return w, err
	}
	m, s := w.Metadata, w.Spec
	if w.Kind != kind || m.Name != name || m.Namespace != k.Namespace || m.UID == "" || m.Generation <= 0 || m.ResourceVersion == "" || m.DeletionTimestamp != nil || m.Labels[modeOptIn] != op || s.Replicas == nil || s.Paused {
		return w, fmt.Errorf("%s not eligible for transition", kind)
	}
	if kind == "StatefulSet" && (s.PodManagementPolicy != "Parallel" || s.Ordinals.Start != 0 || s.PersistentVolumeClaimRetentionPolicy.WhenScaled == "Delete") {
		return w, errors.New("transition requires parallel zero-based StatefulSet with retained PVCs")
	}
	return w, nil
}

func (w modeWorkload) settled(n int) bool {
	s := w.Status
	return *w.Spec.Replicas == n && s.ObservedGeneration == w.Metadata.Generation && s.Replicas == n &&
		s.UpdatedReplicas == n && s.ReadyReplicas == n && s.AvailableReplicas == n && s.TerminatingReplicas == 0
}

// The scale subresource shares the parent's resourceVersion. Never issue a
// blind update, including on retries after a lost response.
func (w modeWorkload) scale(ctx context.Context, k *Kubernetes, n int) error {
	m := w.Metadata
	body := map[string]any{"apiVersion": "autoscaling/v1", "kind": "Scale",
		"metadata": map[string]string{"namespace": m.Namespace, "name": m.Name, "uid": m.UID, "resourceVersion": m.ResourceVersion},
		"spec":     map[string]int{"replicas": n}}
	var out struct {
		Metadata modeMetadata
		Spec     struct{ Replicas *int }
	}
	if err := k.Put(ctx, modePath(k.Namespace, w.Kind, m.Name)+"/scale", body, &out); err != nil {
		return err
	}
	if out.Metadata.UID != m.UID || out.Metadata.Name != m.Name || out.Metadata.Namespace != m.Namespace || out.Spec.Replicas != nil && *out.Spec.Replicas != n {
		return errors.New("unconfirmed transition scale")
	}
	// ScaleSpec may omit zero. Confirm the write against the actual parent,
	// never by interpreting missing replica evidence as zero.
	after, err := readModeWorkload(ctx, k, w.Kind, m.Name, m.Labels[modeOptIn])
	if err != nil {
		return err
	}
	if after.Metadata.UID != m.UID || after.Metadata.Generation != m.Generation+1 || *after.Spec.Replicas != n {
		return errors.New("transition scale parent mismatch")
	}
	return nil
}
