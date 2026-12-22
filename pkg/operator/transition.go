package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// VerifyTransitionPod checks a retained, standalone source Pod. Its absence,
// deletion, or replacement is not evidence that the original process stopped.
// The caller must independently establish the complete roster and storage cut.
func VerifyTransitionPod(ctx context.Context, kube *Kubernetes, name, uid string) error {
	if kube == nil || !validNamespace(kube.Namespace) || len(name) > 253 || uid == "" {
		return fmt.Errorf("invalid transition Pod identity")
	}
	for _, part := range strings.Split(name, ".") {
		if !validNamespace(part) {
			return fmt.Errorf("invalid transition Pod name")
		}
	}
	var pod transitionPod
	if err := kube.Get(ctx, "/api/v1/namespaces/"+kube.Namespace+"/pods/"+name, &pod); err != nil {
		return fmt.Errorf("get retained transition Pod: %w", err)
	}
	meta, spec, status := pod.Metadata, pod.Spec, pod.Status
	if meta.Namespace != kube.Namespace || meta.Name != name || meta.UID != uid || meta.DeletionTimestamp != nil || len(meta.OwnerReferences) != 0 {
		return fmt.Errorf("transition Pod identity, deletion or ownership mismatch")
	}
	if spec.RestartPolicy != "Never" || len(spec.Containers) == 0 || len(spec.InitContainers) != 0 || len(spec.EphemeralContainers) != 0 ||
		status.Phase != "Succeeded" || len(status.ContainerStatuses) != len(spec.Containers) || len(status.InitContainerStatuses) != 0 || len(status.EphemeralContainerStatuses) != 0 {
		return fmt.Errorf("transition requires a succeeded Pod with restartPolicy Never and matching container statuses")
	}
	return verifyCleanTransitionExit(pod)
}

func verifyCleanTransitionExit(pod transitionPod) error {
	statuses := make(map[string]int, len(pod.Status.ContainerStatuses))
	for i, s := range pod.Status.ContainerStatuses {
		if s.Name == "" {
			return fmt.Errorf("transition Pod has ambiguous container or restart evidence")
		}
		if _, dup := statuses[s.Name]; dup {
			return fmt.Errorf("transition Pod has duplicate container status")
		}
		statuses[s.Name] = i
	}
	seenSpec := make(map[string]bool, len(pod.Spec.Containers))
	for _, container := range pod.Spec.Containers {
		if container.Name == "" || seenSpec[container.Name] {
			return fmt.Errorf("transition Pod has ambiguous container or restart evidence")
		}
		seenSpec[container.Name] = true
		idx, ok := statuses[container.Name]
		if !ok || container.RestartPolicy != nil || len(container.RestartPolicyRules) > 0 {
			return fmt.Errorf("transition Pod has ambiguous container or restart evidence")
		}
		observed := pod.Status.ContainerStatuses[idx]
		if observed.RestartCount == nil || *observed.RestartCount != 0 || len(observed.LastState) > 0 || observed.State.Waiting != nil || observed.State.Running != nil {
			return fmt.Errorf("transition Pod has ambiguous container or restart evidence")
		}
		end := observed.State.Terminated
		if end == nil || end.ExitCode == nil || *end.ExitCode != 0 || end.Reason != "Completed" || end.Signal != 0 {
			return fmt.Errorf("transition container did not complete cleanly")
		}
	}
	return nil
}

// Pointers distinguish explicit zero exit/restart counts from missing evidence.
type transitionPod struct {
	Metadata struct {
		Namespace, Name, UID string
		DeletionTimestamp    *string
		OwnerReferences      []json.RawMessage
		Labels               map[string]string
		Finalizers           []string
		ResourceVersion      string
	}
	Spec struct {
		RestartPolicy string
		Containers    []struct {
			Name               string
			RestartPolicy      *string
			RestartPolicyRules []json.RawMessage
		}
		InitContainers, EphemeralContainers []json.RawMessage
	}
	Status struct {
		Phase                                             string
		InitContainerStatuses, EphemeralContainerStatuses []json.RawMessage
		ContainerStatuses                                 []struct {
			Name         string
			ContainerID  string
			Ready        bool
			RestartCount *int
			LastState    map[string]json.RawMessage
			State        struct {
				Running, Waiting *json.RawMessage
				Terminated       *struct {
					ExitCode    *int
					Reason      string
					Signal      int
					ContainerID string
				}
			}
		}
	}
}
