package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// guardHandoff retains only the public digest inputs needed after the
// predecessor vanishes. No Pod template, application evidence or Secret data.
type guardHandoff struct {
	Authority  V1Alpha2AuthorityView
	Transition json.RawMessage
	Profile    string
	History    guardLineage
}

func guardHandoffName(target V1Alpha2ClusterRef) string {
	return "rhiza-handoff-" + hashJSON(target)[:40]
}

func readGuardHandoff(ctx context.Context, k *Kubernetes, target V1Alpha2ClusterRef) (string, error) {
	name := guardHandoffName(target)
	var cm object
	if err := k.Get(ctx, "/api/v1/namespaces/"+target.Namespace+"/configmaps/"+name, &cm); err != nil {
		return "", err
	}
	if cm["immutable"] != true || nested(cm, "metadata", "name") != name ||
		nested(cm, "metadata", "namespace") != target.Namespace || !guardOwner(cm, "RhizaCluster", target.UID) {
		return "", fmt.Errorf("invalid immutable guard handoff")
	}
	owner := asObject(list(nested(cm, "metadata", "ownerReferences"))[0])
	if owner["name"] != target.Name || owner["apiVersion"] != V1Alpha2APIVersion {
		return "", fmt.Errorf("guard handoff belongs to another successor")
	}
	return str(nested(cm, "data", "handoff")), nil
}

// Persist and read back the verified predecessor before switching the Service.
// Retry after a lost create response may reuse only the same immutable data.
func stageGuardHandoff(ctx context.Context, k *Kubernetes, source V1Alpha2AdmissionSnapshot, target V1Alpha2ClusterRef, history guardLineage) error {
	var spec V1Alpha2ClusterSpec
	if err := json.Unmarshal(source.status.object["spec"], &spec); err != nil {
		return err
	}
	h := guardHandoff{Authority: source.Authority(), Transition: source.Transition(), History: history}
	saved, err := guardHistory(source.status)
	if err != nil || !sameJSON(mustMarshal(saved), mustMarshal(history)) || !hasV1Alpha2Transition(h.Transition) {
		return fmt.Errorf("invalid guard handoff history or reservation")
	}
	if spec.RuntimeProfileRef != nil {
		h.Profile = spec.RuntimeProfileRef.Name
	}
	raw := mustMarshal(h)
	owner := object{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": target.Name, "uid": target.UID, "controller": true}
	cm := object{
		"apiVersion": "v1", "kind": "ConfigMap", "immutable": true,
		"metadata": object{"name": guardHandoffName(target), "namespace": target.Namespace, "ownerReferences": []object{owner}},
		"data":     object{"handoff": string(raw)},
	}
	if err := k.Post(ctx, "/api/v1/namespaces/"+target.Namespace+"/configmaps", cm, nil); err != nil && !isAPIConflict(err) {
		return fmt.Errorf("stage guard handoff: %w", err)
	}
	stored, err := readGuardHandoff(ctx, k, target)
	if err != nil {
		return err
	}
	if !json.Valid([]byte(stored)) || !sameJSON(raw, []byte(stored)) {
		return fmt.Errorf("guard handoff differs from verified predecessor")
	}
	return nil
}

var errGuardHandoffMissingCutover = errors.New("guard handoff missing Service cutover annotation")

// loadGuardHandoff is only for a parent GET returning 404. A staged handoff
// alone never authorizes activation: recordGuardCutover must still match the
// existing Service digest and verify the original request and reservation.
func loadGuardHandoff(ctx context.Context, k *Kubernetes, svc object, parent, target V1Alpha2ClusterRef) (V1Alpha2AdmissionSnapshot, error) {
	var zero V1Alpha2AdmissionSnapshot
	raw, err := readGuardHandoff(ctx, k, target)
	if err != nil {
		return zero, err
	}
	var h guardHandoff
	if decodeV1Alpha2([]byte(raw), &h) != nil || h.Authority.Owner.Namespace != parent.Namespace ||
		h.Authority.Owner.UID != parent.UID || h.Authority.Owner.Name != parent.Name ||
		!guardSelector(svc, target.UID) {
		return zero, fmt.Errorf("guard handoff missing matching cutover or parent binding")
	}
	if !validInitDigest(str(nested(svc, "metadata", "annotations", guardCutover))) {
		return zero, errGuardHandoffMissingCutover
	}
	status := object{}
	if h.History != nil {
		status["recoveryHistory"] = h.History
	}
	var spec V1Alpha2ClusterSpec
	if h.Profile != "" {
		spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: h.Profile}
	}
	// Read-only projection: no store or resourceVersion for a status CAS.
	return V1Alpha2AdmissionSnapshot{
		status: V1Alpha2StatusSnapshot{ref: parent, authority: h.Authority, object: map[string]json.RawMessage{
			"spec": mustMarshal(spec), "status": mustMarshal(status),
		}},
		transition: h.Transition,
	}, nil
}
