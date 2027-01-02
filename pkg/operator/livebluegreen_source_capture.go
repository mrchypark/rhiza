package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"time"
)

// LiveBlueGreenSourceMaxAge limits evidence age; it does not lock state or
// guarantee that the source remains stable for even one instant.
const LiveBlueGreenSourceMaxAge = 2 * time.Minute

// LiveBlueGreenSourceSnapshot is private point-in-time source evidence. It is
// not an approval, target verification, seal, or activation proof. Its caller
// must trust the Kubernetes API and protect the process holding this value.
type LiveBlueGreenSourceSnapshot struct {
	private *liveBlueGreenSourceSnapshotData
}
type liveBlueGreenSourceSnapshotData struct {
	kube                                       *Kubernetes
	baseURL, tokenFile, namespace              string
	client                                     *http.Client
	startedAt, completedAt                     time.Time
	status                                     V1Alpha2StatusSnapshot
	spec                                       V1Alpha2ClusterSpec
	profile                                    V1Alpha2RuntimeProfile
	serviceUID, serviceRV, secretUID, secretRV string
}

func (s LiveBlueGreenSourceSnapshot) String() string { return "LiveBlueGreenSourceSnapshot{redacted}" }
func (s LiveBlueGreenSourceSnapshot) GoString() string {
	return "LiveBlueGreenSourceSnapshot{redacted}"
}
func (s LiveBlueGreenSourceSnapshot) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "LiveBlueGreenSourceSnapshot{redacted}")
}
func (s LiveBlueGreenSourceSnapshot) MarshalJSON() ([]byte, error) { return []byte(`"redacted"`), nil }

// CaptureV1Alpha2LiveBlueGreenSource reads only a first, generation-one CR
// before its spec is changed. It uses the operator-owned nonce/HMAC voter
// probe, never a caller-provided probe. The returned sample is not a durable
// or atomic multi-object snapshot and cannot authorize any operation.
func CaptureV1Alpha2LiveBlueGreenSource(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef) (LiveBlueGreenSourceSnapshot, error) {
	return captureV1Alpha2LiveBlueGreenSource(ctx, k, ref, nil)
}

// A probe override is package-private and exists solely for isolated tests.
func captureV1Alpha2LiveBlueGreenSource(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, testProbe V1Alpha2ProbeFunc) (LiveBlueGreenSourceSnapshot, error) {
	var zero LiveBlueGreenSourceSnapshot
	startedAt := time.Now()
	if k == nil || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	store := &V1Alpha2StatusStore{Kube: k}
	s, err := store.Load(ctx, ref)
	if err != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	var meta struct {
		Generation int64 `json:"generation"`
	}
	var spec V1Alpha2ClusterSpec
	if json.Unmarshal(s.object["metadata"], &meta) != nil || meta.Generation != 1 || json.Unmarshal(s.object["spec"], &spec) != nil || spec.RuntimeProfileRef == nil || spec.GenesisIntent == nil || *spec.GenesisIntent != "Create" || spec.SeedSource != nil || strings.HasPrefix(ref.Name, guardTargetPrefix) {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	history, err := guardHistory(s)
	if err != nil || len(history) != 0 {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	rollout, err := readGuardRollout(s)
	if err != nil || rollout.committed != "" || rollout.pending != "" {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	strategy, err := guardDeploymentStrategy(s)
	if err != nil || strategy != guardLiveBlueGreen {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	profile, err := loadClusterProfile(ctx, k, ref)
	if err != nil || profile.CommittedPodTemplate != nil || !profile.HasGuardProfile() {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	secretPath := "/api/v1/namespaces/" + ref.Namespace + "/secrets/" + profile.ProfileSecretName
	servicePath := "/api/v1/namespaces/" + ref.Namespace + "/services/" + profile.Service
	readSecret := func() (string, string, error) {
		var secret struct {
			APIVersion, Kind string
			Immutable        bool
			Metadata         v1alpha2BootstrapMetadata
			Data             map[string][]byte
		}
		if k.Get(ctx, secretPath, &secret) != nil || secret.APIVersion != "v1" || secret.Kind != "Secret" || !secret.Immutable || secret.Metadata.Name != profile.ProfileSecretName || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.ResourceVersion == "" || secret.Metadata.DeletionTimestamp != nil {
			return "", "", fmt.Errorf("source unavailable")
		}
		p, e := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[runtimeProfileKey(spec.RuntimeProfileRef)]))
		if e != nil || !reflect.DeepEqual(p, profile) {
			return "", "", fmt.Errorf("source unavailable")
		}
		return secret.Metadata.UID, secret.Metadata.ResourceVersion, nil
	}
	secretUID, secretRV, err := readSecret()
	if err != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	svc, err := guardedService(ctx, k, servicePath)
	if err != nil || !guardSelector(svc, ref.UID) || len(spec.Workload.PodTemplate.Spec.Containers) == 0 || validateGuardService(svc, profile.Service, spec.Workload.PodTemplate.Spec.Containers[0], profile.PeerPort) != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	serviceUID, serviceRV := str(nested(svc, "metadata", "uid")), str(nested(svc, "metadata", "resourceVersion"))
	stage, err := guardSourceStage(s, spec, profile)
	if err != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	w := &guardWriters{kube: k, profile: profile, source: stage}
	if testProbe == nil {
		err = verifyLiveBlueGreenSourceMembership(ctx, w, s)
	} else {
		err = verifyLiveBlueGreenSourceMembershipWithProbe(ctx, w, s, testProbe)
	}
	if err != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	u, r, err := readSecret()
	if err != nil || u != secretUID || r != secretRV {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	live, err := guardedService(ctx, k, servicePath)
	if err != nil || str(nested(live, "metadata", "uid")) != serviceUID || str(nested(live, "metadata", "resourceVersion")) != serviceRV || !guardSelector(live, ref.UID) {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	final, err := store.Load(ctx, ref)
	if err != nil || final.ResourceVersion() != s.ResourceVersion() || final.Authority() != s.Authority() || !sameJSON(final.object["spec"], s.object["spec"]) || !sameJSON(final.object["status"], s.object["status"]) {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	completedAt := time.Now()
	if !liveBlueGreenCaptureFresh(startedAt, completedAt, completedAt) || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green source unavailable")
	}
	return LiveBlueGreenSourceSnapshot{private: &liveBlueGreenSourceSnapshotData{kube: k, baseURL: k.BaseURL, tokenFile: k.TokenFile, namespace: k.Namespace, client: k.Client, startedAt: startedAt, completedAt: completedAt, status: s, spec: spec, profile: profile, serviceUID: serviceUID, serviceRV: serviceRV, secretUID: secretUID, secretRV: secretRV}}, nil
}

func liveBlueGreenCaptureFresh(started, completed, now time.Time) bool {
	return !started.IsZero() && !completed.IsZero() && !completed.Before(started) && !now.Before(completed) && now.Sub(started) <= LiveBlueGreenSourceMaxAge
}
