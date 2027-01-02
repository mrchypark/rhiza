package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// V1Alpha2RuntimeProfile is the installed SQL reference-host contract. Storage
// may contain credentials: keep its JSON in a private file/Secret, never status
// or logs. Only the reference main image must contain /usr/local/bin/rhiza-ha-init.
type V1Alpha2RuntimeProfile struct {
	ApplicationProtocol  string `json:",omitempty"`
	InitImage            string
	WriterImage          string     `json:",omitempty"`
	Service              string     `json:",omitempty"`
	Policy               AutoPolicy `json:",omitempty"`
	PeerPort             int
	EvidenceFormat       string
	Storage              opcontract.ExecutionConfig
	ProfileSecretName    string
	TmpSizeLimitMiB      int                  `json:",omitempty"`
	CommittedPodTemplate *V1Alpha2PodTemplate `json:",omitempty"`
}

// V1Alpha2ManagedSQLEvidenceFormat is the sole supported reference-host format.
// The CLI parity test binds it to managedsql without creating an import cycle.
const V1Alpha2ManagedSQLEvidenceFormat = "rhiza-managed-sql/v1"

const V1Alpha2ManagedSQLKVEvidenceFormat = "rhiza-managed-sql-kv/v1"

// ValidateV1Alpha2ApplicationProfile checks installed capability, not authority.
func ValidateV1Alpha2ApplicationProfile(protocol, evidenceFormat string) error {
	if _, _, err := opcontract.ManagedApplicationPolicy(protocol); err != nil {
		return err
	}
	if evidenceFormat != protocol {
		return fmt.Errorf("managed application evidence profile mismatch")
	}
	return nil
}

func validV1Alpha2ProfileSecretName(name string) bool {
	if len(name) == 0 || len(name) > 253 {
		return false
	}
	for _, part := range strings.Split(name, ".") {
		if len(part) == 0 || len(part) > 63 || !v1alpha2Name.MatchString(part) {
			return false
		}
	}
	return true
}

// DecodeV1Alpha2RuntimeProfile reads bounded typed Secret JSON without echoing
// potentially secret input in errors. Both operator and reference host use it.
func DecodeV1Alpha2RuntimeProfile(r io.Reader) (V1Alpha2RuntimeProfile, error) {
	var profile V1Alpha2RuntimeProfile
	b, err := io.ReadAll(io.LimitReader(r, 65537))
	if err != nil || len(b) > 65536 || !bytes.HasPrefix(bytes.TrimSpace(b), []byte("{")) {
		return profile, fmt.Errorf("invalid managed runtime profile JSON")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if !uniqueManagedProfileJSON(json.NewDecoder(bytes.NewReader(b))) || d.Decode(&profile) != nil || d.Decode(new(any)) != io.EOF {
		return V1Alpha2RuntimeProfile{}, fmt.Errorf("invalid managed runtime profile JSON")
	}
	if _, _, err := BuildV1Alpha2RuntimePlan(V1Alpha2ClusterRef{UID: "profile-validation"}, "profile-validation", "profile-validation", profile, nil); err != nil {
		return V1Alpha2RuntimeProfile{}, fmt.Errorf("invalid managed runtime profile")
	}
	return profile, nil
}

func uniqueManagedProfileJSON(d *json.Decoder) bool {
	t, err := d.Token()
	if err != nil {
		return false
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return true
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			key, err := d.Token()
			if err != nil {
				return false
			}
			s, ok := key.(string)
			if !ok {
				return false
			}
			s = strings.ToLower(s)
			if seen[s] {
				return false
			}
			seen[s] = true
		}
		if !uniqueManagedProfileJSON(d) {
			return false
		}
	}
	end, err := d.Token()
	return err == nil && (delim == '{' && end == json.Delim('}') || delim == '[' && end == json.Delim(']'))
}

// ErrV1Alpha2BootstrapPending leaves the candidate and its identity gates intact.
var ErrV1Alpha2BootstrapPending = errors.New("v1alpha2 bootstrap identities pending")

// ErrV1Alpha2ApplicationInitPending indicates genesis is committed and the
// cluster is awaiting initial application evidence (applicationInit.state=Unused).
var ErrV1Alpha2ApplicationInitPending = errors.New("v1alpha2 application initialization pending")

// ReconcileV1Alpha2ManagedInitialization freezes actual gated Pod identities in
// genesis. A successful return describes the committed plan, never our draft.
func ReconcileV1Alpha2ManagedInitialization(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile) (V1Alpha2StatusSnapshot, error) {
	return initializeManagedCandidate(ctx, kube, ref, profile, nil)
}

func initializeManagedCandidate(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile, stage *guardStage) (V1Alpha2StatusSnapshot, error) {
	if profile.HasGuardProfile() && strings.HasPrefix(ref.Name, guardTargetPrefix) && stage == nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("guarded replacement requires a verified recovery cut")
	}
	if err := ValidateV1Alpha2ApplicationProfile(profile.ApplicationProtocol, profile.EvidenceFormat); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	store := &V1Alpha2StatusStore{Kube: kube}
	path, err := store.path(ref)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var obj map[string]json.RawMessage
	if err = kube.Get(ctx, path, &obj); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	raw, _ := json.Marshal(obj)
	c, err := DecodeV1Alpha2Cluster(raw)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if !c.Spec.ManagedPVC() {
		if !profile.HasGuardProfile() {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("NoPVC managed clusters require pinned writer, service, and policy in runtime profile")
		}
	}
	if c.Spec.ApplicationProtocol != profile.ApplicationProtocol {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("installed application protocol differs from cluster")
	}
	if c.Spec.RuntimeProfileRef != nil && c.Spec.RuntimeProfileRef.Name != profile.ProfileSecretName {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("runtime profile Secret reference differs from selected profile")
	}
	var meta v1alpha2BootstrapMetadata
	b, _ := json.Marshal(c.Metadata)
	if json.Unmarshal(b, &meta) != nil || meta.Name != ref.Name || meta.Namespace != ref.Namespace || meta.UID != ref.UID || meta.ResourceVersion == "" || meta.DeletionTimestamp != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid cluster identity")
	}
	status := map[string]json.RawMessage{}
	if len(c.Status) > 0 && string(c.Status) != "null" {
		status, err = jsonObject(c.Status)
		if err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	if !c.Spec.ManagedPVC() {
		_, hasGenesis := status["genesis"]
		if !hasGenesis || !isNoPVCImageUpgrade(c.Spec, profile) {
			if err := validateGuardWorkload(c.Spec, profile); err != nil {
				return V1Alpha2StatusSnapshot{}, err
			}
		}
	}
	committed := func() (V1Alpha2StatusSnapshot, error) {
		s, e := store.Load(ctx, ref)
		if e != nil {
			return s, e
		}
		bootstrap, e := s.BootstrapPlan()
		if e != nil {
			return s, e
		}
		for _, member := range bootstrap.Members {
			endpoint, err := url.Parse(member.Member.PeerURL)
			if err != nil || endpoint.Port() != strconv.Itoa(profile.PeerPort) {
				return s, fmt.Errorf("runtime peer port differs from committed bootstrap plan")
			}
		}
		var installed V1Alpha2ApplicationInitAssignment
		committedStatus, e := jsonObject(s.object["status"])
		if e != nil || decodeV1Alpha2(committedStatus["applicationInit"], &installed) != nil {
			return s, fmt.Errorf("invalid committed application profile")
		}
		assignment, expected, e := buildV1Alpha2RuntimePlan(ref, c.Spec.LogicalID, installed.Plan.DeploymentUID, profile, bootstrap.Members, c.Spec.SeedSource != nil)
		if e != nil || assignment != installed.Plan || !reflect.DeepEqual(expected, bootstrap) {
			return s, fmt.Errorf("runtime profile differs from committed storage or application policy")
		}
		return s, nil
	}
	if _, ok := status["genesis"]; ok {
		return committed()
	}
	if err := validateV1Alpha2ReplicaGenesis(c); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if c.Spec.GenesisIntent == nil || !validV1Alpha2GenesisIntent(*c.Spec.GenesisIntent) {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("cluster lacks creation intent")
	}
	for _, key := range []string{"authority", "applicationInit", "bootstrapPlan", "recoveryQueue", "pendingWrite", "transition", "receipt", "decision"} {
		if _, ok := status[key]; ok {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("existing %s prevents genesis", key)
		}
	}
	// Validate installed storage inputs before creating any Kubernetes resource.
	if _, _, err = buildV1Alpha2RuntimePlan(ref, c.Spec.LogicalID, "validation", profile, nil, c.Spec.SeedSource != nil); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	podSpec, err := V1Alpha2ManagedSQLPodSpec(ref, profile, c.Spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(c.Spec.RuntimeProfileRef))
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, c.Spec.Workload.PodTemplate); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var secret struct {
		Immutable bool
		Metadata  v1alpha2BootstrapMetadata
		Data      map[string][]byte
	}
	if err := kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/secrets/"+profile.ProfileSecretName, &secret); err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("managed profile Secret unavailable")
	}
	secretProfile, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[runtimeProfileKey(c.Spec.RuntimeProfileRef)]))
	if profile.HasGuardProfile() && !secret.Immutable {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("guard-only requires an immutable profile Secret")
	}
	if err != nil || secret.Metadata.Name != profile.ProfileSecretName || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(secretProfile, profile) {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("managed profile Secret differs from installed profile")
	}
	var account struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	if err := kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/serviceaccounts/"+V1Alpha2ManagedHostServiceAccount, &account); err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("managed host ServiceAccount unavailable")
	}
	if account.APIVersion != "v1" || account.Kind != "ServiceAccount" || account.Metadata.Name != V1Alpha2ManagedHostServiceAccount || account.Metadata.Namespace != ref.Namespace || account.Metadata.UID == "" || account.Metadata.DeletionTimestamp != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid managed host ServiceAccount")
	}
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	labels := map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"}
	templateMeta := map[string]any{"labels": labels}
	if err := ApplyV1Alpha2PodTemplateMetadata(templateMeta, c.Spec.Workload.PodTemplate); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	desired := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": name, "namespace": ref.Namespace, "labels": labels, "ownerReferences": []any{map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}}}, "spec": map[string]any{"replicas": *c.Spec.Replicas, "strategy": managedRolloutStrategy(), "selector": map[string]any{"matchLabels": labels}, "template": map[string]any{"metadata": templateMeta, "spec": podSpec}}}
	kind, resource := c.Spec.managedWorkload()
	if c.Spec.ManagedPVC() {
		desired["kind"] = kind
		podSpec["securityContext"] = managedStatefulPodSecurity()
		podSpec["volumes"] = podSpec["volumes"].([]any)[1:] // rhiza-data comes from volumeClaimTemplates
		configureStatefulIdentity(podSpec["initContainers"].([]map[string]any))
		if err = prepareManagedStateful(ctx, kube, ref, c.Spec, name, labels, desired, profile.PeerPort); err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	base := "/apis/apps/v1/namespaces/" + ref.Namespace + "/" + resource
	var created map[string]json.RawMessage
	postErr := kube.Post(ctx, base, desired, &created)
	var apiErr *APIError
	if postErr != nil && (!errors.As(postErr, &apiErr) || apiErr.StatusCode != http.StatusConflict) {
		return V1Alpha2StatusSnapshot{}, postErr
	}
	readCandidate := func() (v1alpha2BootstrapMetadata, error) {
		var live struct {
			APIVersion, Kind string
			Metadata         v1alpha2BootstrapMetadata
			Spec             json.RawMessage
		}
		if e := kube.Get(ctx, base+"/"+name, &live); e != nil {
			return live.Metadata, e
		}
		want, _ := json.Marshal(desired["spec"])
		if live.APIVersion != "apps/v1" || live.Kind != kind || live.Metadata.Name != name || live.Metadata.Namespace != ref.Namespace || live.Metadata.UID == "" || live.Metadata.ResourceVersion == "" || live.Metadata.DeletionTimestamp != nil || !bootstrapOwner(live.Metadata, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) || !managedCandidateSpecMatches(live.Spec, want) {
			return live.Metadata, fmt.Errorf("managed candidate template or identity mismatch")
		}
		return live.Metadata, nil
	}
	d, err := readCandidate()
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if postErr == nil {
		var cm v1alpha2BootstrapMetadata
		if json.Unmarshal(created["metadata"], &cm) != nil || cm.UID != d.UID {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("candidate creation UID mismatch")
		}
	}
	collect := func() ([]V1Alpha2BootstrapMember, error) {
		return CollectV1Alpha2BootstrapMembers(ctx, kube, ref, name, d.UID, profile.InitImage, int(*c.Spec.Replicas), profile.PeerPort, profile)
	}
	members, err := collect()
	if err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: %v", ErrV1Alpha2BootstrapPending, err)
	}
	assignment, bootstrap, err := buildV1Alpha2RuntimePlan(ref, c.Spec.LogicalID, d.UID, profile, members, c.Spec.SeedSource != nil)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	again, err := collect()
	if err != nil || !reflect.DeepEqual(members, again) {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: candidate members changed", ErrV1Alpha2BootstrapPending)
	}
	last, err := readCandidate()
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if last.UID != d.UID || last.ResourceVersion != d.ResourceVersion {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: deployment changed", ErrV1Alpha2BootstrapPending)
	}
	if stage != nil {
		*stage = guardStage{Target: V1Alpha2BeforeAckTarget{Ref: ref, Assignment: assignment, Bootstrap: bootstrap, StorageRoot: profile.Storage.ObjStorePrefix, VoterIDs: guardBootstrapVoterIDs(bootstrap)}, Deployment: name, DeploymentRV: d.ResourceVersion, DeploymentGen: d.Generation, Spec: c.Spec}
		return V1Alpha2StatusSnapshot{}, nil
	}
	deploymentRV := d.ResourceVersion
	if c.Spec.GenesisIntent != nil && *c.Spec.GenesisIntent == "Seed" {
		anchorHash, err := materializeV1Alpha2SeedArchive(ctx, kube, ref, c.Spec, profile, assignment, bootstrap)
		if err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
		// Re-verify bootstrap members and refresh Deployment RV after the slow
		// S3 fork so Pod churn retries cleanly with a fresh member-bound
		// targetPrefix before the immutable rhiza-anchor-* ConfigMap is created,
		// and status-only Deployment RV bumps do not fail genesis commit.
		postForkMembers, err := collect()
		if err != nil || !reflect.DeepEqual(members, postForkMembers) {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: candidate members changed during seed fork", ErrV1Alpha2BootstrapPending)
		}
		deploymentRV, err = refreshGuardCandidateRV(ctx, kube, ref, name, d.UID, d.Generation, d.ResourceVersion)
		if err != nil {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: %v", ErrV1Alpha2BootstrapPending, err)
		}
		target := V1Alpha2BeforeAckTarget{
			Ref:         ref,
			Assignment:  assignment,
			Bootstrap:   bootstrap,
			StorageRoot: profile.Storage.ObjStorePrefix,
		}
		if err := installSeedPin(ctx, kube, profile, target, anchorHash); err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
		// Refresh Deployment RV after installSeedPin so status-only RV bumps
		// during immutable rhiza-anchor-* ConfigMap creation do not abort
		// genesis commit and leave an orphaned seed pin.
		deploymentRV, err = refreshGuardCandidateRV(ctx, kube, ref, name, d.UID, d.Generation, deploymentRV)
		if err != nil {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: %v", ErrV1Alpha2BootstrapPending, err)
		}
	}
	_, err = InitializeV1Alpha2AuthorityWithExpectedBootstrap(ctx, store, ref, name, c.Spec, d.UID, deploymentRV, assignment, bootstrap)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	return committed()
}

// Admit only deterministic API defaults; unexpected injected fields fail closed.
func managedCandidateSpecMatches(raw, expected json.RawMessage) bool {
	var spec map[string]json.RawMessage
	if json.Unmarshal(raw, &spec) != nil {
		return false
	}
	strip := func(obj map[string]json.RawMessage, defaults map[string]string) {
		for k, v := range defaults {
			if sameJSON(obj[k], json.RawMessage(v)) {
				delete(obj, k)
			}
		}
	}
	strip(spec, map[string]string{"progressDeadlineSeconds": "600", "revisionHistoryLimit": "10"})
	var template map[string]json.RawMessage
	if json.Unmarshal(spec["template"], &template) != nil {
		return false
	}
	var meta map[string]json.RawMessage
	if json.Unmarshal(template["metadata"], &meta) != nil {
		return false
	}
	strip(meta, map[string]string{"creationTimestamp": "null"})
	template["metadata"], _ = json.Marshal(meta)
	var pod map[string]json.RawMessage
	if json.Unmarshal(template["spec"], &pod) != nil {
		return false
	}
	strip(pod, map[string]string{"restartPolicy": `"Always"`, "dnsPolicy": `"ClusterFirst"`, "schedulerName": `"default-scheduler"`, "terminationGracePeriodSeconds": "30"})
	strip(pod, map[string]string{"serviceAccount": `"rhiza-managed-host"`})
	var expectedSpec map[string]json.RawMessage
	if json.Unmarshal(expected, &expectedSpec) != nil {
		return false
	}
	if len(expectedSpec["volumeClaimTemplates"]) != 0 && !normalizeStatefulDefaults(spec, expectedSpec) {
		return false
	}
	var expectedTemplate map[string]json.RawMessage
	if json.Unmarshal(expectedSpec["template"], &expectedTemplate) != nil {
		return false
	}
	var expectedPod map[string]json.RawMessage
	if json.Unmarshal(expectedTemplate["spec"], &expectedPod) != nil {
		return false
	}
	strip(expectedPod, map[string]string{"terminationGracePeriodSeconds": "30"})
	normalizeVolumeDefaults := func(p map[string]json.RawMessage) {
		var vols []map[string]json.RawMessage
		if json.Unmarshal(p["volumes"], &vols) != nil {
			return
		}
		for _, v := range vols {
			for _, srcKey := range []string{"configMap", "secret", "projected", "downwardAPI"} {
				var src map[string]json.RawMessage
				if len(v[srcKey]) > 0 && json.Unmarshal(v[srcKey], &src) == nil {
					if sameJSON(src["defaultMode"], json.RawMessage("420")) {
						delete(src, "defaultMode")
						v[srcKey], _ = json.Marshal(src)
					}
				}
			}
		}
		p["volumes"], _ = json.Marshal(vols)
	}
	normalizeVolumeDefaults(pod)
	normalizeVolumeDefaults(expectedPod)
	normalizeTmpVolume := func(actualPod, wantPod map[string]json.RawMessage) {
		var actualVols, wantVols []map[string]json.RawMessage
		if json.Unmarshal(actualPod["volumes"], &actualVols) != nil || json.Unmarshal(wantPod["volumes"], &wantVols) != nil {
			return
		}
		var wantTmp json.RawMessage
		var wantCfg struct {
			SizeLimit string `json:"sizeLimit"`
		}
		for _, v := range wantVols {
			if sameJSON(v["name"], json.RawMessage(`"tmp"`)) {
				wantTmp = v["emptyDir"]
				break
			}
		}
		if len(wantTmp) == 0 || decodeV1Alpha2(wantTmp, &wantCfg) != nil {
			return
		}
		for _, v := range actualVols {
			if sameJSON(v["name"], json.RawMessage(`"tmp"`)) &&
				(tmpEmptyDirSizeMatches(v["emptyDir"], wantCfg.SizeLimit) || tmpEmptyDirSizeMatches(v["emptyDir"], "64Mi")) {
				v["emptyDir"] = wantTmp
				actualPod["volumes"], _ = json.Marshal(actualVols)
				return
			}
		}
	}
	normalizeTmpVolume(pod, expectedPod)
	normalizeTolerations := func(podObj map[string]json.RawMessage) {
		raw, ok := podObj["tolerations"]
		if !ok || len(bytes.TrimSpace(raw)) == 0 {
			return
		}
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) != nil {
			return
		}
		for i, item := range list {
			list[i] = normalizeTolerationJSON(item)
		}
		if encoded, err := json.Marshal(list); err == nil {
			podObj["tolerations"] = encoded
		}
	}
	normalizeTolerations(pod)
	normalizeTolerations(expectedPod)
	expectedTemplate["spec"], _ = json.Marshal(expectedPod)
	expectedSpec["template"], _ = json.Marshal(expectedTemplate)
	expected, _ = json.Marshal(expectedSpec)
	for _, key := range []string{"containers", "initContainers"} {
		var containers []map[string]json.RawMessage
		if json.Unmarshal(pod[key], &containers) != nil {
			return false
		}
		var want []map[string]json.RawMessage
		if json.Unmarshal(expectedPod[key], &want) != nil || !normalizeManagedResourceContainers(containers, want) {
			return false
		}
		for i, c := range containers {
			// Compare HTTP probe and environment defaults exactly as bootstrap
			// Pod validation does. The API server materializes these defaults
			// on the Deployment before any Pod can finish initialization.
			if key == "containers" {
				var probe map[string]json.RawMessage
				if json.Unmarshal(want[i]["readinessProbe"], &probe) == nil && len(probe["httpGet"]) > 0 && embeddedReadinessJSONEqual(c["readinessProbe"], want[i]["readinessProbe"]) {
					c["readinessProbe"] = want[i]["readinessProbe"]
				}
				if embeddedEnvironmentJSONEqual(c["env"], want[i]["env"]) {
					c["env"] = want[i]["env"]
				}
			}
			defaults := map[string]string{"resources": "{}"}
			if key == "containers" {
				defaults["terminationMessagePath"] = `"/dev/termination-log"`
				defaults["terminationMessagePolicy"] = `"File"`
			}
			var image string
			if json.Unmarshal(c["image"], &image) != nil {
				return false
			}
			policy, _ := json.Marshal(defaultImagePullPolicy(image))
			defaults["imagePullPolicy"] = string(policy)
			strip(c, defaults)
		}
		pod[key], _ = json.Marshal(containers)
	}
	template["spec"], _ = json.Marshal(pod)
	spec["template"], _ = json.Marshal(template)
	b, _ := json.Marshal(spec)
	return sameJSON(b, expected)
}

// BuildV1Alpha2RuntimePlan derives the scoped storage binding and common
// digest from the same concrete inputs that a managed runtime must consume.
func BuildV1Alpha2RuntimePlan(ref V1Alpha2ClusterRef, logicalID, deploymentUID string, profile V1Alpha2RuntimeProfile, members []V1Alpha2BootstrapMember) (V1Alpha2ApplicationInitPlan, V1Alpha2BootstrapPlan, error) {
	return buildV1Alpha2RuntimePlan(ref, logicalID, deploymentUID, profile, members, false)
}

func buildV1Alpha2RuntimePlan(ref V1Alpha2ClusterRef, logicalID, deploymentUID string, profile V1Alpha2RuntimeProfile, members []V1Alpha2BootstrapMember, seeded bool) (V1Alpha2ApplicationInitPlan, V1Alpha2BootstrapPlan, error) {
	var assignment V1Alpha2ApplicationInitPlan
	var plan V1Alpha2BootstrapPlan
	if err := ValidateV1Alpha2ApplicationProfile(profile.ApplicationProtocol, profile.EvidenceFormat); err != nil {
		return assignment, plan, err
	}
	if profile.Storage.AdminToken == "" {
		return assignment, plan, fmt.Errorf("managed application requires an admin token")
	}
	if profile.InitImage == "" || profile.PeerPort < 1 || profile.PeerPort > 65535 || profile.EvidenceFormat == "" || profile.Storage.ObjStoreBucket == "" {
		return assignment, plan, fmt.Errorf("incomplete managed runtime profile")
	}
	if !validV1Alpha2ProfileSecretName(profile.ProfileSecretName) {
		return assignment, plan, fmt.Errorf("invalid managed profile Secret name")
	}
	if _, err := v1alpha2TmpSizeLimit(profile.TmpSizeLimitMiB); err != nil {
		return assignment, plan, err
	}
	config := profile.Storage
	if err := opcontract.ValidateManagedGraphIndexes(profile.ApplicationProtocol, config.LocalGraphNodePropertyIndexes); err != nil {
		return assignment, plan, err
	}
	provider := opcontract.Provider(config.ObjStoreProvider)
	if config.ObjStoreDir != "" || (provider != opcontract.ProviderS3 && provider != opcontract.ProviderGCS && provider != opcontract.ProviderAzure) {
		return assignment, plan, fmt.Errorf("managed HA requires explicit shared S3, GCS, or Azure storage")
	}
	if config.ObjStoreDurability != "" && config.ObjStoreDurability != opcontract.ObjectStoreDurabilityBeforeAck && config.ObjStoreDurability != opcontract.ObjectStoreDurabilityAsync {
		return assignment, plan, fmt.Errorf("managed HA requires before-ack or async durability")
	}
	// This is the runtime's side-effect-free provider validation, not a bucket
	// constructor: pre-genesis checks must not contact or provision storage.
	if err := opcontract.ValidateConfig(opcontract.Config{
		Provider: provider, Endpoint: config.ObjStoreEndpoint, Bucket: config.ObjStoreBucket,
		Insecure: config.ObjStoreInsecure, AzureStorageAccount: config.ObjStoreAzureStorageAccount,
	}); err != nil {
		return assignment, plan, fmt.Errorf("invalid managed storage profile: %w", err)
	}
	// The actual S3 adapter also requires an explicit endpoint at construction.
	if provider == opcontract.ProviderS3 && strings.TrimSpace(config.ObjStoreEndpoint) == "" {
		return assignment, plan, fmt.Errorf("managed S3 endpoint is required")
	}
	cluster, err := opcontract.ManagedClusterID(ref.UID, 0)
	if err != nil {
		return assignment, plan, err
	}
	hash := sha256.Sum256([]byte("rhiza-assignment-v1\x00" + ref.UID + "\x00" + deploymentUID))
	id := fmt.Sprintf("init-%x", hash)
	if seeded && !profile.HasGuardProfile() {
		return assignment, plan, fmt.Errorf("genesisIntent Seed requires a guard-only runtime profile")
	}
	if profile.HasGuardProfile() {
		if err := validateGuardProfile(profile); err != nil {
			return assignment, plan, err
		}
		if seeded {
			id = guardSeedAssignmentID(ref, deploymentUID, profile, members)
		} else {
			id = guardAssignmentID(ref, deploymentUID, profile)
		}
	}
	configPrefix, _, err := opcontract.ManagedNamespacePrefixes(profile.Storage.ObjStorePrefix, ref.UID, 0, id, string(cluster))
	if err != nil {
		return assignment, plan, err
	}
	config.ClusterID = cluster
	config.ObjStorePrefix = configPrefix
	binding, err := opcontract.ManagedStorageBinding(config)
	if err != nil {
		return assignment, plan, err
	}
	durability := config.ObjStoreDurability
	if durability == "" {
		durability = opcontract.ObjectStoreDurabilityBeforeAck
	}
	common := make([]quepaxa.Member, 0, len(members))
	for _, member := range members {
		common = append(common, member.Member)
	}
	digest, err := opcontract.ManagedBootstrapPlanDigestForProtocol(string(cluster), common, binding, profile.EvidenceFormat, durability, config.EnableReconfiguration, profile.ApplicationProtocol)
	if err != nil {
		return assignment, plan, err
	}
	assignment, err = NewV1Alpha2ApplicationInitPlan(ref, logicalID, deploymentUID, id, binding, digest, profile.EvidenceFormat)
	if err != nil {
		return assignment, plan, err
	}
	assignment.ApplicationProtocol = profile.ApplicationProtocol
	plan = V1Alpha2BootstrapPlan{ClusterID: cluster, Members: members, PhysicalBinding: binding, EvidenceFormat: profile.EvidenceFormat, Durability: durability, Reconfiguration: config.EnableReconfiguration}
	return assignment, plan, nil
}

// V1Alpha2InitializationPlanProvider derives a common plan from trusted runtime
// storage and bootstrap configuration, bound to the live candidate identity.
type V1Alpha2InitializationPlanProvider func(context.Context, V1Alpha2ClusterRef, string, string) (V1Alpha2ApplicationInitPlan, error)

// ReconcileV1Alpha2Initialization creates only an inert generation-zero candidate.
func ReconcileV1Alpha2Initialization(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, providers ...V1Alpha2InitializationPlanProvider) (V1Alpha2StatusSnapshot, error) {
	store := &V1Alpha2StatusStore{Kube: kube}
	p, err := store.path(ref)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var obj map[string]json.RawMessage
	if err = kube.Get(ctx, p, &obj); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	b, _ := json.Marshal(obj)
	c, err := DecodeV1Alpha2Cluster(b)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid cluster: %w", err)
	}
	if c.Spec.PersistentVolume != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("persistent voters require namespaced initialization")
	}
	var name, ns, uid, rv string
	_ = json.Unmarshal(c.Metadata["name"], &name)
	_ = json.Unmarshal(c.Metadata["namespace"], &ns)
	_ = json.Unmarshal(c.Metadata["uid"], &uid)
	_ = json.Unmarshal(c.Metadata["resourceVersion"], &rv)
	if name != ref.Name || ns != ref.Namespace || uid != ref.UID || !v1alpha2NonBlank.MatchString(rv) || (len(c.Metadata["deletionTimestamp"]) > 0 && string(c.Metadata["deletionTimestamp"]) != "null") {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid cluster identity")
	}
	if c.Spec.GenesisIntent == nil || *c.Spec.GenesisIntent != "Create" {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("cluster lacks creation intent")
	}
	status := map[string]json.RawMessage{}
	if len(c.Status) > 0 && string(c.Status) != "null" {
		status, err = jsonObject(c.Status)
		if err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	if _, ok := status["genesis"]; ok {
		return store.snapshot(ref, obj)
	}
	if err := validateV1Alpha2ReplicaGenesis(c); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if len(providers) != 1 || providers[0] == nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("initialization requires a runtime common plan provider")
	}
	// Historical CRs remain structurally readable but cannot start an execution
	// profile. The provider is invoked only once below, with the real live UID.
	if _, _, err := opcontract.ManagedApplicationPolicy(c.Spec.ApplicationProtocol); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	for _, key := range []string{"authority", "applicationInit", "recoveryQueue", "pendingWrite", "transition", "receipt", "decision"} {
		if _, ok := status[key]; ok {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("existing %s prevents genesis", key)
		}
	}
	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	labels := map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"}
	desired := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": depName, "namespace": ref.Namespace, "labels": labels, "ownerReferences": []any{map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}}}, "spec": map[string]any{"replicas": 0, "selector": map[string]any{"matchLabels": labels}, "template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": map[string]any{"containers": c.Spec.Workload.PodTemplate.Spec.Containers}}}}
	base := "/apis/apps/v1/namespaces/" + ref.Namespace + "/deployments"
	var created map[string]json.RawMessage
	postErr := kube.Post(ctx, base, desired, &created)
	var apiErr *APIError
	if errors.As(postErr, &apiErr) && apiErr.StatusCode != http.StatusConflict {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("create candidate: %w", postErr)
	}
	// Even a successful response is read back: the live UID and admitted template matter.
	var live map[string]json.RawMessage
	if err := kube.Get(ctx, base+"/"+depName, &live); err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("candidate creation outcome unknown: %w", err)
	}
	if err := validateInertCandidate(live, desired, ref, depName); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	meta, _ := jsonObject(live["metadata"])
	var deploymentUID string
	var deploymentRV string
	_ = json.Unmarshal(meta["uid"], &deploymentUID)
	_ = json.Unmarshal(meta["resourceVersion"], &deploymentRV)
	if postErr == nil {
		createdMeta, err := jsonObject(created["metadata"])
		var createdUID string
		if err != nil || json.Unmarshal(createdMeta["uid"], &createdUID) != nil || createdUID == "" || createdUID != deploymentUID {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("candidate creation UID mismatch")
		}
	}
	plan, err := providers[0](ctx, ref, c.Spec.LogicalID, deploymentUID)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("build initialization plan: %w", err)
	}
	return initializeV1Alpha2AuthorityWithPlan(ctx, store, ref, depName, &c.Spec, deploymentUID, deploymentRV, &plan)
}

func validateInertCandidate(live map[string]json.RawMessage, desired map[string]any, ref V1Alpha2ClusterRef, name string) error {
	var d struct {
		APIVersion, Kind string
		Metadata         struct {
			Name, Namespace, UID, ResourceVersion string
			DeletionTimestamp                     *string
			Labels                                map[string]string
			OwnerReferences                       []struct {
				APIVersion, Kind, Name, UID string
				Controller                  bool
			}
		}
		Spec struct {
			Replicas *int
			Selector json.RawMessage
			Template struct {
				Metadata map[string]json.RawMessage
				Spec     map[string]json.RawMessage
			}
		}
	}
	b, _ := json.Marshal(live)
	if json.Unmarshal(b, &d) != nil {
		return fmt.Errorf("invalid candidate")
	}
	labels := desired["metadata"].(map[string]any)["labels"].(map[string]string)
	if d.APIVersion != "apps/v1" || d.Kind != "Deployment" || d.Metadata.Name != name || d.Metadata.Namespace != ref.Namespace || !v1alpha2NonBlank.MatchString(d.Metadata.UID) || !v1alpha2NonBlank.MatchString(d.Metadata.ResourceVersion) || d.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(d.Metadata.Labels, labels) || len(d.Metadata.OwnerReferences) != 1 || d.Metadata.OwnerReferences[0].APIVersion != V1Alpha2APIVersion || d.Metadata.OwnerReferences[0].Kind != "RhizaCluster" || d.Metadata.OwnerReferences[0].Name != ref.Name || d.Metadata.OwnerReferences[0].UID != ref.UID || !d.Metadata.OwnerReferences[0].Controller || d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
		return fmt.Errorf("candidate identity or replicas mismatch")
	}
	selector, _ := json.Marshal(map[string]any{"matchLabels": labels})
	if !sameJSON(d.Spec.Selector, selector) {
		return fmt.Errorf("candidate selector mismatch")
	}
	meta, _ := json.Marshal(map[string]any{"labels": labels})
	if raw, ok := d.Spec.Template.Metadata["creationTimestamp"]; ok && sameJSON(raw, json.RawMessage("null")) {
		delete(d.Spec.Template.Metadata, "creationTimestamp")
	}
	rawMeta, _ := json.Marshal(d.Spec.Template.Metadata)
	if !sameJSON(rawMeta, meta) {
		return fmt.Errorf("candidate template metadata mismatch")
	}
	// Kubernetes adds these deterministic defaults to a Pod template.
	defaults := map[string]string{"restartPolicy": "\"Always\"", "dnsPolicy": "\"ClusterFirst\"", "schedulerName": "\"default-scheduler\"", "terminationGracePeriodSeconds": "30", "securityContext": "{}"}
	for key, value := range defaults {
		if raw, ok := d.Spec.Template.Spec[key]; ok && sameJSON(raw, json.RawMessage(value)) {
			delete(d.Spec.Template.Spec, key)
		}
	}
	var containers []map[string]json.RawMessage
	if json.Unmarshal(d.Spec.Template.Spec["containers"], &containers) != nil {
		return fmt.Errorf("invalid candidate containers")
	}
	var expectedContainers []map[string]json.RawMessage
	if json.Unmarshal(mustMarshal(desired["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"]), &expectedContainers) != nil || !normalizeManagedResourceContainers(containers, expectedContainers) {
		return fmt.Errorf("candidate resources exceed operator guardrails")
	}
	for _, c := range containers {
		for key, value := range map[string]string{"terminationMessagePath": "\"/dev/termination-log\"", "terminationMessagePolicy": "\"File\"", "resources": "{}"} {
			if raw, ok := c[key]; ok && sameJSON(raw, json.RawMessage(value)) {
				delete(c, key)
			}
		}
		var image string
		if json.Unmarshal(c["image"], &image) != nil {
			return fmt.Errorf("invalid candidate image")
		}
		policy, _ := json.Marshal(defaultImagePullPolicy(image))
		if raw, ok := c["imagePullPolicy"]; ok && sameJSON(raw, policy) {
			delete(c, "imagePullPolicy")
		}
	}
	d.Spec.Template.Spec["containers"], _ = json.Marshal(containers)
	want, _ := json.Marshal(desired["spec"].(map[string]any)["template"].(map[string]any)["spec"])
	got, _ := json.Marshal(d.Spec.Template.Spec)
	if !sameJSON(got, want) {
		return fmt.Errorf("candidate template mismatch")
	}
	return nil
}

func mustMarshal(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func defaultImagePullPolicy(image string) string {
	name, _, digest := strings.Cut(image, "@")
	colon := strings.LastIndexByte(name, ':')
	if colon > strings.LastIndexByte(name, '/') {
		if name[colon+1:] == "latest" {
			return "Always"
		}
		return "IfNotPresent"
	}
	if digest {
		return "IfNotPresent"
	}
	return "Always"
}

// RunV1Alpha2Initialization polls complete namespace-scoped lists until canceled.
func RunV1Alpha2Initialization(ctx context.Context, kube *Kubernetes, interval time.Duration, providers ...V1Alpha2InitializationPlanProvider) error {
	return runV1Alpha2Initialization(ctx, kube, interval, func() error { return initializeV1Alpha2List(ctx, kube, providers...) })
}

// RunV1Alpha2ManagedInitialization explicitly selects one installed profile.
func RunV1Alpha2ManagedInitialization(ctx context.Context, kube *Kubernetes, interval time.Duration, profile V1Alpha2RuntimeProfile) error {
	if _, _, err := BuildV1Alpha2RuntimePlan(V1Alpha2ClusterRef{UID: "profile-validation"}, "profile-validation", "profile-validation", profile, nil); err != nil {
		return fmt.Errorf("invalid managed runtime profile")
	}
	return runV1Alpha2Initialization(ctx, kube, interval, func() error {
		return initializeV1Alpha2ListWithContext(ctx, kube, func(clusterCtx context.Context, ref V1Alpha2ClusterRef) error {
			return reconcileV1Alpha2ManagedCluster(clusterCtx, kube, ref, profile)
		})
	})
}

var guardUnselectedLogged sync.Map

const (
	appInitPendingBaseBackoff = 30 * time.Second
	appInitPendingMaxBackoff  = 10 * time.Minute
)

type appInitPendingState struct {
	namespace       string
	resourceVersion string
	backoff         time.Duration
	nextRetry       time.Time
}

var (
	appInitPendingMu    sync.Mutex
	appInitPendingByUID = map[string]appInitPendingState{}
	appInitPendingNow   = time.Now
)

func shouldSkipAppInitPending(uid, rv string, now time.Time) bool {
	appInitPendingMu.Lock()
	defer appInitPendingMu.Unlock()
	state, ok := appInitPendingByUID[uid]
	if !ok {
		return false
	}
	if rv != "" && state.resourceVersion != rv {
		delete(appInitPendingByUID, uid)
		return false
	}
	return now.Before(state.nextRetry)
}

func recordAppInitPending(ref V1Alpha2ClusterRef, rv string, now time.Time) time.Duration {
	appInitPendingMu.Lock()
	defer appInitPendingMu.Unlock()
	prev := appInitPendingByUID[ref.UID]
	next := appInitPendingBaseBackoff
	if prev.backoff > 0 && prev.resourceVersion == rv {
		next = min(prev.backoff*2, appInitPendingMaxBackoff)
	}
	appInitPendingByUID[ref.UID] = appInitPendingState{
		namespace:       ref.Namespace,
		resourceVersion: rv,
		backoff:         next,
		nextRetry:       now.Add(next),
	}
	return next
}

func clearAppInitPending(uid string) {
	appInitPendingMu.Lock()
	delete(appInitPendingByUID, uid)
	appInitPendingMu.Unlock()
}

func pruneAppInitPending(scopeNamespace string, seenUID map[string]bool) {
	appInitPendingMu.Lock()
	defer appInitPendingMu.Unlock()
	for uid, state := range appInitPendingByUID {
		if (scopeNamespace == "" || state.namespace == scopeNamespace) && !seenUID[uid] {
			delete(appInitPendingByUID, uid)
		}
	}
}

func pruneGuardUnselectedLogged(scopeNamespace string, seenUID map[string]bool) {
	guardUnselectedLogged.Range(func(k, v any) bool {
		uid, okUID := k.(string)
		ns, okNS := v.(string)
		if !okUID || !okNS {
			guardUnselectedLogged.Delete(k)
			return true
		}
		if (scopeNamespace == "" || ns == scopeNamespace) && !seenUID[uid] {
			guardUnselectedLogged.Delete(k)
		}
		return true
	})
}

func reconcileV1Alpha2ManagedCluster(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile) error {
	var snapshot V1Alpha2StatusSnapshot
	var err error
	if profile.HasGuardProfile() && strings.HasPrefix(ref.Name, guardTargetPrefix) {
		// A generated CR is never a genesis request. Only its predecessor
		// can release the staged candidate, including after a restart.
		snapshot, profile, err = selectedGuardSuccessorWithProfile(ctx, kube, ref, profile)
		if err != nil {
			return err
		}
		if snapshot.object == nil {
			// A retired 2nd+ generation rhiza-dr-* CR is no longer selected by
			// the Service, but still needs status.retired tracking and TTL GC
			// once it has committed authority. Uncommitted staged candidates
			// fail Load and remain untouched.
			committed, loadErr := (&V1Alpha2StatusStore{Kube: kube}).Load(ctx, ref)
			if loadErr != nil {
				return nil
			}
			var retiredSpec V1Alpha2ClusterSpec
			if json.Unmarshal(committed.object["spec"], &retiredSpec) != nil || retiredSpec.ManagedPVC() {
				return nil
			}
			_, cutoverToOther, selErr := guardServiceSelection(ctx, kube, ref, profile)
			if selErr != nil || !cutoverToOther {
				return selErr
			}
			return reconcileRetiredGuardCluster(ctx, kube, ref, profile, committed, retiredSpec)
		}
	} else {
		snapshot, err = ReconcileV1Alpha2ManagedInitialization(ctx, kube, ref, profile)
		if err != nil {
			return err
		}
	}
	var spec V1Alpha2ClusterSpec
	if err := json.Unmarshal(snapshot.object["spec"], &spec); err != nil {
		return err
	}
	appInitPending := false
	if appInit, initErr := parseV1Alpha2ApplicationInit(snapshot); initErr == nil && appInit.State == "Unused" {
		appInitPending = true
	}
	guardActive := profile.HasGuardProfile() && !spec.ManagedPVC()
	guardOK := false
	if guardActive {
		// Never rely on the incident annotation: rearming the current
		// generation clears it, and the next incident overwrites it.
		selected, cutoverToOther, err := guardServiceSelection(ctx, kube, ref, profile)
		if err != nil {
			return err
		}
		if !selected && !cutoverToOther && !appInitPending {
			admission, err := parseV1Alpha2Admission(snapshot)
			if err != nil {
				return err
			}
			if hasV1Alpha2Transition(admission.Transition()) {
				cutoverToOther = true
			}
		}
		if cutoverToOther {
			guardUnselectedLogged.Delete(ref.UID)
			if appInitPending {
				return ErrV1Alpha2ApplicationInitPending
			}
			return reconcileRetiredGuardCluster(ctx, kube, ref, profile, snapshot, spec)
		}
		clearRetiredClusterMetric(ref.UID)
		guardOK = selected
		if selected {
			guardUnselectedLogged.Delete(ref.UID)
		} else if _, loaded := guardUnselectedLogged.LoadOrStore(ref.UID, ref.Namespace); !loaded {
			log.Printf("guard-only recovery skipped for %s/%s (uid=%s): Service %s selector does not match %s=%s %s=0; continuing managed production reconcile",
				ref.Namespace, ref.Name, ref.UID, profile.Service, guardClusterLabel, ref.UID, guardGenerationLabel)
		}
	}
	var auxErrs []error
	if err := ReconcileV1Alpha2ManagedProduction(ctx, kube, ref); err != nil {
		auxErrs = append(auxErrs, err)
	}
	if err := ReconcileV1Alpha2PartitionReaders(ctx, kube, ref, spec, profile); err != nil {
		auxErrs = append(auxErrs, err)
	}
	if appInitPending {
		if len(auxErrs) > 0 {
			return errors.Join(auxErrs...)
		}
		return ErrV1Alpha2ApplicationInitPending
	}
	var primaryErr error
	if guardOK {
		if err := reconcileGuardOnly(ctx, kube, ref, profile, snapshot, spec); err != nil {
			primaryErr = err
		} else if !guardRolloutPending(snapshot) {
			if selected, err := guardSelected(ctx, kube, ref, profile); err != nil {
				primaryErr = err
			} else if selected {
				if active, err := guardRecoveryActive(ctx, kube, ref, profile); err != nil {
					primaryErr = err
				} else if active {
					if snapshot.replicaStep != nil {
						primaryErr = ReconcileV1Alpha2ReplicaScale(ctx, &V1Alpha2StatusStore{Kube: kube}, ref)
					}
				} else if err := ReconcileV1Alpha2ManagedImageUpgrade(ctx, kube, ref, profile); err != nil {
					primaryErr = err
				} else {
					primaryErr = ReconcileV1Alpha2ReplicaScale(ctx, &V1Alpha2StatusStore{Kube: kube}, ref)
				}
			}
		}
	} else {
		primaryErr = ReconcileV1Alpha2ReplicaScale(ctx, &V1Alpha2StatusStore{Kube: kube}, ref)
	}
	if primaryErr != nil {
		auxErrs = append(auxErrs, primaryErr)
	}
	return errors.Join(auxErrs...)
}

func runV1Alpha2Initialization(ctx context.Context, kube *Kubernetes, interval time.Duration, scan func() error) error {
	if kube == nil || !validNamespace(kube.Namespace) || interval <= 0 {
		return fmt.Errorf("invalid initializer configuration")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		v1alpha2NextRequeueNS.Store(0)
		if err := scan(); err != nil && ctx.Err() == nil {
			log.Printf("initializer scan failed: %v", err)
		}
		delay := nextV1Alpha2PollDelay(interval, time.Now())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

const (
	v1alpha2MinRequeueDelay       = 250 * time.Millisecond
	v1alpha2ActiveTransitionDelay = 1 * time.Second
	v1alpha2ImmediateRequeueDelay = 250 * time.Millisecond
)

// scheduleV1Alpha2Requeue records an earlier wake time for the next scan loop
// iteration. It is safe for concurrent workers and never bypasses any safety
// or admission check; steady-state clusters never call it.
func scheduleV1Alpha2Requeue(delay time.Duration) {
	if delay < v1alpha2MinRequeueDelay {
		delay = v1alpha2MinRequeueDelay
	}
	target := time.Now().Add(delay).UnixNano()
	for {
		cur := v1alpha2NextRequeueNS.Load()
		if cur != 0 && cur <= target {
			return
		}
		if v1alpha2NextRequeueNS.CompareAndSwap(cur, target) {
			return
		}
	}
}

func nextV1Alpha2PollDelay(interval time.Duration, now time.Time) time.Duration {
	raw := v1alpha2NextRequeueNS.Swap(0)
	if raw == 0 {
		return interval
	}
	delay := time.Unix(0, raw).Sub(now)
	if delay < v1alpha2MinRequeueDelay {
		delay = v1alpha2MinRequeueDelay
	}
	if delay > interval {
		return interval
	}
	return delay
}

var (
	v1alpha2ClusterReconcileTimeoutNS atomic.Int64
	v1alpha2ReconcileConcurrency      atomic.Int64
	v1alpha2NextRequeueNS             atomic.Int64
)

const (
	v1alpha2ListPageLimit       = 500
	v1alpha2MaxReconcileWorkers = 256
	v1alpha2MaxListGoneRetries  = 3
)

func setClusterReconcileTimeout(d time.Duration) time.Duration {
	return time.Duration(v1alpha2ClusterReconcileTimeoutNS.Swap(int64(d)))
}

// ConfigureReconcileConcurrency sets the bounded worker pool size used when
// reconciling multiple RhizaCluster resources during a single scan.
func ConfigureReconcileConcurrency(n int) error {
	if n < 1 || n > v1alpha2MaxReconcileWorkers {
		return fmt.Errorf("reconcile concurrency %d out of range [1, %d]", n, v1alpha2MaxReconcileWorkers)
	}
	v1alpha2ReconcileConcurrency.Store(int64(n))
	return nil
}

func reconcileConcurrency() int {
	if n := int(v1alpha2ReconcileConcurrency.Load()); n > 0 {
		return n
	}
	return 1
}

func clusterReconcileTimeout() time.Duration {
	if d := time.Duration(v1alpha2ClusterReconcileTimeoutNS.Load()); d > 0 {
		return d
	}
	return max(4*operatorTimeouts().HTTPTimeout, 2*time.Minute)
}

func initializeV1Alpha2List(ctx context.Context, kube *Kubernetes, providers ...V1Alpha2InitializationPlanProvider) error {
	return initializeV1Alpha2ListWithContext(ctx, kube, func(clusterCtx context.Context, ref V1Alpha2ClusterRef) error {
		_, err := ReconcileV1Alpha2Initialization(clusterCtx, kube, ref, providers...)
		return err
	})
}

func initializeV1Alpha2ListWith(ctx context.Context, kube *Kubernetes, reconcile func(V1Alpha2ClusterRef) error) error {
	return initializeV1Alpha2ListWithContext(ctx, kube, func(_ context.Context, ref V1Alpha2ClusterRef) error {
		return reconcile(ref)
	})
}

func initializeV1Alpha2ListWithContext(ctx context.Context, kube *Kubernetes, reconcile func(context.Context, V1Alpha2ClusterRef) error) error {
	base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + kube.Namespace + "/rhizaclusters"
	if kube.Namespace == "" {
		base = "/apis/rhiza.mrchypark.dev/v1alpha2/rhizaclusters"
	}
	var refs []V1Alpha2ClusterRef
	var refRV map[string]string
	var seenUID map[string]bool
	goneRetries := 0
	for {
		refs = nil
		refRV = map[string]string{}
		seen := map[string]bool{}
		seenUID = map[string]bool{}
		tokens := map[string]bool{}
		token, version := "", ""
		restart := false
		for {
			params := url.Values{}
			params.Set("limit", strconv.Itoa(v1alpha2ListPageLimit))
			if token != "" {
				params.Set("continue", token)
			}
			path := base + "?" + params.Encode()
			var page struct {
				APIVersion, Kind string
				Metadata         struct {
					ResourceVersion string
					Continue        string
				}
				Items []json.RawMessage
			}
			if err := kube.Get(ctx, path, &page); err != nil {
				var apiErr *APIError
				if token != "" && errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusGone && goneRetries < v1alpha2MaxListGoneRetries {
					goneRetries++
					restart = true
					break
				}
				return err
			}
			if page.APIVersion != V1Alpha2APIVersion || page.Kind != "RhizaClusterList" || !v1alpha2NonBlank.MatchString(page.Metadata.ResourceVersion) || (version != "" && version != page.Metadata.ResourceVersion) || page.Items == nil {
				return fmt.Errorf("invalid cluster list")
			}
			version = page.Metadata.ResourceVersion
			for itemIndex, raw := range page.Items {
				c, err := DecodeV1Alpha2Cluster(raw)
				if err != nil {
					log.Printf("initializer list item %d failed: %v", itemIndex, err)
					continue
				}
				var ref V1Alpha2ClusterRef
				var rv string
				_ = json.Unmarshal(c.Metadata["name"], &ref.Name)
				_ = json.Unmarshal(c.Metadata["namespace"], &ref.Namespace)
				_ = json.Unmarshal(c.Metadata["uid"], &ref.UID)
				_ = json.Unmarshal(c.Metadata["resourceVersion"], &rv)
				identityKube := *kube
				if kube.Namespace == "" {
					identityKube.Namespace = ref.Namespace
				}
				key := ref.Namespace + "/" + ref.Name
				if _, err := (&V1Alpha2StatusStore{Kube: &identityKube}).path(ref); err != nil || !v1alpha2NonBlank.MatchString(rv) || seen[key] || seenUID[ref.UID] {
					return fmt.Errorf("invalid list identity")
				}
				seen[key] = true
				seenUID[ref.UID] = true
				refRV[ref.UID] = rv
				if c.Spec.GenesisIntent != nil && validV1Alpha2GenesisIntent(*c.Spec.GenesisIntent) {
					refs = append(refs, ref)
				}
			}
			token = page.Metadata.Continue
			if token == "" {
				break
			}
			if tokens[token] {
				return fmt.Errorf("repeated list continuation")
			}
			tokens[token] = true
		}
		if !restart {
			break
		}
	}
	pruneGuardUnselectedLogged(kube.Namespace, seenUID)
	pruneRetiredClusters(kube.Namespace, seenUID)
	pruneAppInitPending(kube.Namespace, seenUID)
	reconcileOne := func(ref V1Alpha2ClusterRef) {
		defer func() {
			if r := recover(); r != nil {
				clearAppInitPending(ref.UID)
				log.Printf("initializer cluster %s/%s panicked: %v\n%s", ref.Namespace, ref.Name, r, debug.Stack())
			}
		}()
		rv := refRV[ref.UID]
		if shouldSkipAppInitPending(ref.UID, rv, appInitPendingNow()) {
			return
		}
		timeout := clusterReconcileTimeout()
		clusterCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		err := reconcile(clusterCtx, ref)
		if err != nil && ctx.Err() == nil {
			if errors.Is(err, ErrV1Alpha2ApplicationInitPending) {
				backoff := recordAppInitPending(ref, rv, appInitPendingNow())
				log.Printf("initializer cluster %s/%s awaiting initial application evidence (applicationInit.state=Unused); backing off %s", ref.Namespace, ref.Name, backoff)
				return
			}
			clearAppInitPending(ref.UID)
			if errors.Is(clusterCtx.Err(), context.DeadlineExceeded) {
				log.Printf("initializer cluster %s/%s timed out after %s: %v", ref.Namespace, ref.Name, timeout, err)
			} else {
				log.Printf("initializer cluster %s/%s failed: %v", ref.Namespace, ref.Name, err)
			}
			return
		}
		clearAppInitPending(ref.UID)
	}
	workers := min(reconcileConcurrency(), len(refs))
	if workers <= 1 {
		for _, ref := range refs {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			reconcileOne(ref)
		}
		return ctx.Err()
	}
	jobs := make(chan V1Alpha2ClusterRef, len(refs))
	for _, ref := range refs {
		jobs <- ref
	}
	close(jobs)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for ref := range jobs {
				if ctx.Err() != nil {
					return
				}
				reconcileOne(ref)
			}
		}()
	}
	wg.Wait()
	return ctx.Err()
}
