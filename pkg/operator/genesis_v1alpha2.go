package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"unicode/utf8"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type v1alpha2Genesis struct {
	OwnerUID      string `json:"ownerUID"`
	LogicalID     string `json:"logicalID"`
	DeploymentUID string `json:"deploymentUID"`
	StorageID     string `json:"storageID"`
	IntentHash    string `json:"intentHash"`
}

func genesisHash(ref V1Alpha2ClusterRef, logicalID, deploymentUID, storageID string) string {
	b, _ := json.Marshal([]string{"rhiza-v1alpha2-genesis", ref.Namespace, ref.Name, ref.UID, logicalID, deploymentUID, storageID, "Create"})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func genesisStorageID(uid string) string {
	h := sha256.Sum256([]byte("rhiza-v1alpha2-storage\x00" + uid + "\x000"))
	return "rhiza-" + hex.EncodeToString(h[:])
}

// V1Alpha2GenesisDeploymentName identifies the generation-zero Deployment plan.
func V1Alpha2GenesisDeploymentName(clusterUID string) (string, error) {
	if !v1alpha2NonBlank.MatchString(clusterUID) || utf8.RuneCountInString(clusterUID) > 256 {
		return "", fmt.Errorf("invalid cluster UID")
	}
	h := sha256.Sum256([]byte(clusterUID))
	return "rhiza-" + hex.EncodeToString(h[:10]) + "-g0", nil
}

func validateGenesisReceipt(raw json.RawMessage, ref V1Alpha2ClusterRef, logicalID string) error {
	var r v1alpha2Genesis
	if decodeV1Alpha2(raw, &r) != nil || r.OwnerUID != ref.UID || !v1alpha2NonBlank.MatchString(r.OwnerUID) || utf8.RuneCountInString(r.OwnerUID) > 256 || r.LogicalID != logicalID || !v1alpha2NonBlank.MatchString(r.LogicalID) || utf8.RuneCountInString(r.LogicalID) > 256 || !v1alpha2NonBlank.MatchString(r.DeploymentUID) || utf8.RuneCountInString(r.DeploymentUID) > 256 || r.StorageID != genesisStorageID(ref.UID) || r.IntentHash != genesisHash(ref, logicalID, r.DeploymentUID, r.StorageID) {
		return fmt.Errorf("invalid genesis receipt")
	}
	return nil
}

// InitializeV1Alpha2Authority initializes only a creation-intent cluster. The
// storage ID is a logical namespace, not evidence of a provisioned bucket.
func InitializeV1Alpha2Authority(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string) (V1Alpha2StatusSnapshot, error) {
	return initializeV1Alpha2Authority(ctx, s, ref, deploymentName, nil, "", "")
}

func initializeV1Alpha2Authority(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string, expected *V1Alpha2ClusterSpec, expectedUID, expectedRV string) (V1Alpha2StatusSnapshot, error) {
	return initializeV1Alpha2AuthorityWithPlan(ctx, s, ref, deploymentName, expected, expectedUID, expectedRV, nil)
}

// InitializeV1Alpha2AuthorityWithPlan creates an assignment atomically with genesis.
func InitializeV1Alpha2AuthorityWithPlan(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string, plan V1Alpha2ApplicationInitPlan) (V1Alpha2StatusSnapshot, error) {
	return initializeV1Alpha2AuthorityWithPlan(ctx, s, ref, deploymentName, nil, "", "", &plan)
}

// InitializeV1Alpha2AuthorityWithBootstrap commits the full public plan with genesis.
func InitializeV1Alpha2AuthorityWithBootstrap(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string, plan V1Alpha2ApplicationInitPlan, bootstrap V1Alpha2BootstrapPlan) (V1Alpha2StatusSnapshot, error) {
	return initializeV1Alpha2AuthorityWithPlan(ctx, s, ref, deploymentName, nil, "", "", &plan, &bootstrap)
}

// InitializeV1Alpha2AuthorityWithExpectedBootstrap rejects a changed candidate.
func InitializeV1Alpha2AuthorityWithExpectedBootstrap(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string, expected V1Alpha2ClusterSpec, deploymentUID, deploymentRV string, plan V1Alpha2ApplicationInitPlan, bootstrap V1Alpha2BootstrapPlan) (V1Alpha2StatusSnapshot, error) {
	if deploymentUID == "" || deploymentRV == "" {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("candidate identity and resourceVersion required")
	}
	return initializeV1Alpha2AuthorityWithPlan(ctx, s, ref, deploymentName, &expected, deploymentUID, deploymentRV, &plan, &bootstrap)
}

func validateV1Alpha2BootstrapPlan(ref V1Alpha2ClusterRef, assignment V1Alpha2ApplicationInitPlan, p V1Alpha2BootstrapPlan, count int) error {
	cluster, err := opcontract.ManagedClusterID(ref.UID, 0)
	if err != nil || p.ClusterID != cluster || len(p.Members) < 3 || len(p.Members) > 64 || count != len(p.Members) || p.PhysicalBinding != assignment.PhysicalBinding || p.EvidenceFormat != assignment.EvidenceFormat || (p.Durability != opcontract.ObjectStoreDurabilityBeforeAck && p.Durability != opcontract.ObjectStoreDurabilityAsync) {
		return fmt.Errorf("invalid bootstrap plan binding")
	}
	members := make([]quepaxa.Member, 0, len(p.Members))
	seen := map[string]bool{}
	for _, entry := range p.Members {
		id, err := opcontract.ManagedNodeID(entry.PodUID)
		u, urlErr := url.Parse(entry.Member.PeerURL)
		if err != nil || entry.Member.ID != id || seen[entry.PodUID] || entry.Member.WALIdentity != "" || urlErr != nil || u.Scheme != "quic" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("invalid bootstrap member")
		}
		host, port, e := net.SplitHostPort(u.Host)
		n, e2 := strconv.Atoi(port)
		if e != nil || net.ParseIP(host) == nil || net.ParseIP(host).IsUnspecified() || e2 != nil || n < 1 || n > 65535 {
			return fmt.Errorf("invalid bootstrap endpoint")
		}
		seen[entry.PodUID] = true
		members = append(members, entry.Member)
	}
	digest, err := opcontract.ManagedBootstrapPlanDigestForProtocol(string(p.ClusterID), members, p.PhysicalBinding, p.EvidenceFormat, p.Durability, p.Reconfiguration, assignment.ApplicationProtocol)
	if err != nil || digest != assignment.BootstrapPlanDigest {
		return fmt.Errorf("bootstrap digest mismatch")
	}
	return nil
}

func initializeV1Alpha2AuthorityWithPlan(ctx context.Context, s *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, deploymentName string, expected *V1Alpha2ClusterSpec, expectedUID, expectedRV string, plan *V1Alpha2ApplicationInitPlan, bootstraps ...*V1Alpha2BootstrapPlan) (V1Alpha2StatusSnapshot, error) {
	if plan != nil {
		if err := ValidateV1Alpha2ApplicationProfile(plan.ApplicationProtocol, plan.EvidenceFormat); err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	p, err := s.path(ref)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	expectedName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil || deploymentName != expectedName {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("deployment name does not match genesis plan")
	}
	var obj map[string]json.RawMessage
	if err = s.Kube.Get(ctx, p, &obj); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	clusterJSON, err := json.Marshal(obj)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	cluster, err := DecodeV1Alpha2Cluster(clusterJSON)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid cluster: %w", err)
	}
	if expected != nil && !reflect.DeepEqual(cluster.Spec, *expected) {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("cluster intent changed during candidate creation")
	}
	meta, err := jsonObject(obj["metadata"])
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var version, kind, uid, name, ns, rv string
	_ = json.Unmarshal(obj["apiVersion"], &version)
	_ = json.Unmarshal(obj["kind"], &kind)
	_ = json.Unmarshal(meta["uid"], &uid)
	_ = json.Unmarshal(meta["name"], &name)
	_ = json.Unmarshal(meta["namespace"], &ns)
	_ = json.Unmarshal(meta["resourceVersion"], &rv)
	if version != V1Alpha2APIVersion || kind != "RhizaCluster" || uid != ref.UID || name != ref.Name || ns != ref.Namespace || !v1alpha2NonBlank.MatchString(rv) || (len(meta["deletionTimestamp"]) > 0 && string(meta["deletionTimestamp"]) != "null") {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("invalid cluster identity")
	}
	spec, err := jsonObject(obj["spec"])
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var intent, logicalID string
	if json.Unmarshal(spec["genesisIntent"], &intent) != nil || !validV1Alpha2GenesisIntent(intent) || json.Unmarshal(spec["logicalID"], &logicalID) != nil || !v1alpha2NonBlank.MatchString(logicalID) || utf8.RuneCountInString(logicalID) > 256 {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("cluster lacks valid creation intent")
	}
	status := map[string]json.RawMessage{}
	if len(obj["status"]) > 0 && string(obj["status"]) != "null" {
		status, err = jsonObject(obj["status"])
		if err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	if _, ok := status["genesis"]; ok {
		return s.snapshot(ref, obj)
	}
	if err := validateV1Alpha2ReplicaGenesis(cluster); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if plan == nil || len(bootstraps) != 1 || bootstraps[0] == nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("genesis requires an explicit application initialization plan")
	}
	if _, ok := status["authority"]; ok {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("authority without genesis receipt")
	}
	for _, key := range []string{"recoveryQueue", "pendingWrite", "transition", "receipt", "decision", "applicationInit", "bootstrapPlan"} {
		if _, ok := status[key]; ok {
			return V1Alpha2StatusSnapshot{}, fmt.Errorf("existing %s prevents genesis", key)
		}
	}
	var deployment struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name              string            `json:"name"`
			Namespace         string            `json:"namespace"`
			UID               string            `json:"uid"`
			ResourceVersion   string            `json:"resourceVersion"`
			DeletionTimestamp *string           `json:"deletionTimestamp"`
			Labels            map[string]string `json:"labels"`
			OwnerReferences   []struct {
				APIVersion string `json:"apiVersion"`
				Kind       string `json:"kind"`
				Name       string `json:"name"`
				UID        string `json:"uid"`
				Controller bool   `json:"controller"`
			} `json:"ownerReferences"`
		} `json:"metadata"`
	}
	workloadKind, resource := cluster.Spec.managedWorkload()
	if err = s.Kube.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/"+resource+"/"+deploymentName, &deployment); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	d := deployment.Metadata
	if expectedUID != "" && (d.UID != expectedUID || d.ResourceVersion != expectedRV) {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("candidate changed")
	}
	owners := 0
	for _, owner := range d.OwnerReferences {
		if owner.Controller {
			owners++
			if owner.APIVersion != V1Alpha2APIVersion || owner.Kind != "RhizaCluster" || owner.Name != ref.Name || owner.UID != ref.UID {
				return V1Alpha2StatusSnapshot{}, fmt.Errorf("unexpected controller owner")
			}
		}
	}
	if deployment.APIVersion != "apps/v1" || deployment.Kind != workloadKind || d.Name != deploymentName || d.Namespace != ref.Namespace || !v1alpha2NonBlank.MatchString(d.UID) || utf8.RuneCountInString(d.UID) > 256 || !v1alpha2NonBlank.MatchString(d.ResourceVersion) || d.DeletionTimestamp != nil || owners != 1 || d.Labels["rhiza.mrchypark.dev/cluster-uid"] != ref.UID || d.Labels["rhiza.mrchypark.dev/generation"] != "0" {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("deployment identity or generation mismatch")
	}
	storageID := genesisStorageID(ref.UID)
	receipt := v1alpha2Genesis{ref.UID, logicalID, d.UID, storageID, genesisHash(ref, logicalID, d.UID, storageID)}
	if err := validateV1Alpha2ApplicationInitPlan(*plan, ref, receipt); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if plan.ApplicationProtocol != cluster.Spec.ApplicationProtocol {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("genesis application protocol markers disagree")
	}
	if err := validateV1Alpha2BootstrapPlan(ref, *plan, *bootstraps[0], int(*cluster.Spec.Replicas)); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	authority := map[string]any{"owner": map[string]any{"namespace": ref.Namespace, "name": ref.Name, "uid": ref.UID, "logicalID": logicalID}, "generation": 0, "binding": map[string]string{"deploymentUID": d.UID, "storageID": storageID}, "pendingWrite": false, "everApplicationReserved": false}
	status["genesis"], _ = json.Marshal(receipt)
	status["authority"], _ = json.Marshal(authority)
	status["applicationInit"], _ = json.Marshal(V1Alpha2ApplicationInitAssignment{Plan: *plan, State: "Unused"})
	status["bootstrapPlan"], _ = json.Marshal(bootstraps[0])
	statusRaw, _ := json.Marshal(status)
	obj["status"] = statusRaw
	if cluster.Spec.ApplicationProtocol != "" {
		if err := mixedComponentSize(obj["metadata"], 64<<10); err != nil {
			return V1Alpha2StatusSnapshot{}, err
		}
	}
	if err := validateManagedMixedProfile(obj); err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	var response map[string]json.RawMessage
	err = s.Kube.Put(ctx, p+"/status", obj, &response)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: %w", ErrV1Alpha2StatusConflict, err)
	}
	if err == nil {
		if snap, e := s.snapshot(ref, response); e == nil && snap.resourceVersion != rv && sameJSON(snap.object["status"], statusRaw) {
			return snap, nil
		}
	}
	var live map[string]json.RawMessage
	if s.Kube.Get(ctx, p, &live) == nil {
		if snap, e := s.snapshot(ref, live); e == nil && snap.resourceVersion != rv && sameJSON(snap.object["status"], statusRaw) {
			return snap, nil
		}
	}
	if err != nil {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: genesis update or readback could not establish the result: %w", ErrV1Alpha2StatusOutcomeUnknown, err)
	}
	return V1Alpha2StatusSnapshot{}, fmt.Errorf("%w: genesis update or readback could not establish the result", ErrV1Alpha2StatusOutcomeUnknown)
}
