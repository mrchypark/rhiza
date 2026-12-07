package operator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

// V1Alpha2QuorumHealth summarizes a ReadIndex-backed quorum probe across the
// active generation's voter pods. Writes remain blocked when QuorumVerified is
// false; local reads or ReadOnlyView remain available when ReadOnlyAvailable is
// true. Single-voter emergency writes are never enabled.
type V1Alpha2QuorumHealth struct {
	ClusterUID        string       `json:"clusterUID"`
	Generation        int64        `json:"generation"`
	Decision          AutoDecision `json:"decision"`
	Reason            string       `json:"reason"`
	Voters            int          `json:"voters"`
	Reachable         int          `json:"reachable"`
	QuorumVerified    bool         `json:"quorumVerified"`
	ReadOnlyAvailable bool         `json:"readOnlyAvailable"`
	WriteAllowed      bool         `json:"writeAllowed"`
	Durability        string       `json:"durability"`
}

// V1Alpha2ProbeFunc checks one voter pod's ReadIndex-backed /recovery/probe
// endpoint using an authenticated nonce challenge.
type V1Alpha2ProbeFunc func(ctx context.Context, pod object, clusterID types.ClusterID, nodeID quepaxa.NodeID, adminToken string) (network.VoterRecoveryStatus, bool)

// AssessV1Alpha2Quorum evaluates quorum health for the active v1alpha2
// generation using genuine ReadIndex-backed /recovery/probe responses rather
// than Pod readiness or timeouts alone.
func AssessV1Alpha2Quorum(
	ctx context.Context,
	store *V1Alpha2StatusStore,
	ref V1Alpha2ClusterRef,
	adminToken string,
	policy AutoPolicy,
	storeAvailable bool,
	now time.Time,
	suspectedSince time.Time,
	completed []time.Time,
	probe V1Alpha2ProbeFunc,
) (V1Alpha2QuorumHealth, error) {
	if store == nil || store.Kube == nil {
		return V1Alpha2QuorumHealth{}, fmt.Errorf("v1alpha2 status store is required")
	}
	snapshot, err := store.Load(ctx, ref)
	if err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	bootstrap, err := snapshot.BootstrapPlan()
	if err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	if probe == nil {
		probe = defaultV1Alpha2RecoveryProbe(http.DefaultClient)
	}
	generation := snapshot.Authority().Generation
	deploymentName, err := v1alpha2DeploymentName(ref.UID, generation)
	if err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	var podList struct {
		Items []object `json:"items"`
	}
	listErr := store.Kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods?labelSelector="+url.QueryEscape("rhiza.mrchypark.dev/cluster-uid="+ref.UID), &podList)
	podsByUID := make(map[string]object, len(podList.Items))
	if listErr == nil {
		for _, pod := range podList.Items {
			podsByUID[str(nested(pod, "metadata", "uid"))] = pod
		}
	}
	reachable := 0
	quorumVerified := false
	readOnlyNode := false
	for _, member := range bootstrap.Members {
		pod, ok := podsByUID[member.PodUID]
		if !ok {
			continue
		}
		if str(nested(pod, "metadata", "labels", "rhiza.mrchypark.dev/deployment")) != "" &&
			str(nested(pod, "metadata", "labels", "rhiza.mrchypark.dev/deployment")) != deploymentName {
			continue
		}
		status, ok := probe(ctx, pod, bootstrap.ClusterID, member.Member.ID, adminToken)
		if !ok {
			continue
		}
		reachable++
		if status.Ready {
			readOnlyNode = true
		}
		if status.Quorum {
			quorumVerified = true
		}
	}
	obs := AutoObservation{
		Known:          listErr == nil,
		Voters:         len(bootstrap.Members),
		Reachable:      reachable,
		QuorumVerified: quorumVerified,
		StoreAvailable: storeAvailable,
		Durability:     string(bootstrap.Durability),
	}
	decision, reason := DecideAutoRecovery(policy, obs, now, suspectedSince, completed)
	return V1Alpha2QuorumHealth{
		ClusterUID:        ref.UID,
		Generation:        generation,
		Decision:          decision,
		Reason:            reason,
		Voters:            len(bootstrap.Members),
		Reachable:         reachable,
		QuorumVerified:    quorumVerified,
		ReadOnlyAvailable: readOnlyNode || storeAvailable,
		WriteAllowed:      quorumVerified,
		Durability:        string(bootstrap.Durability),
	}, nil
}

func defaultV1Alpha2RecoveryProbe(client *http.Client) V1Alpha2ProbeFunc {
	return func(ctx context.Context, pod object, clusterID types.ClusterID, nodeID quepaxa.NodeID, adminToken string) (network.VoterRecoveryStatus, bool) {
		if adminToken == "" {
			return network.VoterRecoveryStatus{}, false
		}
		podIP := str(nested(pod, "status", "podIP"))
		if podIP == "" {
			return network.VoterRecoveryStatus{}, false
		}
		var nonce [32]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return network.VoterRecoveryStatus{}, false
		}
		challenge := hex.EncodeToString(nonce[:])
		callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		endpoint := fmt.Sprintf("http://%s:8080/recovery/probe?nonce=%s", podIP, challenge)
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet, endpoint, nil)
		if err != nil {
			return network.VoterRecoveryStatus{}, false
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		resp, err := client.Do(req)
		if err != nil {
			return network.VoterRecoveryStatus{}, false
		}
		defer resp.Body.Close()
		var probe network.RecoveryProbe
		if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&probe) != nil {
			return network.VoterRecoveryStatus{}, false
		}
		if !network.VerifyRecoveryProbe(probe, challenge, adminToken) || probe.Status.ClusterID != string(clusterID) || probe.Status.NodeID != string(nodeID) {
			return network.VoterRecoveryStatus{}, false
		}
		return probe.Status, true
	}
}

// V1Alpha2FenceScope identifies the complete old-generation runtime scope that
// must be fenced before activating a replacement quorum generation. No
// DaemonSet is assumed or required.
type V1Alpha2FenceScope struct {
	ClusterUID       string
	Generation       int64
	SourceClusterID  string
	DeploymentName   string
	BindingUID       string
	OperationID      string
	VoterMemberIDs   []string
	VoterPodUIDs     []string
	PhysicalBinding  string
}

// V1Alpha2GenerationFencer establishes independent fencing evidence (such as
// self-drain plus storage/authority barriers) for the complete old runtime scope.
type V1Alpha2GenerationFencer interface {
	FenceGeneration(ctx context.Context, scope V1Alpha2FenceScope) (*FenceProof, error)
}

// V1Alpha2WholeGenerationRecoveryPlan captures the verified read-only cut,
// independent fencing proof, and reserved authority.transition for activating
// generation+1 with a full quorum (never a single-voter emergency writer).
type V1Alpha2WholeGenerationRecoveryPlan struct {
	ClusterUID                  string                        `json:"clusterUID"`
	ExpectedGeneration          int64                         `json:"expectedGeneration"`
	TargetGeneration            int64                         `json:"targetGeneration"`
	TargetVoterCount            int                           `json:"targetVoterCount"`
	Durability                  types.ObjectStoreDurability   `json:"durability"`
	AcceptedUnpublishedTailLoss bool                          `json:"acceptedUnpublishedTailLoss"`
	VerifiedCutTip              uint64                        `json:"verifiedCutTip"`
	HeadHash                    [32]byte                      `json:"headHash"`
	PrefixHash                  [32]byte                      `json:"prefixHash"`
	CapturedHead                []byte                        `json:"-"`
	FenceHash                   string                        `json:"fenceHash"`
	ProofID                     string                        `json:"proofID"`
	TransitionDigest            string                        `json:"transitionDigest"`
	Admission                   V1Alpha2AdmissionSnapshot     `json:"-"`
}

// PrepareV1Alpha2WholeGenerationRecovery executes stop-all fencing (scaling the
// old generation Deployment to 0 and requiring an independent FenceProof),
// verifies the durable object-store cut in read-only mode, and reserves
// authority.transition without clearing pending application state.
func PrepareV1Alpha2WholeGenerationRecovery(
	ctx context.Context,
	store *V1Alpha2StatusStore,
	ref V1Alpha2ClusterRef,
	operationID string,
	policy AutoPolicy,
	bucket objstore.Bucket,
	prefix string,
	protocol string,
	fencer V1Alpha2GenerationFencer,
) (V1Alpha2WholeGenerationRecoveryPlan, error) {
	if store == nil || store.Kube == nil || bucket == nil || fencer == nil || strings.TrimSpace(operationID) == "" {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 recovery requires store, bucket, fencer, and operationID")
	}
	admission, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if hasV1Alpha2Transition(admission.Transition()) {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 authority transition is already active")
	}
	bootstrap, err := admission.status.BootstrapPlan()
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if len(bootstrap.Members) < 3 {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("whole-generation recovery requires target quorum >= 3 voters, got %d", len(bootstrap.Members))
	}
	if bootstrap.Durability == types.ObjectStoreDurabilityAsync && !policy.AllowDataLoss {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("async durability whole-generation recovery requires explicit AllowDataLoss policy")
	}
	expectedGen := admission.Authority().Generation
	deploymentName, err := v1alpha2DeploymentName(ref.UID, expectedGen)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if err := scaleV1Alpha2DeploymentZero(ctx, store.Kube, ref.Namespace, deploymentName); err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	memberIDs := make([]string, 0, len(bootstrap.Members))
	podUIDs := make([]string, 0, len(bootstrap.Members))
	for _, m := range bootstrap.Members {
		memberIDs = append(memberIDs, string(m.Member.ID))
		podUIDs = append(podUIDs, m.PodUID)
	}
	scope := V1Alpha2FenceScope{
		ClusterUID:      ref.UID,
		Generation:      expectedGen,
		SourceClusterID: string(bootstrap.ClusterID),
		DeploymentName:  deploymentName,
		BindingUID:      ref.UID,
		OperationID:     operationID,
		VoterMemberIDs:  memberIDs,
		VoterPodUIDs:    podUIDs,
		PhysicalBinding: bootstrap.PhysicalBinding,
	}
	proof, err := fencer.FenceGeneration(ctx, scope)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if proof == nil || !proof.ProcessesTerminated || !proof.RecreationBlocked || !proof.StorageQuiesced || proof.OperationID != operationID || proof.SourceClusterID != string(bootstrap.ClusterID) || proof.ProofID == "" || proof.RequestHash == "" {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("incomplete independent fencing proof for whole-generation recovery")
	}
	sqlPolicy, window, err := types.ManagedApplicationPolicy(protocol)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	quepaxaMembers := make([]quepaxa.Member, 0, len(bootstrap.Members))
	for _, m := range bootstrap.Members {
		quepaxaMembers = append(quepaxaMembers, m.Member)
	}
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(
		ctx, bucket, prefix, 1,
		quepaxa.Cluster{ConfigID: 1, Members: quepaxaMembers},
		sqlPolicy, window, protocol, bootstrap.Reconfiguration,
	)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("verify read-only recovery view: %w", err)
	}
	capturedHead := view.CapturedHead()
	headHash := sha256.Sum256(capturedHead)
	prefixHash := view.PrefixHash()
	fenceDigest := hashJSON(proof)
	transitionPayload := map[string]any{
		"operationID":                 operationID,
		"expectedGeneration":          expectedGen,
		"targetGeneration":            expectedGen + 1,
		"targetVoterCount":            len(bootstrap.Members),
		"sourceClusterID":             string(bootstrap.ClusterID),
		"durability":                  bootstrap.Durability,
		"acceptedUnpublishedTailLoss": bootstrap.Durability == types.ObjectStoreDurabilityAsync,
		"verifiedCutTip":              uint64(view.Tip()),
		"headHash":                    hex.EncodeToString(headHash[:]),
		"prefixHash":                  hex.EncodeToString(prefixHash[:]),
		"fenceHash":                   fenceDigest,
		"proofID":                     proof.ProofID,
	}
	transitionRaw, err := json.Marshal(transitionPayload)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	transitionDigest := sha256.Sum256(transitionRaw)
	updated, obs, err := updateV1Alpha2Admission(ctx, store, admission, func(auth map[string]json.RawMessage) {
		auth["transition"] = transitionRaw
	})
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if obs != V1Alpha2CASApplied {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 transition reservation outcome %s requires verification", obs)
	}
	return V1Alpha2WholeGenerationRecoveryPlan{
		ClusterUID:                  ref.UID,
		ExpectedGeneration:          expectedGen,
		TargetGeneration:            expectedGen + 1,
		TargetVoterCount:            len(bootstrap.Members),
		Durability:                  bootstrap.Durability,
		AcceptedUnpublishedTailLoss: bootstrap.Durability == types.ObjectStoreDurabilityAsync,
		VerifiedCutTip:              uint64(view.Tip()),
		HeadHash:                    headHash,
		PrefixHash:                  prefixHash,
		CapturedHead:                capturedHead,
		FenceHash:                   fenceDigest,
		ProofID:                     proof.ProofID,
		TransitionDigest:            hex.EncodeToString(transitionDigest[:]),
		Admission:                   updated,
	}, nil
}

func v1alpha2DeploymentName(clusterUID string, generation int64) (string, error) {
	if generation == 0 {
		return V1Alpha2GenesisDeploymentName(clusterUID)
	}
	if clusterUID == "" || generation < 0 {
		return "", fmt.Errorf("invalid v1alpha2 cluster UID or generation")
	}
	return fmt.Sprintf("rhiza-%s-g%d", clusterUID, generation), nil
}

func scaleV1Alpha2DeploymentZero(ctx context.Context, kube *Kubernetes, namespace, deploymentName string) error {
	scalePath := "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + deploymentName + "/scale"
	var scale map[string]json.RawMessage
	if err := kube.Get(ctx, scalePath, &scale); err != nil {
		return fmt.Errorf("read generation deployment scale: %w", err)
	}
	scale["spec"] = json.RawMessage(`{"replicas":0}`)
	if err := kube.Put(ctx, scalePath, scale, nil); err != nil {
		return fmt.Errorf("scale generation deployment to zero: %w", err)
	}
	return nil
}
