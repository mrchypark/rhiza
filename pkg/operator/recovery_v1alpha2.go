package operator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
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
// endpoint using an authenticated nonce challenge. Calls for different
// voters may run concurrently; implementations must synchronize shared state.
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
	return assessV1Alpha2Quorum(ctx, store, ref, adminToken, policy, storeAvailable, now, suspectedSince, completed, probe, nil)
}

func assessV1Alpha2Quorum(ctx context.Context, store *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, adminToken string, policy AutoPolicy, storeAvailable bool, now, suspectedSince time.Time, completed []time.Time, probe V1Alpha2ProbeFunc, guard *guardIntent) (V1Alpha2QuorumHealth, error) {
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
	sourceClusterID, err := types.ManagedClusterID(ref.UID, generation)
	if err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	deploymentName, err := v1alpha2DeploymentName(ref.UID, generation)
	if err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	var genPods []object
	var listErr error
	if guard != nil {
		genPods, err = guard.verifiedProbePods(ctx, snapshot, bootstrap)
		if err != nil {
			return V1Alpha2QuorumHealth{}, err
		}
	} else {
		genPods, listErr = listV1Alpha2GenerationPods(ctx, store.Kube, ref.Namespace, ref.UID, deploymentName, generation)
	}
	podsByUID := make(map[string]object, len(genPods))
	for _, pod := range genPods {
		podsByUID[str(nested(pod, "metadata", "uid"))] = pod
	}
	type probeTarget struct {
		pod    object
		nodeID quepaxa.NodeID
	}
	targets := make([]probeTarget, 0, len(bootstrap.Members)+len(genPods))
	seenTargetPod := make(map[string]bool, len(genPods))
	if generation == 0 {
		for _, member := range bootstrap.Members {
			if pod, ok := podsByUID[member.PodUID]; ok {
				targets = append(targets, probeTarget{pod: pod, nodeID: member.Member.ID})
				seenTargetPod[member.PodUID] = true
			}
		}
	}
	for _, pod := range genPods {
		podUID := str(nested(pod, "metadata", "uid"))
		if podUID == "" || seenTargetPod[podUID] {
			continue
		}
		nodeID, idErr := types.ManagedNodeID(podUID)
		if idErr != nil {
			continue
		}
		targets = append(targets, probeTarget{pod: pod, nodeID: nodeID})
		seenTargetPod[podUID] = true
	}
	// Overlap the three voter deadlines without unbounded fan-out on a
	// larger Pod list. Each worker owns disjoint result slots. Join every
	// probe before deciding, even when a majority has already responded.
	results := make([]v1alpha2ProbeResult, len(targets))
	workers := min(3, len(targets))
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			for i := worker; i < len(targets); i += workers {
				target := targets[i]
				results[i].status, results[i].ok = probe(ctx, target.pod, sourceClusterID, target.nodeID, adminToken)
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return V1Alpha2QuorumHealth{}, err
	}
	var expectedRoster []types.NodeID
	var scale *guardScale
	if guard != nil {
		if writers, ok := guard.guardChecks.(*guardWriters); ok && (len(writers.source.Target.VoterIDs) != 0 || writers.source.scale != nil) {
			expectedRoster = guardExpectedVoterIDs(writers.source.Target)
			scale = writers.source.scale
		}
	}
	reachable, quorumReported, readOnlyNode := v1alpha2ProbeHealth(results, expectedRoster)
	voters := len(bootstrap.Members)
	if len(expectedRoster) != 0 {
		voters = len(expectedRoster)
	}
	if len(targets) > voters {
		voters = len(targets)
	}
	if scale != nil {
		// An enrollee is not an extra vote. Nor may two incompatible
		// configurations be pooled to manufacture a quorum.
		voters, reachable, quorumReported, readOnlyNode = scale.probeHealth(results, expectedRoster)
	}
	quorumVerified := quorumReported && voters > 0 && reachable >= voters/2+1
	if guard != nil && !quorumVerified {
		if err := guardLossEvidence(results); err != nil {
			return V1Alpha2QuorumHealth{}, err
		}
	}
	obs := AutoObservation{
		Known:          listErr == nil,
		Voters:         voters,
		Reachable:      reachable,
		QuorumVerified: quorumVerified,
		StoreAvailable: storeAvailable,
		Durability:     string(bootstrap.Durability),
	}
	decision, reason := DecideAutoRecovery(policy, obs, now, suspectedSince, completed)
	if scale != nil && !quorumVerified {
		for _, result := range results {
			if result.ok && result.status.Quorum {
				// Any authenticated ReadIndex success contradicts a failed
				// quorum. Re-sample after convergence, never count mixed votes.
				decision, reason = AutoBlocked, "live ReadIndex during replica transition"
				break
			}
		}
	}
	return V1Alpha2QuorumHealth{
		ClusterUID:        ref.UID,
		Generation:        generation,
		Decision:          decision,
		Reason:            reason,
		Voters:            voters,
		Reachable:         reachable,
		QuorumVerified:    quorumVerified,
		ReadOnlyAvailable: readOnlyNode || storeAvailable,
		WriteAllowed:      quorumVerified,
		Durability:        string(bootstrap.Durability),
	}, nil
}

type v1alpha2ProbeResult struct {
	status network.VoterRecoveryStatus
	ok     bool
}

// A signed successful ReadIndex from even one current Pod contradicts
// continuous quorum loss. Do not grant write admission based on it, but
// reset suspicion, including when the reported membership disagrees.
func guardLossEvidence(results []v1alpha2ProbeResult) error {
	for _, r := range results {
		if r.ok && r.status.Quorum {
			return fmt.Errorf("guard probe contradicts quorum loss")
		}
	}
	return nil
}

// v1alpha2ProbeHealth fails closed on mixed configuration or roster answers
// when the certified scaled roster requires membership-bearing probes. Legacy
// unscaled clusters leave expected nil and retain the historical aggregation.
func v1alpha2ProbeHealth(results []v1alpha2ProbeResult, expected []types.NodeID) (reachable int, quorumReported, readOnlyNode bool) {
	if len(expected) != 0 {
		expected = slices.Clone(expected)
		slices.Sort(expected)
	}
	var confirmedConfig uint64
	var confirmedMembers []network.VoterRecoveryMember
	for _, result := range results {
		if !result.ok {
			continue
		}
		if len(expected) != 0 {
			status := result.status
			if status.ConfigID == 0 || len(status.Members) != len(expected) {
				continue
			}
			members := slices.Clone(status.Members)
			slices.SortFunc(members, func(a, b network.VoterRecoveryMember) int {
				return strings.Compare(a.NodeID, b.NodeID)
			})
			valid := true
			for i, member := range members {
				if member.NodeID != string(expected[i]) || member.PeerURL == "" || i > 0 && members[i-1].NodeID == member.NodeID {
					valid = false
					break
				}
			}
			if !valid {
				continue
			}
			if confirmedConfig == 0 {
				confirmedConfig, confirmedMembers = status.ConfigID, members
			} else if confirmedConfig != status.ConfigID || !slices.Equal(confirmedMembers, members) {
				continue
			}
		}
		reachable++
		if result.status.Ready {
			readOnlyNode = true
		}
		if result.status.Quorum {
			quorumReported = true
		}
	}
	return reachable, quorumReported, readOnlyNode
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
		callCtx, cancel := context.WithTimeout(ctx, operatorTimeouts().ProbeTimeout)
		defer cancel()
		port := podRecoveryProbePort(pod)
		endpoint := "http://" + net.JoinHostPort(podIP, strconv.Itoa(port)) + "/recovery/probe?nonce=" + url.QueryEscape(challenge)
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
	ClusterUID      string
	Generation      int64
	SourceClusterID string
	DeploymentName  string
	BindingUID      string
	OperationID     string
	VoterMemberIDs  []string
	VoterPodUIDs    []string
	PhysicalBinding string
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
	ClusterUID                  string                      `json:"clusterUID"`
	ExpectedGeneration          int64                       `json:"expectedGeneration"`
	TargetGeneration            int64                       `json:"targetGeneration"`
	TargetVoterCount            int                         `json:"targetVoterCount"`
	Durability                  types.ObjectStoreDurability `json:"durability"`
	AcceptedUnpublishedTailLoss bool                        `json:"acceptedUnpublishedTailLoss"`
	VerifiedCutTip              uint64                      `json:"verifiedCutTip"`
	HeadHash                    [32]byte                    `json:"headHash"`
	PrefixHash                  [32]byte                    `json:"prefixHash"`
	CapturedHead                []byte                      `json:"-"`
	FenceHash                   string                      `json:"fenceHash"`
	ProofID                     string                      `json:"proofID"`
	TransitionDigest            string                      `json:"transitionDigest"`
	Admission                   V1Alpha2AdmissionSnapshot   `json:"-"`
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
	if store == nil || store.Kube == nil || bucket == nil || fencer == nil || strings.TrimSpace(operationID) == "" || !validNamespace(ref.Namespace) {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 recovery requires valid namespace, store, bucket, fencer, and operationID")
	}
	sqlPolicy, window, err := types.ManagedApplicationPolicy(protocol)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	// This transition cannot carry an index policy to the next generation.
	// Neither a bare protocol nor an archive without a checkpoint proves
	// the source was unindexed. Check before scaling, fencing or sealing.
	var graphProfile V1Alpha2RuntimeProfile
	if sqlPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		graphProfile, err = LoadV1Alpha2ClusterRuntimeProfile(ctx, store.Kube, ref)
		if err != nil || graphProfile.ApplicationProtocol != protocol {
			return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("whole-generation recovery requires a verified Graph runtime profile")
		}
		if len(graphProfile.Storage.LocalGraphNodePropertyIndexes) != 0 {
			return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("whole-generation recovery does not support indexed Graph; use GuardOnly recovery")
		}
	}
	admission, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if hasV1Alpha2Transition(admission.Transition()) {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 authority transition is already active")
	}
	if admission.SQLReservationsClosed() {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 authority repair is active")
	}
	if _, scaling, _ := admission.ReplicaStep(); scaling {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("v1alpha2 authority replica step is active")
	}
	bootstrap, err := admission.status.BootstrapPlan()
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if bootstrap.EvidenceFormat != "" && bootstrap.EvidenceFormat != protocol {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("recovery protocol %q differs from bootstrap evidence format %q", protocol, bootstrap.EvidenceFormat)
	}
	appliedVoterIDs, err := admission.AppliedVoterIDs()
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	targetVoterCount := len(appliedVoterIDs)
	if sqlPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		auth := admission.Authority()
		// Profile binding is independent of the certified quorum size; the
		// current applied roster below sets the target count, while bootstrap
		// membership remains the trusted archive-history genesis.
		_, installed, err := BuildV1Alpha2RuntimePlan(ref, auth.Owner.LogicalID, auth.Binding.DeploymentUID, graphProfile, nil)
		if err != nil || installed.PhysicalBinding != bootstrap.PhysicalBinding {
			return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("whole-generation Graph runtime profile differs from bootstrap binding")
		}
	}
	if targetVoterCount < 3 {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("whole-generation recovery requires target quorum >= 3 voters, got %d", targetVoterCount)
	}
	if bootstrap.Durability == types.ObjectStoreDurabilityAsync && !policy.AllowDataLoss {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("async durability whole-generation recovery requires explicit AllowDataLoss policy")
	}
	expectedGen := admission.Authority().Generation
	sourceClusterID, err := types.ManagedClusterID(ref.UID, expectedGen)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	deploymentName, err := v1alpha2DeploymentName(ref.UID, expectedGen)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	genPods, listErr := listV1Alpha2GenerationPods(ctx, store.Kube, ref.Namespace, ref.UID, deploymentName, expectedGen)
	if listErr != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("list active generation pods for fencing scope: %w", listErr)
	}
	seenPod := make(map[string]bool, len(bootstrap.Members)+len(genPods))
	seenMember := make(map[string]bool, len(bootstrap.Members)+len(genPods))
	memberIDs := make([]string, 0, len(bootstrap.Members)+len(genPods))
	podUIDs := make([]string, 0, len(bootstrap.Members)+len(genPods))
	addScopeMember := func(podUID, memberID string) {
		if podUID != "" && !seenPod[podUID] {
			seenPod[podUID] = true
			podUIDs = append(podUIDs, podUID)
		}
		if memberID != "" && !seenMember[memberID] {
			seenMember[memberID] = true
			memberIDs = append(memberIDs, memberID)
		}
	}
	for _, pod := range genPods {
		podUID := str(nested(pod, "metadata", "uid"))
		var memberID string
		if id, idErr := types.ManagedNodeID(podUID); idErr == nil {
			memberID = string(id)
		}
		addScopeMember(podUID, memberID)
	}
	if expectedGen == 0 {
		for _, m := range bootstrap.Members {
			addScopeMember(m.PodUID, string(m.Member.ID))
		}
	}
	scope := V1Alpha2FenceScope{
		ClusterUID:      ref.UID,
		Generation:      expectedGen,
		SourceClusterID: string(sourceClusterID),
		DeploymentName:  deploymentName,
		BindingUID:      ref.UID,
		OperationID:     operationID,
		VoterMemberIDs:  memberIDs,
		VoterPodUIDs:    podUIDs,
		PhysicalBinding: bootstrap.PhysicalBinding,
	}
	expectedRequestHash := hashJSON(scope)
	if err := scaleV1Alpha2DeploymentZero(ctx, store.Kube, ref.Namespace, deploymentName); err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	proof, err := fencer.FenceGeneration(ctx, scope)
	if err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, err
	}
	if proof == nil || !proof.ProcessesTerminated || !proof.RecreationBlocked || !proof.StorageQuiesced ||
		proof.OperationID != operationID || proof.SourceClusterID != string(sourceClusterID) ||
		proof.BindingUID != scope.BindingUID || proof.RequestHash != expectedRequestHash || proof.ProofID == "" {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("incomplete or mismatched independent fencing proof for whole-generation recovery")
	}
	if err := recovery.Seal(ctx, bucket, prefix, operationID); err != nil {
		return V1Alpha2WholeGenerationRecoveryPlan{}, fmt.Errorf("seal source archive: %w", err)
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
		"targetVoterCount":            targetVoterCount,
		"sourceClusterID":             string(sourceClusterID),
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
		TargetVoterCount:            targetVoterCount,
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
	if !validNamespace(namespace) || deploymentName == "" {
		return fmt.Errorf("invalid namespace or deployment name for scale")
	}
	scalePath := "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + url.PathEscape(deploymentName) + "/scale"
	var scale map[string]json.RawMessage
	if err := kube.Get(ctx, scalePath, &scale); err != nil {
		return fmt.Errorf("read generation deployment scale: %w", err)
	}
	var scaleMeta struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"metadata"`
	}
	rawScale, _ := json.Marshal(scale)
	if json.Unmarshal(rawScale, &scaleMeta) != nil || scaleMeta.Kind != "Scale" || scaleMeta.Metadata.Name != deploymentName || (scaleMeta.Metadata.Namespace != "" && scaleMeta.Metadata.Namespace != namespace) {
		return fmt.Errorf("unexpected deployment scale identity")
	}
	scale["spec"] = json.RawMessage(`{"replicas":0}`)
	var written struct {
		Spec struct {
			Replicas *int32 `json:"replicas"`
		} `json:"spec"`
	}
	if err := kube.Put(ctx, scalePath, scale, &written); err != nil {
		return fmt.Errorf("scale generation deployment to zero: %w", err)
	}
	if written.Spec.Replicas == nil || *written.Spec.Replicas != 0 {
		return fmt.Errorf("deployment scale readback did not confirm replicas=0")
	}
	return nil
}

func listV1Alpha2GenerationPods(ctx context.Context, kube *Kubernetes, namespace, clusterUID, deploymentName string, generation int64) ([]object, error) {
	if !validNamespace(namespace) {
		return nil, fmt.Errorf("invalid namespace")
	}
	var pods []object
	token := ""
	seenTokens := map[string]bool{}
	genStr := strconv.FormatInt(generation, 10)
	base := "/api/v1/namespaces/" + namespace + "/pods?labelSelector=" + url.QueryEscape("rhiza.mrchypark.dev/cluster-uid="+clusterUID)
	for {
		path := base
		if token != "" {
			path += "&continue=" + url.QueryEscape(token)
		}
		var page struct {
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []object `json:"items"`
		}
		if err := kube.Get(ctx, path, &page); err != nil {
			return nil, err
		}
		for _, pod := range page.Items {
			depLabel := str(nested(pod, "metadata", "labels", "rhiza.mrchypark.dev/deployment"))
			genLabel := str(nested(pod, "metadata", "labels", "rhiza.mrchypark.dev/generation"))
			if depLabel != deploymentName && (depLabel != "" || genLabel != genStr) {
				continue
			}
			pods = append(pods, pod)
		}
		token = page.Metadata.Continue
		if token == "" {
			break
		}
		if seenTokens[token] {
			return nil, fmt.Errorf("repeated pod list continuation token")
		}
		seenTokens[token] = true
	}
	return pods, nil
}

func podRecoveryProbePort(pod object) int {
	spec, ok := pod["spec"].(map[string]any)
	if !ok {
		return 8080
	}
	containers, ok := spec["containers"].([]any)
	if !ok || len(containers) == 0 {
		return 8080
	}
	first, ok := containers[0].(map[string]any)
	if !ok {
		return 8080
	}
	ports, ok := first["ports"].([]any)
	if !ok {
		return 8080
	}
	for _, raw := range ports {
		p, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name, _ := p["name"].(string)
		if name == "http" || name == "" {
			switch v := p["containerPort"].(type) {
			case float64:
				if v >= 1 && v <= 65535 {
					return int(v)
				}
			case int:
				if v >= 1 && v <= 65535 {
					return v
				}
			}
		}
	}
	return 8080
}
