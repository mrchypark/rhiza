package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// guardScale is a snapshot of possible source configurations, not permission
// to elect either one. Only certified replay through the seal decides that.
type guardScale struct {
	step   V1Alpha2ReplicaStep
	next   []opcontract.NodeID
	digest string
}

// guardRepairPreemption is a snapshot of an in-flight 1-Pod replacement
// (Closed repair without a replicaStep). It lets automatic DR probe all legal
// intermediate/final configurations so a healthy replacement never triggers DR,
// while genuine quorum loss can preempt and seal safely.
type guardRepairPreemption struct {
	configID        uint64
	sequence        V1Alpha2RepairSequence
	replacementUID  string
	replacementNode opcontract.NodeID
	mid             []opcontract.NodeID
	final           []opcontract.NodeID
	digest          string
}

func guardScaleState(s V1Alpha2StatusSnapshot) (*guardScale, error) {
	if s.replicaStep == nil {
		return nil, nil
	}
	step := *s.replicaStep
	ids, err := s.AppliedVoterIDs()
	if err != nil || !validGuardVoterIDs(ids) || len(ids) != int(step.From) {
		return nil, fmt.Errorf("guard scale source differs from applied voter roster")
	}
	scale := &guardScale{step: step, digest: hashJSON([]any{ids, step, s.replicaCheck, s.repair})}
	if r := s.repair; r != nil && (r.State == "Closed" || r.Plan.Generation == step.Generation) {
		if replicaStepClosedRepairMatches(step, *r, s.Authority()) || replicaStepTerminalMatches(step, *r, s.Authority()) {
			expected := slices.Clone(ids)
			if step.To > step.From {
				expected = append(expected, r.Plan.Replacement.NodeID)
				slices.Sort(expected)
			} else {
				expected = slices.DeleteFunc(expected, func(id opcontract.NodeID) bool { return id == r.Plan.OldNodeID })
			}
			if !validGuardVoterIDs(expected) || !slices.Equal(expected, r.Plan.FinalVoterIDs) {
				return nil, fmt.Errorf("guard scale repair does not identify the exact one-voter change")
			}
			scale.next = expected
		} else if r.State == "Closed" || r.Completion == nil || r.Completion.ConfigID != step.ConfigID {
			return nil, fmt.Errorf("guard scale repair does not match its step or predecessor")
		}
	}
	return scale, nil
}

func (scale *guardScale) enrolledLearner(applied []opcontract.NodeID) (opcontract.NodeID, bool) {
	if scale == nil || scale.step.To <= scale.step.From || len(scale.next) != len(applied)+1 {
		return "", false
	}
	var learner opcontract.NodeID
	for _, id := range scale.next {
		if slices.Contains(applied, id) {
			continue
		}
		if learner != "" {
			return "", false
		}
		learner = id
	}
	return learner, learner != ""
}

func (scale *guardScale) matches(s V1Alpha2StatusSnapshot) bool {
	live, err := guardScaleState(s)
	return err == nil && (live == nil && scale == nil || live != nil && scale != nil && live.digest == scale.digest)
}

func (stage guardStage) matchesDeployment(certified int, deployment int64) bool {
	return guardWriterDeploymentMatches(stage.Spec.Replicas, certified, deployment) ||
		stage.scale != nil && guardWriterSpecReplicasValid(stage.Spec.Replicas) && int(stage.scale.step.From) == certified && int64(stage.scale.step.To) == deployment
}

func (scale *guardScale) probeHealth(results []v1alpha2ProbeResult, applied []opcontract.NodeID) (int, int, bool, bool) {
	for i, ids := range [][]opcontract.NodeID{applied, scale.next} {
		if len(ids) == 0 {
			continue
		}
		var responses []v1alpha2ProbeResult
		for _, res := range results {
			if res.ok && res.status.ConfigID == scale.step.ConfigID+uint64(i) && slices.Contains(ids, opcontract.NodeID(res.status.NodeID)) {
				responses = append(responses, res)
			}
		}
		n, quorum, ready := v1alpha2ProbeHealth(responses, ids)
		if quorum && n > len(ids)/2 {
			return len(ids), n, true, ready
		}
	}
	return len(applied), 0, false, false
}

func guardRepairPreemptionState(s V1Alpha2StatusSnapshot) (*guardRepairPreemption, error) {
	if s.replicaStep != nil || s.repair == nil || s.repair.State != "Closed" {
		return nil, nil
	}
	r := s.repair
	seq := repairSequence(r.Plan)
	if seq != V1Alpha2RepairAddThenRemove && seq != V1Alpha2RepairRemoveThenAdd {
		return nil, fmt.Errorf("closed repair blocks guarded recovery without an approved scale step")
	}
	ids, err := s.AppliedVoterIDs()
	if err != nil || !validGuardVoterIDs(ids) {
		return nil, fmt.Errorf("guard repair source differs from applied voter roster")
	}
	if r.Plan.Replacement.PodUID == "" || !validRepairText(string(r.Plan.Replacement.NodeID), 256) || !slices.Contains(ids, r.Plan.OldNodeID) || slices.Contains(ids, r.Plan.Replacement.NodeID) {
		return nil, fmt.Errorf("guard closed repair does not identify a valid one-voter replacement")
	}
	var mid []opcontract.NodeID
	if seq == V1Alpha2RepairAddThenRemove {
		mid = append(slices.Clone(ids), r.Plan.Replacement.NodeID)
		slices.Sort(mid)
		if !validGuardVoterIDs(mid) {
			return nil, fmt.Errorf("guard closed repair intermediate roster is invalid")
		}
	} else {
		mid = slices.DeleteFunc(slices.Clone(ids), func(id opcontract.NodeID) bool { return id == r.Plan.OldNodeID })
		if len(mid) < 2 {
			return nil, fmt.Errorf("guard closed repair intermediate roster is invalid")
		}
	}
	final := slices.DeleteFunc(slices.Clone(ids), func(id opcontract.NodeID) bool { return id == r.Plan.OldNodeID })
	final = append(final, r.Plan.Replacement.NodeID)
	slices.Sort(final)
	if !validGuardVoterIDs(final) || !slices.Equal(final, r.Plan.FinalVoterIDs) {
		return nil, fmt.Errorf("guard closed repair does not identify the exact one-voter replacement")
	}
	return &guardRepairPreemption{
		configID:        r.Plan.ExpectedConfigID,
		sequence:        seq,
		replacementUID:  r.Plan.Replacement.PodUID,
		replacementNode: r.Plan.Replacement.NodeID,
		mid:             mid,
		final:           final,
		digest:          hashJSON([]any{ids, r}),
	}, nil
}

func (rp *guardRepairPreemption) matches(s V1Alpha2StatusSnapshot) bool {
	live, err := guardRepairPreemptionState(s)
	return err == nil && (live == nil && rp == nil || live != nil && rp != nil && live.digest == rp.digest)
}

func (rp *guardRepairPreemption) probeHealth(results []v1alpha2ProbeResult, applied []opcontract.NodeID) (int, int, bool, bool) {
	for i, ids := range [][]opcontract.NodeID{applied, rp.mid, rp.final} {
		if len(ids) == 0 {
			continue
		}
		var responses []v1alpha2ProbeResult
		for _, res := range results {
			if res.ok && res.status.ConfigID == rp.configID+uint64(i) && slices.Contains(ids, opcontract.NodeID(res.status.NodeID)) {
				responses = append(responses, res)
			}
		}
		n, quorum, ready := v1alpha2ProbeHealth(responses, ids)
		if quorum && n > len(ids)/2 {
			return len(ids), n, true, ready
		}
	}
	return len(applied), 0, false, false
}

func (r beforeAckSealRequest) verifyMembership(current, frozen quepaxa.Cluster) error {
	applied := r.SourceVoterIDs
	if len(applied) == 0 {
		applied = guardBootstrapVoterIDs(r.SourceBootstrap)
	}
	ids := func(c quepaxa.Cluster) []opcontract.NodeID {
		out := make([]opcontract.NodeID, len(c.Members))
		for i, m := range c.Members {
			out[i] = opcontract.NodeID(m.ID)
		}
		slices.Sort(out)
		return out
	}
	// During a certified freeze the old configuration is still current.
	// Never promote a learner just because the Deployment already grew.
	old := current.ConfigID != 0 && slices.Equal(ids(current), applied)
	valid := old && frozen.ConfigID == 0
	if scale := r.scale; scale != nil {
		before := old && uint64(current.ConfigID) == scale.step.ConfigID
		next := func(c quepaxa.Cluster) bool {
			return len(scale.next) != 0 && uint64(c.ConfigID) == scale.step.ConfigID+1 && slices.Equal(ids(c), scale.next)
		}
		valid = before && (frozen.ConfigID == 0 || next(frozen)) || next(current) && frozen.ConfigID == 0
	} else if rp := r.repairPreemption; rp != nil {
		matches := func(c quepaxa.Cluster, wantCfg uint64, wantIDs []opcontract.NodeID) bool {
			return len(wantIDs) != 0 && uint64(c.ConfigID) == wantCfg && slices.Equal(ids(c), wantIDs)
		}
		c0 := old && uint64(current.ConfigID) == rp.configID
		c1 := func(c quepaxa.Cluster) bool { return matches(c, rp.configID+1, rp.mid) }
		c2 := func(c quepaxa.Cluster) bool { return matches(c, rp.configID+2, rp.final) }
		valid = c0 && (frozen.ConfigID == 0 || c1(frozen)) ||
			c1(current) && (frozen.ConfigID == 0 || c2(frozen)) ||
			c2(current) && frozen.ConfigID == 0
	}
	if !valid {
		return fmt.Errorf("certified archive membership at config %d (frozen %d) does not match applied roster or reserved replica repair; inspect membership history", current.ConfigID, frozen.ConfigID)
	}
	for _, c := range []quepaxa.Cluster{current, frozen} {
		for _, m := range c.Members {
			for _, t := range r.TargetBootstrap.Members {
				if m.ID == t.Member.ID || m.PublicKey == t.Member.PublicKey {
					return fmt.Errorf("replacement reuses certified source voter identity")
				}
			}
		}
	}
	return nil
}

// fenceGuardScale advances the workload revision *before* the source status
// CAS. Any in-flight /scale still carries the old workload resourceVersion.
// Any reapproval for the new revision must first win a status CAS, which
// invalidates our reservation attempt. Neither write authorizes a seal alone.
func fenceGuardScale(ctx context.Context, k *Kubernetes, s V1Alpha2StatusSnapshot) error {
	name, err := V1Alpha2GenesisDeploymentName(s.ref.UID)
	if err != nil {
		return err
	}
	path := "/apis/apps/v1/namespaces/" + s.ref.Namespace + "/deployments/" + name
	var dep object
	if err := k.Get(ctx, path, &dep); err != nil {
		return err
	}
	uid := s.Authority().Binding.DeploymentUID
	meta := asObject(dep["metadata"])
	rv := str(meta["resourceVersion"])
	if rv == "" || uid == "" || meta["uid"] != uid || meta["name"] != name || meta["namespace"] != s.ref.Namespace || !guardOwner(dep, "RhizaCluster", s.ref.UID) {
		return fmt.Errorf("guard scale fence requires the exact source Deployment")
	}
	const key = "rhiza.mrchypark.dev/scale-fence"
	annotations := asObject(meta["annotations"])
	if annotations == nil {
		annotations = object{}
		meta["annotations"] = annotations
	}
	annotations[key] = rv
	var written object
	if err := k.Put(ctx, path, dep, &written); err != nil {
		return fmt.Errorf("revoke stale scale approvals: %w", err)
	}
	next := str(nested(written, "metadata", "resourceVersion"))
	if next == "" || next == rv || nested(written, "metadata", "uid") != uid || nested(written, "metadata", "annotations", key) != rv {
		return fmt.Errorf("source Deployment scale fence was not confirmed")
	}
	return nil
}

func matchesScaleReservation(s V1Alpha2StatusSnapshot, transition json.RawMessage) bool {
	var record struct{ ScalePreemption, OperationID, ServiceUID, TargetClusterUID string }
	scale, err := guardScaleState(s)
	return err == nil && scale != nil && json.Unmarshal(transition, &record) == nil && record.ScalePreemption == scale.digest &&
		record.OperationID != "" && record.ServiceUID != "" && record.TargetClusterUID != ""
}

func matchesRepairPreemptionReservation(s V1Alpha2StatusSnapshot, transition json.RawMessage) bool {
	var record struct{ RepairPreemption, OperationID, ServiceUID, TargetClusterUID string }
	rp, err := guardRepairPreemptionState(s)
	return err == nil && rp != nil && json.Unmarshal(transition, &record) == nil && record.RepairPreemption == rp.digest &&
		record.OperationID != "" && record.ServiceUID != "" && record.TargetClusterUID != ""
}
