package quepaxa

// RuntimeProgress is one Core-local observation of its certified and highest
// known recorder prefix. It does not turn recorder state into a decision.
type RuntimeProgress struct {
	CertifiedTip            Slot
	RecorderTip             Slot
	RecorderHash            ValueHash
	RecorderHashPresent     bool
	RecorderHashIsCertified bool
	// SingleRecorderCandidate is only a scheduling hint: the sole pending
	// slot has one hash across all populated ISR references, not a decision.
	SingleRecorderCandidate bool
}

// RuntimeProgressSnapshot reads both tips under the same Core lock so callers
// can compare this Core's progress around observations owned by other layers.
func (c *Core) RuntimeProgressSnapshot() RuntimeProgress {
	c.mu.RLock()
	defer c.mu.RUnlock()
	progress := RuntimeProgress{CertifiedTip: c.tip, RecorderTip: c.highestKnownSlotLocked()}
	if progress.RecorderTip <= progress.CertifiedTip {
		return progress
	}
	decision, ok, err := c.loadDecidedLocked(progress.RecorderTip)
	if err == nil && ok {
		progress.RecorderHash = decision.Hash
		progress.RecorderHashPresent = true
		progress.RecorderHashIsCertified = true
		return progress
	}
	if recorder, ok := c.recorders[progress.RecorderTip]; ok {
		if proposal := maxProposal(recorder.FirstCurrent, recorder.AggregateCurrent, recorder.AggregatePrior); proposal != nil {
			progress.RecorderHash = proposal.Hash
			progress.RecorderHashPresent = true
			progress.SingleRecorderCandidate = err == nil && progress.RecorderTip == progress.CertifiedTip+1
			for _, ref := range []*Proposal{recorder.FirstCurrent, recorder.AggregateCurrent, recorder.AggregatePrior} {
				if ref != nil && ref.Hash != proposal.Hash {
					progress.SingleRecorderCandidate = false
				}
			}
		}
	}
	return progress
}

// RecorderCandidateValue bounds speculative work before copying a durable
// value. The bytes are a scheduling hint only, never evidence of a decision.
func (c *Core) RecorderCandidateValue(hash ValueHash, limit int) []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	value := c.values[hash]
	if !c.valueDurable[hash] || len(value) > limit {
		return nil
	}
	return append([]byte(nil), value...)
}

// HasRecentCertificate checks the contiguous hot prefix without copying a
// potentially unrelated winning value or reading cold storage. A miss is
// inconclusive and must fall back to normal recovery.
func (c *Core) HasRecentCertificate(slot Slot, hash ValueHash) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	d, ok := c.decided[slot]
	return ok && slot <= c.tip && d.Slot == slot && d.Hash == hash && len(d.Certificate) > 0
}
