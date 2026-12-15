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

// RecentCertifiedBytes returns a bounded copy only for an exact match in
// the contiguous, in-memory certified prefix. A miss is inconclusive.
func (c *Core) RecentCertifiedBytes(slot Slot, hash ValueHash, limit int) []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if slot > c.tip {
		return nil
	}
	d, ok := c.decided[slot]
	if !ok || d.Slot != slot || d.Hash != hash || len(d.Certificate) == 0 || len(d.Value) > limit {
		return nil
	}
	return append([]byte(nil), d.Value...)
}
