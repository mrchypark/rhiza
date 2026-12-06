//go:build rhiza_local_testhooks

package quepaxa

import "fmt"

// HARoleObservation is a local preference snapshot, not evidence of a write executor.
type HARoleObservation struct {
	NodeID        NodeID   `json:"node_id"`
	ConfigID      uint     `json:"config_id"`
	Tip           Slot     `json:"tip"`
	NextSlot      Slot     `json:"next_slot"`
	ProposerOrder []NodeID `json:"proposer_order"`
}

// ObserveHARole never substitutes a fallback for an unavailable agreed schedule.
func (c *Core) ObserveHARole() (HARoleObservation, error) {
	if c == nil {
		return HARoleObservation{}, fmt.Errorf("core unavailable")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.config == nil || c.nodeID == "" || c.tip == ^Slot(0) {
		return HARoleObservation{}, fmt.Errorf("core role observation unavailable")
	}
	next := c.tip + 1
	cluster := c.clusterForSlotLocked(next)
	if len(cluster.Members) == 0 {
		return HARoleObservation{}, fmt.Errorf("core membership unavailable")
	}
	order, err := c.leaderOrderLocked(next)
	if err != nil {
		return HARoleObservation{}, err
	}
	return HARoleObservation{NodeID: c.nodeID, ConfigID: cluster.ConfigID, Tip: c.tip, NextSlot: next, ProposerOrder: append([]NodeID(nil), order...)}, nil
}
