package quepaxa

import (
	"context"
	"time"
)

// Bound the extra wait for a silent preferred peer. Do not spend half a
// short caller budget on the hedge; in that case fan out immediately.
const readPeerHedge = time.Millisecond

type readPeerHint struct {
	configID uint
	id       NodeID
}

func (c *Core) readStandby(ctx context.Context, configID uint, members []Member) NodeID {
	h := c.readPeer.Load()
	if h == nil || h.configID != configID {
		return ""
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= 2*readPeerHedge {
		return ""
	}
	var standby NodeID
	var local, preferred bool
	for _, member := range members {
		switch member.ID {
		case c.nodeID:
			local = true
		case h.id:
			preferred = true
		default:
			standby = member.ID
		}
	}
	if !local || !preferred {
		return ""
	}
	return standby
}

func (c *Core) rememberReadPeer(configID uint, observed []readIndexResult) {
	// The maximum tip can be local. Prefer the first successful remote
	// participant, not the source of the maximum or a late losing RPC.
	for _, r := range observed {
		if r.id != c.nodeID && r.err == nil {
			if h := c.readPeer.Load(); h == nil || h.configID != configID || h.id != r.id {
				c.readPeer.Store(&readPeerHint{configID: configID, id: r.id})
			}
			return
		}
	}
}
