package node

import (
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestAsyncArchiveHintOnlyAfterPositiveStagger(t *testing.T) {
	for _, tc := range []struct {
		name string
		cut  quepaxa.Slot
		wait time.Duration
		want quepaxa.Slot
	}{
		{"waited", 7, time.Millisecond, 7},
		{"leader", 7, 0, 0},
		{"late", 7, -time.Millisecond, 0},
		{"idle", 0, time.Millisecond, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := &Node{config: &types.ExecutionConfig{Members: make([]types.NodeConfig, 3), ObjStoreDurability: types.ObjectStoreDurabilityAsync}}
			if got := n.asyncArchiveHint(tc.cut, tc.wait); got != tc.want {
				t.Fatalf("hint=%d want=%d", got, tc.want)
			}
		})
	}
}

func TestAsyncArchiveHintRequiresFixedDirectHA(t *testing.T) {
	cfg := types.ExecutionConfig{Members: make([]types.NodeConfig, 3), ObjStoreDurability: types.ObjectStoreDurabilityAsync}
	for _, tc := range []struct {
		name string
		set  func(*Node)
	}{
		{"managed", func(n *Node) { n.managedStartup = &ManagedStartupConfig{} }},
		{"local", func(n *Node) { n.config.Local = true }},
		{"dynamic", func(n *Node) { n.config.EnableReconfiguration = true }},
		{"single", func(n *Node) { n.config.Members = n.config.Members[:1] }},
		{"before-ack", func(n *Node) { n.config.ObjStoreDurability = types.ObjectStoreDurabilityBeforeAck }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := cfg
			n := &Node{config: &config}
			tc.set(n)
			if got := n.asyncArchiveHint(7, time.Millisecond); got != 0 {
				t.Fatalf("unexpected hint %d", got)
			}
		})
	}
}
