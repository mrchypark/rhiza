package managedsql

import (
	"context"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
)

// EmbeddedGuardFixture exposes only the existing Pod-status fixture and QUIC
// reservations to the external test. A nonempty endpoint bypasses sqlWireStore.
func EmbeddedGuardFixture(t *testing.T, endpoint, identity string, durability types.ObjectStoreDurability) (Config, string, func(context.Context, [32]byte) []*Host) {
	t.Helper()
	if endpoint == "" {
		t.Fatal("isolated S3 endpoint required")
	}
	configs, f := sqlClusterWithIdentity(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, durability, false,
		func(f *sqlStatusFixture, id types.NodeID, _ int) string { return f.reservePeer(t, id) }, identity, endpoint)
	return configs[0], f.source.finalPrefix, func(ctx context.Context, pin [32]byte) []*Host {
		t.Helper()
		var hosts []*Host
		for _, cfg := range configs {
			cfg.ExperimentalGenerationGuard = true
			cfg.RecoveryAnchorHash = pin
			cfg.Runtime.ObjStoreSyncInterval = 100 * time.Millisecond
			host, err := f.open(context.Background(), cfg)
			if err != nil {
				t.Fatal("open embedded voter", err)
			}
			t.Cleanup(func() {
				if err := f.closeHost(host); err != nil && !(pin == [32]byte{} && onlyArchiveSealed(err)) {
					t.Error(err)
				}
			})
			hosts = append(hosts, host)
		}
		for _, h := range hosts {
			awaitPublicInternalReady(t, ctx, h)
		}
		return hosts
	}
}
