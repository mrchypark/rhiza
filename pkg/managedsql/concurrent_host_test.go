package managedsql

import (
	"context"
	"net/http"

	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/operator"
)

type concurrentSQLContextKey struct{}

func concurrentSQLHosts(t *testing.T, wrap func(int, http.RoundTripper) http.RoundTripper) ([]Config, []*Host, *sqlStatusFixture) {
	t.Helper()
	configs, fixture := sqlCluster(t)
	hosts := make([]*Host, 3)
	for i := range configs {
		kube := *configs[i].Store.Kube
		client := *kube.Client
		if wrap != nil {
			client.Transport = wrap(i, client.Transport)
		}
		kube.Client = &client
		configs[i].Store = &operator.V1Alpha2StatusStore{Kube: &kube}
		ctx, cancel := context.WithCancel(context.Background())
		host, err := fixture.open(ctx, configs[i])
		// Runtime owns ctx: don't cancel a successful Open until cleanup.
		if host != nil {
			t.Cleanup(func() {
				cancel()
				if err := host.Close(); err != nil {
					t.Error(err)
				}
			})
		} else {
			cancel()
		}
		if err != nil {
			t.Fatal(err)
		}
		hosts[i] = host
	}
	for _, h := range hosts {
		readySQL(t, h)
		deadline := time.NewTimer(10 * time.Second)
		tick := time.NewTicker(10 * time.Millisecond)
		for !h.node.Ready() {
			select {
			case <-deadline.C:
				tick.Stop()
				t.Fatal("actual node write/catch-up gate did not open")
			case <-tick.C:
			}
		}
		deadline.Stop()
		tick.Stop()
	}
	return configs, hosts, fixture
}

// Observe the normal private peer catch-up worker, not repeated SQL resolution
// or submission. A shared status CAS does not synchronously apply its SQL on
// every peer. Only after the actual certified and materialized tips include
// that slot is it valid to demand a peer-local retained receipt.
func waitSQLCertifiedApplication(t *testing.T, ctx context.Context, h *Host, through uint64) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		state, err := h.node.ManagedState()
		if err != nil {
			t.Fatal(err)
		}
		if state.CertifiedTip >= through && state.AppliedTip == state.CertifiedTip && state.RecorderTip <= state.CertifiedTip {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("normal certified catch-up did not reach original slot=%d certified=%d applied=%d recorder=%d: %v", through, state.CertifiedTip, state.AppliedTip, state.RecorderTip, ctx.Err())
		case <-tick.C:
		}
	}
}
