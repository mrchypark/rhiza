//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

func TestHARoleObservationConcurrentClose(t *testing.T) {
	configs, fixture := sqlClusterForProtocol(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	host, err := fixture.open(ctx, configs[0])
	if host != nil {
		t.Cleanup(func() {
			if err := fixture.closeHost(host); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	got, err := host.ObserveHARole(ctx)
	if err != nil || got.NodeID != configs[0].Runtime.NodeID || got.NextSlot != got.Tip+1 {
		t.Fatalf("actual managed Core observation failed: %+v, %v", got, err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := host.ObserveHARole(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled observation accepted", err)
	}
	var readers sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			for j := 0; j < 100; j++ {
				observed, err := host.ObserveHARole(ctx)
				if err != nil {
					return
				}
				if observed.NodeID != got.NodeID || observed.NextSlot != observed.Tip+1 {
					t.Error("invalid concurrent observation")
					return
				}
			}
		}()
	}
	close(start)
	if err := fixture.closeHost(host); err != nil {
		t.Error(err)
	}
	readers.Wait()
	if _, err := host.ObserveHARole(ctx); err == nil {
		t.Fatal("closed Host remained observable")
	}
}
