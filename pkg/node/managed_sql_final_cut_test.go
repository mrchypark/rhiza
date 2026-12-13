//go:build rhiza_local_testhooks

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedInitialProgressRequiresExactAnchorAndMonotonicRuntime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, _, _ := newKVWrapperFixture(t)
	write := func(id string) {
		t.Helper()
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{RequestID: id, Key: id, Value: []byte(id)}); err != nil {
			t.Fatal(err)
		}
	}
	write("cut-first")
	before, err := n.ManagedState()
	if err != nil {
		t.Fatal(err)
	}
	cut := managedInitialAdmissionCut{state: before}
	cut.floor, cut.root, cut.hasRoot = n.core.RecoveryRoot()
	var ok bool
	cut.prefix, ok = n.core.PrefixHash(quepaxa.Slot(before.CertifiedTip))
	if !ok {
		t.Fatal("actual certified prefix missing")
	}
	write("cut-second")
	after, err := n.ManagedState()
	if err != nil || !n.initialAdmissionProgress(cut, before, after) {
		t.Fatalf("actual certified progress rejected: before=%+v after=%+v err=%v", before, after, err)
	}
	for _, field := range []string{"unchanged", "wal", "registered", "certified-regression", "applied-regression", "recorder-regression", "applied-beyond-certified", "prefix", "root", "floor", "has-root", "inspector-cut"} {
		t.Run(field, func(t *testing.T) {
			b, a, c := before, after, cut
			switch field {
			case "unchanged":
				a = b
			case "wal":
				a.WALIdentity = "different"
			case "registered":
				a.ExistingRegisteredWAL = !a.ExistingRegisteredWAL
			case "certified-regression":
				a.CertifiedTip = b.CertifiedTip - 1
			case "applied-regression":
				a.AppliedTip = b.AppliedTip - 1
			case "recorder-regression":
				a.RecorderTip = b.RecorderTip - 1
			case "applied-beyond-certified":
				a.AppliedTip = a.CertifiedTip + 1
			case "prefix":
				c.prefix[0] ^= 1
			case "root":
				c.root[0] ^= 1
			case "floor":
				c.floor++
			case "has-root":
				c.hasRoot = !c.hasRoot
			case "inspector-cut":
				b.CertifiedTip++
				b.AppliedTip++
			}
			if n.initialAdmissionProgress(c, b, a) {
				t.Fatal("unsafe state classified as retryable progress")
			}
		})
	}
}

type finalCutContextKey struct{}

func TestManagedInitialFinalCheckCanceledLifetimeDoesNotRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, _, _ := newKVWrapperFixture(t)
	state, err := n.ManagedState()
	if err != nil {
		t.Fatal(err)
	}
	marker := &struct{}{}
	samples := 0
	restore := localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(finalCutContextKey{}) != marker {
			return
		}
		samples++
		if samples == 4 {
			n.internalApplication.Load().cancel()
		}
	})
	defer restore()
	err = n.ValidateManagedInitialAdmission(context.WithValue(ctx, finalCutContextKey{}, marker), n.managedStartup.Identity, state)
	if samples != 4 || err == nil || errors.Is(err, ErrManagedAdmissionSnapshotChanged) || !errors.Is(n.internalApplication.Load().lifetime.Err(), context.Canceled) {
		t.Fatalf("canceled final check became retryable: samples=%d err=%v", samples, err)
	}
}

func TestManagedInitialFinalCheckChangedBindingDoesNotRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, _, _ := newKVWrapperFixture(t)
	state, err := n.ManagedState()
	if err != nil {
		t.Fatal(err)
	}
	binding := n.internalApplication.Load()
	defer n.internalApplication.Store(binding)
	marker := &struct{}{}
	samples := 0
	restore := localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(finalCutContextKey{}) != marker {
			return
		}
		samples++
		if samples == 4 {
			n.internalApplication.Store(nil)
		}
	})
	defer restore()
	err = n.ValidateManagedInitialAdmission(context.WithValue(ctx, finalCutContextKey{}, marker), n.managedStartup.Identity, state)
	if samples != 4 || err == nil || errors.Is(err, ErrManagedAdmissionSnapshotChanged) {
		t.Fatalf("changed final binding became retryable: samples=%d err=%v", samples, err)
	}
}
