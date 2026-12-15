//go:build rhiza_local_testhooks

package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedTransientGapBoundsPassiveReplay(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n := f.node
	first, err := types.EncodeManagedGraphExecution(types.GraphCommand{RequestID: "first", Cypher: "CREATE (:Passive)"})
	if err != nil {
		t.Fatal(err)
	}
	recordFreshAdmissionControl(t, ctx, f, 9, first, true)
	rechecked, pages := false, 0
	defer localtesthooks.Set(func(event string) {
		switch event {
		case "node:managed-control:before-certificate-recheck":
			rechecked = true
			if slot, _, err := n.core.Propose(ctx, first); err != nil || slot != 9 {
				t.Fatalf("natural certificate slot=%d err=%v", slot, err)
			}
		case "node:replay-local-decisions:before-page":
			// Move the tip before each fetch, including the one fixed retry.
			// Cap the producer so an unbounded implementation fails promptly.
			if !rechecked || pages >= 2 {
				return
			}
			pages++
			value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(pages)})
			if slot, _, err := n.core.Propose(ctx, value); err != nil || slot != quepaxa.Slot(9+pages) {
				t.Fatalf("suffix slot=%d err=%v", slot, err)
			}
		}
	})()
	err = n.admitInternalApplication(ctx)
	if err == nil || !strings.Contains(err.Error(), "unresolved certified history") || pages != 2 || n.material.Tip() != 10 || n.core.Tip() != 11 {
		t.Fatalf("pages=%d applied=%d certified=%d err=%v", pages, n.material.Tip(), n.core.Tip(), err)
	}
}

func TestManagedTransientSQLGap(t *testing.T) {
	for _, mode := range []string{"certify", "concurrent-owner", "cancel", "binding-close", "persistent"} {
		t.Run(mode, func(t *testing.T) {
			f := newManagedAppendOnlyAdmissionFixture(t, "transient-sql", sqlpolicy.ManagedRequestMaterializationPolicy, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, types.ValidateManagedKVExecutionPolicy)
			n := f.node
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			defer f.transport.releaseAll()
			value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "create", SQL: "CREATE TABLE transient_gap(id INTEGER PRIMARY KEY)"}, {RequestID: "insert", SQL: "INSERT INTO transient_gap VALUES(1)"}})
			if err != nil {
				t.Fatal(err)
			}
			hash := quepaxa.ValueHash(sha256.Sum256(value))
			var barriers atomic.Int32
			defer localtesthooks.SetProposalEntry(func(v []byte) {
				if ok, _ := types.DecodeReadBarrier(v); ok {
					barriers.Add(1)
				}
			})()
			if mode == "persistent" {
				var rechecks atomic.Int32
				defer localtesthooks.Set(func(name string) {
					if name == "node:managed-control:before-certificate-recheck" {
						rechecks.Add(1)
					}
				})()
				f.transport.releaseAll()
				for _, core := range f.transport.graphReviewTransport {
					if _, err := core.Record(ctx, quepaxa.RecordRequest{Slot: 9, Step: 5, ConfigID: 1, Proposal: quepaxa.Proposal{ProposerID: "n2", Hash: hash, Value: value}}); err != nil {
						t.Fatal(err)
					}
				}
				if err := n.admitInternalApplication(ctx); err != nil {
					t.Fatal(err)
				}
				if rechecks.Load() != 1 {
					t.Fatalf("persistent gap rechecks=%d", rechecks.Load())
				}
			} else {
				proposal := make(chan error, 1)
				go func() { _, _, err := n.core.Propose(ctx, value); proposal <- err }()
				f.awaitPendingControl(t)
				caller, stop := context.WithCancel(ctx)
				defer stop()
				var entered atomic.Bool
				var owner chan error
				defer localtesthooks.Set(func(name string) {
					if name == "node:managed-control:waiter-entered" {
						f.transport.releaseAll()
					}
					if name != "node:managed-control:before-certificate-recheck" || !entered.CompareAndSwap(false, true) {
						return
					}
					if mode == "cancel" {
						stop()
						return
					}
					if mode == "binding-close" {
						n.internalApplication.Load().cancel()
						return
					}
					f.transport.releaseAll()
					if err := awaitProposal(t, proposal); err != nil {
						t.Fatal(err)
					}
					if mode == "concurrent-owner" {
						f.transport.addGate(10)
						owner = make(chan error, 1)
						go func() { owner <- n.advanceManagedGraphCheckpointCut(ctx) }()
						if !f.transport.waitEntered(ctx, 10) {
							t.Fatal("publisher did not enter slot 10")
						}
					}
				})()
				binding := n.internalApplication.Load()
				slot, err := n.waitManagedAppendOnlyControlProof(caller, binding)
				if !entered.Load() {
					t.Fatal("ordinary candidate did not reach certificate recheck")
				}
				if mode == "cancel" || mode == "binding-close" {
					wantErr := context.Canceled
					if mode == "binding-close" {
						wantErr = network.ErrNotReady
					}
					if !errors.Is(err, wantErr) || barriers.Load() != 0 || n.core.Tip() != 8 {
						t.Fatalf("cancel: %v barriers=%d tip=%d", err, barriers.Load(), n.core.Tip())
					}
					f.transport.releaseAll()
					if err := awaitProposal(t, proposal); err != nil {
						t.Fatal(err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if owner != nil {
					if err := awaitProposal(t, owner); err != nil {
						t.Fatal(err)
					}
					if slot != 10 {
						t.Fatalf("did not join publisher: proof=%d", slot)
					}
				} else if slot != 0 {
					t.Fatalf("ordinary certificate became proof %d", slot)
				}
				if err := n.admitInternalApplication(ctx); err != nil {
					t.Fatal(err)
				}
			}
			want := uint64(10)
			if mode == "certify" {
				want = 9
			}
			d, ok := n.core.CertifiedValue(9)
			if !ok || !bytes.Equal(d.Value, value) || len(d.Certificate) == 0 || uint64(n.core.Tip()) != want || n.material.Tip() != want || barriers.Load() != int32(want-9) {
				t.Fatalf("certified=%t tip=%d applied=%d barriers=%d", ok, n.core.Tip(), n.material.Tip(), barriers.Load())
			}
		})
	}
}

// Certify the observed write between snapshot and recheck, including on
// any unintended second recheck. Only the first round may use this path.
func TestManagedTransientGapSecondRoundOwnsCutAcrossFreshISR(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	n := f.node
	write := func(id string) []byte {
		t.Helper()
		v, err := types.EncodeManagedGraphExecution(types.GraphCommand{RequestID: id, Cypher: "CREATE (:TransientGap {id:'" + id + "'})"})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	first, second, fresh := write("first"), write("second"), write("fresh")
	recordFreshAdmissionControl(t, ctx, f, 9, first, true)
	var owner atomic.Pointer[managedGraphControlOperation]
	var barriers atomic.Int32
	defer localtesthooks.SetProposalEntry(func(value []byte) {
		if ok, _ := types.DecodeReadBarrier(value); !ok {
			return
		}
		barriers.Add(1)
		n.managedGraphControlMu.Lock()
		defer n.managedGraphControlMu.Unlock()
		if op := n.managedGraphControl; op != nil && bytes.Equal(op.value, value) {
			owner.Store(op)
		}
	})()
	var rechecks atomic.Int32
	afterRead, recorded, final := false, false, false
	defer localtesthooks.Set(func(event string) {
		switch event {
		case "node:managed-control:before-certificate-recheck":
			p := n.core.RuntimeProgressSnapshot()
			if !p.SingleRecorderCandidate || p.RecorderTip > 10 || owner.Load() != nil {
				return
			}
			rechecks.Add(1)
			v := first
			if p.RecorderTip == 10 {
				v = second
			}
			if slot, _, err := n.core.Propose(ctx, v); err != nil || slot != p.RecorderTip {
				t.Fatalf("natural proposal slot=%d want=%d err=%v", slot, p.RecorderTip, err)
			}
		case "node:managed-control:post-readindex-owner-selected":
			afterRead = true
		case "node:managed-runtime-state:after-certified-tip":
			if !afterRead || recorded {
				return
			}
			recorded = true
			if n.core.Tip() != 9 || n.material.Tip() != 9 || barriers.Load() != 0 {
				t.Fatal("first natural certificate did not replay alone")
			}
			recordFreshAdmissionControl(t, ctx, f, 10, second, true)
		case "node:managed-admission:before-final-runtime-observation":
			final = true
			recordFreshAdmissionControl(t, ctx, f, n.core.Tip()+1, fresh, false)
		}
	})()
	if err := n.admitInternalApplication(ctx); err != nil {
		t.Fatalf("fresh ISR invalidated admission: %v", err)
	}
	if !recorded || !final || rechecks.Load() != 1 || barriers.Load() != 1 {
		t.Fatalf("second=%t final=%t rechecks=%d barriers=%d", recorded, final, rechecks.Load(), barriers.Load())
	}
	op := owner.Load()
	if op == nil {
		t.Fatal("no actual second-round owner")
	}
	d, ok := n.core.CertifiedValue(op.slot)
	if !ok {
		t.Fatal("missing owner decision")
	}
	requireFreshAdmissionOwnCertificate(t, f, 10, second, op, d.Value)
	p := n.core.RuntimeProgressSnapshot()
	if p.CertifiedTip != op.slot || n.material.Tip() != uint64(op.slot) || p.RecorderTip != op.slot+1 || p.RecorderHash != sha256.Sum256(fresh) || p.RecorderHashIsCertified {
		t.Fatalf("fresh write crossed owned cut: %+v", p)
	}
	if _, ok := n.core.CertifiedValue(p.RecorderTip); ok {
		t.Fatal("unexpected fresh certificate")
	}
}
