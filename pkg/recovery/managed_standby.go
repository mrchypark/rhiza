package recovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// ManagedStandby is a private, non-serving rehearsal for one planned
// BeforeAck fork. It has no writer authority. Use serially and always Close;
// after an error discard the workspace, never resume from partial local state.
type ManagedStandby struct {
	options  ForkOptions
	manager  *Manager
	core     *quepaxa.Core
	wal      *qlog.WAL
	dir      string
	view     *ReadOnlyView
	restored PreparedReadOnlyRestore
	sealed   bool
}

// PrepareManagedStandby retains the observer WAL and materialized databases
// together. An operator restart loses only this optimization, not the source.
func PrepareManagedStandby(ctx context.Context, bucket objstore.Bucket, opts ForkOptions) (*ManagedStandby, error) {
	if (opts.TargetMembership.Durability != string(types.ObjectStoreDurabilityBeforeAck) &&
		opts.TargetMembership.Durability != string(types.ObjectStoreDurabilityAsync)) ||
		opts.ReadOnlySealedSource || opts.SealedSourceView != nil {
		return nil, fmt.Errorf("standby requires a live BeforeAck or Async source")
	}
	if err := VerifyManagedForkSource(ctx, bucket, opts); err != nil {
		return nil, err
	}
	policy, window, err := types.ManagedApplicationPolicy(opts.ApplicationProtocol)
	if err != nil {
		return nil, err
	}
	opts.SourceBootstrap.Members = slices.Clone(opts.SourceBootstrap.Members)
	opts.TargetMembers = slices.Clone(opts.TargetMembers)
	opts.LocalGraphNodePropertyIndexes = slices.Clone(opts.LocalGraphNodePropertyIndexes)
	s := &ManagedStandby{options: opts}
	v, err := openReadOnlyView(ctx, bucket, opts.SourcePrefix, 1, opts.SourceBootstrap, policy, window, nil, &opts.Reconfiguration, opts.ApplicationProtocol, true, s, opts.LocalGraphNodePropertyIndexes...)
	if err != nil {
		return nil, err
	}
	if s.manager.head.Sealed || v.tip == 0 {
		return nil, errors.Join(fmt.Errorf("standby requires nonempty unsealed history"), s.Close())
	}
	s.restored, err = PrepareReadOnlyRestoreForPolicy(ctx, v, filepath.Join(s.dir, "standby"), policy, window)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	if !s.matches(v) {
		return nil, errors.Join(fmt.Errorf("standby rehearsal differs from verified source"), s.Close())
	}
	s.view = v
	return s, nil
}

func (s *ManagedStandby) matches(v *ReadOnlyView) bool {
	return v.verified && s.restored.HeadHash == v.headHash && s.restored.Tip == v.tip && s.restored.PrefixHash == v.prefixHash
}

// View returns the most recent successfully verified and applied cut.
func (s *ManagedStandby) View() *ReadOnlyView {
	if s.view == nil {
		return nil
	}
	v := *s.view
	return &v
}

// CatchUp authenticates and applies only decisions after the last verified
// tip. A final catch-up requires the exact seal owner. Even a zero-length
// tail must authenticate the captured HEAD and full decision prefix.
func (s *ManagedStandby) CatchUp(ctx context.Context, final bool) error {
	if s.view == nil || s.sealed {
		return fmt.Errorf("standby cannot advance")
	}
	v := *s.view
	s.view = nil // Never allow a failed partial replay to be published.
	m := s.manager
	base := m.head
	if err := m.loadHead(ctx, make(map[extentObject]Extent), true); err != nil {
		return err
	}
	head := m.head
	if !archiveBaseEqual(base, head) || base.InlineFormat != head.InlineFormat || head.Sealed != final ||
		(final && head.SealOwner != sha256.Sum256([]byte(s.options.OperationID))) {
		return fmt.Errorf("standby source base, format or seal changed")
	}
	encoded, err := encodeHead(head)
	if err != nil {
		return err
	}
	v.headBytes, v.headHash, v.tip = encoded, sha256.Sum256(encoded), head.Tip
	start := len(v.decisions)
	if err := v.verifyTail(ctx, &RecoverySnapshot{manager: m, head: head, refs: m.extents}, s.core); err != nil {
		return err
	}
	if v.tip != s.restored.Tip {
		if err := s.apply(ctx, &v, v.decisions[start:]); err != nil {
			return err
		}
	}
	s.restored.HeadHash, s.restored.Tip, s.restored.PrefixHash = v.headHash, v.tip, v.prefixHash
	s.view, s.sealed = &v, final
	return nil
}

func (s *ManagedStandby) apply(ctx context.Context, v *ReadOnlyView, suffix []quepaxa.DecidedValue) (err error) {
	open := materializer.OpenManagedSQLKVWithAppendOnlyOriginals
	if v.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		open = materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals
	}
	mat, err := open(s.restored.SQLitePath, 1, v.idempotencyWindow)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, mat.Close()) }()
	if mat.Tip() != uint64(s.restored.Tip) {
		return fmt.Errorf("standby materialized tip changed")
	}
	if err := mat.ConfigureLocalGraphNodePropertyIndexes(v.graphIndexes); err != nil {
		return err
	}
	return applyReadOnlySuffix(ctx, mat, v, suffix)
}

// Fork publishes through the ordinary single-destination CAS and generation
// anchor checks. A live rehearsal can never be used as the final manifest.
func (s *ManagedStandby) Fork(ctx context.Context) (ForkResult, error) {
	if !s.sealed || s.view == nil || !s.matches(s.view) {
		return ForkResult{}, fmt.Errorf("standby has no verified sealed cut")
	}
	o := s.options
	o.SealedSourceView = s.view
	return forkManagedGeneration(ctx, s.manager.bucket, o, s)
}

// Close discards the temporary observer and projection, never the source.
func (s *ManagedStandby) Close() error {
	s.view = nil
	if s.manager == nil {
		return nil
	}
	s.manager.Close()
	s.manager = nil
	return errors.Join(s.wal.Close(), os.RemoveAll(s.dir))
}
