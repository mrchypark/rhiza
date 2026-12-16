package node

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// A private startup result, not an admission permit or a durable manifest.
// Its files are a fresh projection of one registered, certified WAL prefix.
type managedGraphStartupProjection struct {
	files       []materializer.CheckpointFile
	tip         quepaxa.Slot
	prefix      [32]byte
	walIdentity string
	coreCut     *quepaxa.ManagedReconstructionCut
	startup     ManagedStartupIdentity
	policy      sqlpolicy.MaterializationPolicy
	window      uint64
	cut         materializer.ManagedGraphInstallCut
	cleanup     func() error
}

// Called only while Open owns the actual WAL lock and before opening the
// previous application files. An authenticated nonzero compaction floor can
// never fall back to genesis when its exact paired root is unavailable.
func (n *Node) reconstructManagedGraphStartup(ctx context.Context, core *quepaxa.Core, selected *quepaxa.SealedCheckpoint) (result *managedGraphStartupProjection, resultErr error) {
	return n.reconstructManagedGraphStartupAt(ctx, core, nil, selected)
}

func (n *Node) reconstructManagedGraphStartupAt(ctx context.Context, core *quepaxa.Core, expected *materializer.ManagedGraphInstallCut, selected *quepaxa.SealedCheckpoint) (result *managedGraphStartupProjection, resultErr error) {
	stage := "startup_binding"
	defer func() {
		if resultErr != nil {
			log.Printf("MANAGED_GRAPH_RECONSTRUCTION_FAILURE stage=%s", stage)
		}
	}()
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:pair_reconstruct")
	}
	if n.lock == nil || n.wal == nil || core == nil || n.core != core || n.managedStartup == nil || n.materializationPolicy() != sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		return nil, fmt.Errorf("managed Graph reconstruction requires locked startup")
	}
	local, err := loadVoterIdentity(n.config)
	if err != nil || local.identity == nil || !local.identity.Registered {
		return nil, errors.Join(fmt.Errorf("managed Graph reconstruction requires registered WAL identity"), err)
	}
	if core.WALIdentity() != local.identity.Nonce || core.GenerationAnchorHash() != n.managedStartup.RecoveryAnchorHash {
		return nil, fmt.Errorf("managed Graph reconstruction WAL binding or generation differs")
	}
	startupIdentity := n.managedStartup.Identity
	startupPolicy := n.materializationPolicy()
	startupWindow := n.receiptWindow()
	if expected != nil {
		if err := n.authenticateManagedGraphInstallCut(ctx, core, *expected); err != nil {
			return nil, err
		}
	}
	requestedTip := quepaxa.Slot(0)
	var expectedPrefix [32]byte
	if expected != nil {
		requestedTip = quepaxa.Slot(expected.CertifiedTip)
		expectedPrefix = expected.CertifiedPrefixHash
	}
	binding, walBinding, err := managedGraphInstallBindingFor(core, startupIdentity, startupPolicy, startupWindow)
	if err != nil {
		return nil, err
	}
	stage = "capture_certified_cut"
	var coreCut *quepaxa.ManagedReconstructionCut
	var index, tip quepaxa.Slot
	var rootHash, stateHash, basePrefix, prefix [32]byte
	configID := core.ConfigID()
	if selected != nil {
		coreCut, err = core.CaptureManagedReconstructionCut(*selected, requestedTip, expectedPrefix)
		if err != nil {
			return nil, err
		}
		tip, prefix, configID = coreCut.CertifiedTip(), coreCut.PrefixHash(), coreCut.ConfigID()
		index, rootHash, stateHash, basePrefix = selected.Index, selected.RootHash, selected.StateHash, selected.PrefixHash
		if expected != nil {
			stage = "validate_seal_for_cut"
			if err := n.validateManagedGraphSealForCut(ctx, core, *selected); err != nil {
				return nil, err
			}
		}
	} else {
		// A fork starts at a fenced base, not a locally decided QCKP.
		// Only the independently verified anchor can supply these fields.
		b := n.managedStartup.recoveryBase
		index, rootHash, stateHash, basePrefix = b.Index, b.RootHash, n.managedStartup.graphBaseState, b.PrefixHash
		tip = core.Tip()
		if expected != nil {
			tip = requestedTip
		}
		var ok bool
		prefix, ok = core.PrefixHash(tip)
		if !ok || (expected != nil && prefix != expectedPrefix) {
			return nil, fmt.Errorf("forked Graph prefix unavailable")
		}
		if err := n.checkGraphGenerationCut(core, tip, prefix); err != nil {
			return nil, err
		}
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:source-cut-captured")
	}
	stage = "create_staging_directory"
	stageDir, err := os.MkdirTemp(n.config.DataDir, ".rhiza-managed-graph-reconstruction-*")
	if err != nil {
		return nil, err
	}
	var mat *materializer.Materializer
	var release func()
	cleanup := func() error {
		if release != nil {
			release()
			release = nil
		}
		var closeErr error
		if mat != nil {
			closeErr = mat.Close()
			mat = nil
		}
		return errors.Join(closeErr, os.RemoveAll(stageDir))
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, cleanup())
		}
	}()
	stage = "open_materializer"
	mat, err = n.openMaterializer(filepath.Join(stageDir, "sqlite.db"), 1)
	if err != nil {
		return nil, err
	}
	base := quepaxa.Slot(0)
	stage = "validate_checkpoint_bounds"
	if n.checkpoints == nil || index > tip || index < core.CompactionFloor() {
		return nil, fmt.Errorf("managed Graph checkpoint lies outside certified source")
	}
	core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
		return n.checkpoints.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
	})
	stage = "load_checkpoint_certificate"
	if selected != nil {
		decision, found := core.CertifiedValue(selected.DecisionSlot)
		if !found {
			return nil, fmt.Errorf("managed Graph checkpoint certificate is unavailable")
		}
		stage = "validate_checkpoint"
		if err := n.validateManagedGraphCheckpoint(ctx, core, *selected, decision); err != nil {
			return nil, err
		}
	}
	dir := filepath.Join(stageDir, "checkpoint")
	stage = "create_checkpoint_directory"
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	stage = "download_checkpoint"
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:before-checkpoint-download")
	}
	rootFiles, err := n.checkpoints.DownloadRootFiles(ctx, uint64(index), rootHash, dir)
	if err != nil {
		return nil, err
	}
	// These staged files can become the permanent pair. Preserve their fixed
	// certified cut in the WAL before materializing or installing that state.
	stage = "ensure_durable_cut"
	if err := core.EnsureDurableThrough(ctx, tip); err != nil {
		return nil, err
	}
	stage = "restore_checkpoint"
	if err := mat.RestoreCheckpoint(ctx, checkpointMaterializerFiles(rootFiles)); err != nil {
		return nil, err
	}
	base = index
	stage = "load_certified_suffix"
	values, err := certifiedSuffixThrough(core, base+1, tip)
	if err != nil {
		return nil, err
	}
	for _, value := range values {
		if value.Hash != quepaxa.ValueHash(sha256.Sum256(value.Value)) {
			return nil, fmt.Errorf("managed Graph certified suffix full hash differs at slot %d", value.Slot)
		}
	}
	stage = "apply_certified_suffix"
	if err := mat.ApplyBatch(ctx, values); err != nil {
		return nil, err
	}
	if mat.Tip() != uint64(tip) {
		return nil, fmt.Errorf("managed Graph reconstruction did not reach certified ACK target")
	}
	stage = "verify_projection"
	if err := mat.ProjectionReadable(ctx); err != nil {
		return nil, err
	}
	history, err := mat.ManagedGraphHistory(ctx)
	if err != nil {
		return nil, err
	}
	stage = "capture_projection"
	files, actual, releaseFiles, err := mat.CheckpointFilesAt(ctx)
	if err != nil {
		return nil, err
	}
	release = releaseFiles
	if actual != uint64(tip) {
		return nil, fmt.Errorf("managed Graph reconstruction did not preserve its captured certified cut")
	}
	stage = "recheck_certified_cut"
	if _, err := n.recheckGraphCut(ctx, core, coreCut, tip, prefix); err != nil {
		return nil, err
	}
	stage = "verify_projection_files"
	for i := range files {
		info, err := os.Lstat(files[i].Path)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
			return nil, errors.Join(fmt.Errorf("managed Graph reconstruction snapshot is not a regular nonempty file"), err)
		}
		file, err := os.Open(files[i].Path)
		if err != nil {
			return nil, err
		}
		hash := sha256.New()
		size, readErr := io.Copy(hash, contextReader{ctx: ctx, reader: file})
		if err := errors.Join(readErr, file.Close(), ctx.Err()); err != nil {
			return nil, err
		}
		if size != info.Size() {
			return nil, fmt.Errorf("managed Graph reconstruction snapshot size changed")
		}
		files[i].ExpectedLength = uint64(size)
		files[i].ExpectedSHA256 = fmt.Sprintf("%x", hash.Sum(nil))
	}
	stage = "close_projection"
	if err := mat.Close(); err != nil {
		mat = nil
		return nil, err
	}
	mat = nil
	cut := materializer.ManagedGraphInstallCut{BindingHash: binding, WALBindingHash: walBinding, ConfigID: configID, Generation: uint64(startupIdentity.Member.Generation), CheckpointSlot: uint64(index), CheckpointRoot: rootHash, CheckpointStateHash: stateHash, CheckpointPrefixHash: basePrefix, CertifiedTip: uint64(tip), CertifiedPrefixHash: prefix, ExpectedGraphHistory: history, IdempotencyWindow: startupWindow}
	if expected != nil && cut != *expected {
		return nil, fmt.Errorf("retained managed Graph cut differs from actual certified reconstruction")
	}
	return &managedGraphStartupProjection{files: files, tip: tip, prefix: prefix, walIdentity: local.identity.Nonce, coreCut: coreCut, startup: startupIdentity, policy: startupPolicy, window: startupWindow, cut: cut, cleanup: cleanup}, nil
}

func (n *Node) graphBaseCut(cut materializer.ManagedGraphInstallCut) bool {
	b := n.managedStartup.recoveryBase
	return b.AnchorHash != ([32]byte{}) && b.AnchorHash == n.managedStartup.RecoveryAnchorHash &&
		cut.CheckpointSlot == uint64(b.Index) && cut.CheckpointRoot == b.RootHash &&
		cut.CheckpointStateHash == n.managedStartup.graphBaseState && cut.CheckpointPrefixHash == b.PrefixHash
}

// Before peer listeners start, only Open owns the locked WAL.
func (n *Node) checkGraphGenerationCut(core *quepaxa.Core, tip quepaxa.Slot, prefix [32]byte) error {
	b := n.managedStartup.recoveryBase
	index, root, found := core.RecoveryRoot()
	base, known := core.PrefixHash(index)
	actual, ok := core.PrefixHash(tip)
	// The first slot after the external base uses the target bootstrap.
	// A certified suffix can change the active configuration before QCKP.
	if !n.managedStartup.ExperimentalGenerationGuard || b.AnchorHash == ([32]byte{}) ||
		b.AnchorHash != n.managedStartup.RecoveryAnchorHash || core.GenerationAnchorHash() != b.AnchorHash ||
		!found || !known || index != b.Index || root != b.RootHash || base != b.PrefixHash ||
		core.CompactionFloor() != index || core.ConfigIDForSlot(index+1) != b.ConfigID || tip < index || tip > core.Tip() || !ok || actual != prefix {
		return fmt.Errorf("managed Graph generation cut differs from pinned WAL")
	}
	return nil
}

func (n *Node) recheckGraphCut(ctx context.Context, core *quepaxa.Core, cut *quepaxa.ManagedReconstructionCut, tip quepaxa.Slot, prefix [32]byte) (quepaxa.Slot, error) {
	if cut != nil {
		return core.RecheckManagedReconstructionCut(ctx, cut)
	}
	if err := n.checkGraphGenerationCut(core, tip, prefix); err != nil {
		return 0, err
	}
	return core.Tip(), n.checkManagedGeneration(ctx, n.managedStartup.recoveryBase.Index)
}

func (n *Node) managedGraphInstallBinding(core *quepaxa.Core) ([32]byte, [32]byte, error) {
	return managedGraphInstallBindingFor(core, n.managedStartup.Identity, n.materializationPolicy(), n.receiptWindow())
}

func managedGraphInstallBindingFor(core *quepaxa.Core, identity ManagedStartupIdentity, policy sqlpolicy.MaterializationPolicy, window uint64) ([32]byte, [32]byte, error) {
	bound, err := json.Marshal(struct {
		Identity ManagedStartupIdentity
		Policy   sqlpolicy.MaterializationPolicy
		Window   uint64
	}{identity, policy, window})
	if err != nil {
		return [32]byte{}, [32]byte{}, err
	}
	wal, err := json.Marshal(struct {
		Identity string
		Cluster  quepaxa.Cluster
	}{core.WALIdentity(), core.CurrentCluster()})
	if err != nil {
		return [32]byte{}, [32]byte{}, err
	}
	return sha256.Sum256(append([]byte("rhiza/managed-graph-install-binding/v1\x00"), bound...)), sha256.Sum256(append([]byte("rhiza/managed-graph-install-wal/v1\x00"), wal...)), nil
}

func (n *Node) installManagedGraphStartup(ctx context.Context, core *quepaxa.Core, observed materializer.ManagedGraphTargetState, selected *quepaxa.SealedCheckpoint) (opened *materializer.Materializer, replayThrough quepaxa.Slot, resultErr error) {
	stage := "resume_install"
	defer func() {
		if resultErr != nil {
			log.Printf("MANAGED_GRAPH_INSTALL_FAILURE stage=%s", stage)
		}
	}()
	if observed.InstallAttempt != nil {
		return n.resumeManagedGraphStartupInstall(ctx, core, observed)
	}
	stage = "validate_previous_tip"
	if observed.SQLiteTip > uint64(core.Tip()) {
		return nil, 0, fmt.Errorf("previous managed Graph application tip exceeds authenticated Core")
	}
	stage = "reconstruct"
	projection, err := n.reconstructManagedGraphStartup(ctx, core, selected)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, projection.cleanup())
		if resultErr != nil && opened != nil {
			resultErr = errors.Join(resultErr, opened.Close())
			opened = nil
		}
	}()
	stage = "validate_startup_authority"
	if err := n.managedStartup.Checker.ValidateManagedStartup(ctx, n.managedStartup.Identity); err != nil {
		return nil, 0, err
	}
	stage = "validate_projection_before_reconcile"
	if err := n.validateManagedGraphProjectionCut(ctx, core, projection); err != nil {
		return nil, 0, err
	}
	stage = "reconcile_target"
	if len(observed.Replay) != 0 {
		if err := n.reconcileManagedGraphTarget(ctx, core, projection, observed); err != nil {
			return nil, 0, err
		}
	}
	stage = "validate_projection_after_reconcile"
	if err := n.validateManagedGraphProjectionCut(ctx, core, projection); err != nil {
		return nil, 0, err
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:pair_install")
	}
	stage = "install_verified_pair"
	opened, err = materializer.OpenManagedGraphFromVerifiedPair(ctx, filepath.Join(n.config.DataDir, "sqlite.db"), 4, materializer.ManagedGraphInstall{
		ApplicationProtocol: n.managedGraphInstallProtocol(), Cut: projection.cut, Files: projection.files,
		LocalGraphNodePropertyIndexes: n.config.LocalGraphNodePropertyIndexes,
	})
	if err != nil {
		return nil, 0, err
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:pair_opened-before-final-recheck")
	}
	stage = "recheck_installed_cut"
	replayThrough, err = n.recheckGraphCut(ctx, core, projection.coreCut, projection.tip, projection.prefix)
	if err != nil {
		return opened, 0, err
	}
	return opened, replayThrough, nil
}

func (n *Node) validateManagedGraphProjectionCut(ctx context.Context, core *quepaxa.Core, projection *managedGraphStartupProjection) error {
	bound, walBound, err := n.managedGraphInstallBinding(core)
	if err != nil {
		return err
	}
	identity, err := loadVoterIdentity(n.config)
	if _, cutErr := n.recheckGraphCut(ctx, core, projection.coreCut, projection.tip, projection.prefix); cutErr != nil {
		err = errors.Join(err, cutErr)
	}
	if err != nil || identity.identity == nil || !identity.identity.Registered || identity.identity.Nonce != projection.walIdentity || n.core != core || n.lock == nil || core.WALIdentity() != projection.walIdentity || bound != projection.cut.BindingHash || walBound != projection.cut.WALBindingHash || projection.startup != n.managedStartup.Identity || projection.policy != n.materializationPolicy() || projection.window != n.receiptWindow() {
		return errors.Join(fmt.Errorf("actual managed Graph Core/source cut changed before installation"), err)
	}
	return nil
}

// Journal metadata selects a historical cut; it never authenticates that cut.
func (n *Node) authenticateManagedGraphInstallCut(ctx context.Context, core *quepaxa.Core, cut materializer.ManagedGraphInstallCut) error {
	if n.lock == nil || n.wal == nil || n.core != core || n.managedStartup == nil || n.materializationPolicy() != sqlpolicy.ManagedGraphRequestMaterializationPolicy || cut.Generation != uint64(n.managedStartup.Identity.Member.Generation) || cut.Generation != 0 || cut.IdempotencyWindow != n.receiptWindow() || cut.CheckpointSlot == 0 || cut.CheckpointSlot > cut.CertifiedTip || (cut.CheckpointSlot == cut.CertifiedTip && !n.graphBaseCut(cut)) || cut.CertifiedTip > uint64(core.Tip()) || cut.ConfigID != core.ConfigID() {
		return fmt.Errorf("retained managed Graph cut is outside the locked runtime")
	}
	identity, err := loadVoterIdentity(n.config)
	if err != nil || identity.identity == nil || !identity.identity.Registered || identity.identity.Nonce != core.WALIdentity() {
		return errors.Join(fmt.Errorf("retained managed Graph cut lacks registered WAL identity"), err)
	}
	bound, walBound, err := n.managedGraphInstallBinding(core)
	prefix, valid := core.PrefixHash(quepaxa.Slot(cut.CertifiedTip))
	basePrefix, baseValid := core.PrefixHash(quepaxa.Slot(cut.CheckpointSlot))
	if err != nil || !valid || !baseValid || prefix != cut.CertifiedPrefixHash || basePrefix != cut.CheckpointPrefixHash || bound != cut.BindingHash || walBound != cut.WALBindingHash || core.GenerationAnchorHash() != n.managedStartup.RecoveryAnchorHash {
		return errors.Join(fmt.Errorf("retained managed Graph cut binding or certified prefix differs"), err)
	}
	return nil
}

func (n *Node) managedGraphSealForCut(ctx context.Context, core *quepaxa.Core, cut materializer.ManagedGraphInstallCut) (quepaxa.SealedCheckpoint, error) {
	values, err := certifiedSuffixThrough(core, quepaxa.Slot(cut.CheckpointSlot)+1, quepaxa.Slot(cut.CertifiedTip))
	if err != nil || n.checkpoints == nil {
		return quepaxa.SealedCheckpoint{}, errors.Join(fmt.Errorf("retained managed Graph seal history unavailable"), err)
	}
	var selected quepaxa.SealedCheckpoint
	for _, value := range values {
		seal, isSeal, err := quepaxa.DecodeCheckpointSeal(value.Value)
		if err != nil || sha256.Sum256(value.Value) != value.Hash {
			return quepaxa.SealedCheckpoint{}, errors.Join(fmt.Errorf("retained managed Graph certified value differs"), err)
		}
		if !isSeal || uint64(seal.Index) != cut.CheckpointSlot || seal.RootHash != cut.CheckpointRoot || seal.StateHash != cut.CheckpointStateHash || seal.PrefixHash != cut.CheckpointPrefixHash {
			continue
		}
		candidate := quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: value.Slot}
		if selected.Index == 0 || candidate.DecisionSlot > selected.DecisionSlot {
			selected = candidate
		}
	}
	if selected.Index == 0 {
		return quepaxa.SealedCheckpoint{}, fmt.Errorf("retained managed Graph cut has no exact certified producer seal")
	}
	return selected, nil
}

func (n *Node) validateManagedGraphSealForCut(ctx context.Context, core *quepaxa.Core, seal quepaxa.SealedCheckpoint) error {
	if n.checkpoints == nil {
		return fmt.Errorf("retained managed Graph checkpoint store unavailable")
	}
	core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
		return n.checkpoints.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
	})
	decision, found := core.CertifiedValue(seal.DecisionSlot)
	if !found || decision.Hash != quepaxa.ValueHash(sha256.Sum256(decision.Value)) {
		return fmt.Errorf("retained managed Graph checkpoint producer changed")
	}
	return n.validateManagedGraphCheckpoint(ctx, core, seal, decision)
}

func (n *Node) validateManagedGraphCheckpoint(ctx context.Context, core *quepaxa.Core, seal quepaxa.SealedCheckpoint, decision quepaxa.DecidedValue) error {
	if n.managedStartup != nil && isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) {
		return core.ValidateManagedCheckpointRoot(ctx, quepaxa.ManagedCheckpointCandidate{
			Value: decision.Value, Hash: decision.Hash, Seal: seal.CheckpointSeal, DecisionSlot: seal.DecisionSlot,
			ConfigID: core.ConfigIDForSlot(seal.DecisionSlot),
		})
	}
	return core.ValidateCheckpointBase(ctx, seal.CheckpointSeal, decision)
}

func (n *Node) resumeManagedGraphStartupInstall(ctx context.Context, core *quepaxa.Core, observed materializer.ManagedGraphTargetState) (opened *materializer.Materializer, replayThrough quepaxa.Slot, resultErr error) {
	attempt := observed.InstallAttempt
	if err := n.managedStartup.Checker.ValidateManagedStartup(ctx, n.managedStartup.Identity); err != nil {
		return nil, 0, err
	}
	var selected *quepaxa.SealedCheckpoint
	if !n.graphBaseCut(attempt.Cut) {
		seal, err := n.managedGraphSealForCut(ctx, core, attempt.Cut)
		if err != nil {
			return nil, 0, err
		}
		selected = &seal
	}
	projection, err := n.reconstructManagedGraphStartupAt(ctx, core, &attempt.Cut, selected)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, projection.cleanup())
		if resultErr != nil && opened != nil {
			resultErr = errors.Join(resultErr, opened.Close())
			opened = nil
		}
	}()
	if err := n.validateManagedGraphProjectionCut(ctx, core, projection); err != nil {
		return nil, 0, err
	}
	dbPath := filepath.Join(n.config.DataDir, "sqlite.db")
	current, err := materializer.InspectManagedGraphInstallTarget(ctx, dbPath, n.receiptWindow(), n.managedGraphInstallProtocol())
	if err != nil || current.InstallAttempt == nil || current.InventoryHash != observed.InventoryHash {
		return nil, 0, errors.Join(fmt.Errorf("retained managed Graph install changed before authenticated resume"), err)
	}
	// These are the observed fixed owned input files, not freshly reconstructed
	// physical snapshots. The reconstruction above authenticates original C/T.
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:pair_install")
	}
	opened, err = materializer.OpenManagedGraphFromVerifiedPair(ctx, dbPath, 4, materializer.ManagedGraphInstall{
		ApplicationProtocol: n.managedGraphInstallProtocol(), Cut: attempt.Cut, Files: current.InstallAttempt.Files,
		LocalGraphNodePropertyIndexes: n.config.LocalGraphNodePropertyIndexes,
	})
	if err != nil {
		return nil, 0, err
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("node:managed-graph-startup:pair_opened-before-final-recheck")
	}
	replayThrough, err = n.recheckGraphCut(ctx, core, projection.coreCut, projection.tip, projection.prefix)
	if err != nil {
		return opened, 0, err
	}
	return opened, replayThrough, nil
}

// The old pair is opened only after every observed native decision is tied to
// this locked Core's certified full value. Replaying those same slots finishes
// its SQLite fold; an independently reconstructed temporary pair cannot hide
// an unknown old effect or a commit-unknown failure.
func (n *Node) reconcileManagedGraphTarget(ctx context.Context, core *quepaxa.Core, projection *managedGraphStartupProjection, observed materializer.ManagedGraphTargetState) error {
	if observed.InstallAttempt != nil || observed.Absent {
		return fmt.Errorf("ambiguous managed Graph target cannot be reconciled")
	}
	for _, record := range observed.Replay {
		value, found := core.CertifiedValue(quepaxa.Slot(record.Slot))
		if !found || record.Slot <= observed.SQLiteTip || record.Slot > uint64(projection.tip) || value.Hash != record.DecisionHash || sha256.Sum256(value.Value) != value.Hash {
			return fmt.Errorf("previous native Graph slot %d lacks matching certified full decision", record.Slot)
		}
	}
	dbPath := filepath.Join(n.config.DataDir, "sqlite.db")
	current, err := materializer.InspectManagedGraphInstallTarget(ctx, dbPath, n.receiptWindow(), n.managedGraphInstallProtocol())
	if err != nil || current.InventoryHash != observed.InventoryHash {
		return errors.Join(fmt.Errorf("previous managed Graph target changed before certified reconciliation"), err)
	}
	values, err := certifiedSuffixThrough(core, quepaxa.Slot(observed.SQLiteTip)+1, projection.tip)
	if err != nil {
		return err
	}
	if err := core.EnsureDurableThrough(ctx, projection.tip); err != nil {
		return err
	}
	old, err := n.openMaterializer(dbPath, 1)
	if err != nil {
		return err
	}
	applyErr := old.ApplyBatch(ctx, values)
	if applyErr == nil {
		applyErr = old.ProjectionReadable(ctx)
	}
	if applyErr == nil {
		history, err := old.ManagedGraphHistory(ctx)
		if err != nil || old.Tip() != uint64(projection.tip) || history != projection.cut.ExpectedGraphHistory {
			applyErr = errors.Join(fmt.Errorf("certified old Graph reconciliation differs from authenticated projection"), err)
		}
	}
	return errors.Join(applyErr, old.Close())
}
