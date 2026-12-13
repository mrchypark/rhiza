package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// ModeCut is the final certified decision prefix of a stopped source.
type ModeCut struct {
	Tip    uint64
	Prefix [32]byte
}

type modeFile struct {
	Length uint64
	Hash   string
}

type modeManifest struct {
	Format string
	Local  bool
	Cut    ModeCut
	Files  [2]modeFile
}

const modeFormat = "rhiza-mode-checkpoint-v1"

var modeRoles = [...]materializer.CheckpointRole{materializer.CheckpointSQLite, materializer.CheckpointGraphData}

// ModeExport is a single-use close plan. Its callers serialize each Shutdown
// against regular Close, then join all calls before publishing the manifest.
type ModeExport struct {
	nodes    []*Node
	cuts     []ModeCut
	manifest modeManifest
	voter    *ModeVoterReceipt
}

// ModeVoterReceipt binds a stopped voter's checkpoint to a caller-supplied
// operation and pod identity. It is not a cluster-wide fencing certificate.
type ModeVoterReceipt struct {
	Operation      string   `json:"operation"`
	PodUID         string   `json:"podUID"`
	NodeID         string   `json:"nodeID"`
	ClusterID      string   `json:"clusterID"`
	Local          bool     `json:"local"`
	Members        []string `json:"members"`
	Tip            uint64   `json:"tip"`
	Prefix         string   `json:"prefix"`
	ManifestSHA256 string   `json:"manifestSHA256"`
}

func (n *Node) modeSource() (quepaxa.Cluster, quepaxa.NodeID, bool, string, error) {
	if n == nil {
		return quepaxa.Cluster{}, "", false, "", errors.New("nil mode export source")
	}
	n.shutdownMu.Lock()
	defer n.shutdownMu.Unlock()
	if !n.opened.Load() || !n.ready.Load() || n.managedStartup != nil || n.config.EnableReconfiguration || n.config.Learner != nil || !n.core.IsVoter() {
		return quepaxa.Cluster{}, "", false, "", errors.New("mode export requires open ready fixed voters")
	}
	return n.core.CurrentCluster(), n.config.NodeID, n.config.Local, string(n.config.ClusterID), nil
}

// PrepareModeVoterExport captures one voter identity from its live fixed
// configuration. This plan deliberately cannot certify cluster-wide agreement.
func PrepareModeVoterExport(n *Node, operation, podUID string) (*ModeExport, error) {
	roster, id, local, cluster, err := n.modeSource()
	if err != nil {
		return nil, err
	}
	members := make([]string, len(roster.Members))
	for i, m := range roster.Members {
		members[i] = string(m.ID)
	}
	slices.Sort(members)
	for _, s := range append(members, operation, podUID, cluster, string(id)) {
		if s == "" || !utf8.ValidString(s) || strings.TrimSpace(s) != s || strings.ContainsAny(s, "\x00\r\n") {
			return nil, errors.New("invalid mode export receipt identity")
		}
	}
	if !slices.Contains(members, string(id)) || (local && len(members) != 1) {
		return nil, errors.New("invalid mode export voter roster")
	}
	return &ModeExport{
		nodes: []*Node{n}, cuts: make([]ModeCut, 1),
		manifest: modeManifest{Format: modeFormat, Local: local},
		voter:    &ModeVoterReceipt{Operation: operation, PodUID: podUID, NodeID: string(id), ClusterID: cluster, Local: local, Members: members},
	}, nil
}

// PrepareModeExport checks the actual open consensus configuration rather
// than the caller-owned member slice originally supplied at startup.
func PrepareModeExport(nodes []*Node) (*ModeExport, error) {
	if len(nodes) == 0 {
		return nil, errors.New("mode export requires at least one voter")
	}
	plan := &ModeExport{nodes: slices.Clone(nodes), cuts: make([]ModeCut, len(nodes))}
	var cluster string
	var roster quepaxa.Cluster
	seen := make(map[quepaxa.NodeID]bool)
	for i, n := range nodes {
		current, id, local, name, err := n.modeSource()
		if err != nil {
			return nil, err
		}
		if i == 0 {
			roster, cluster = current, name
			plan.manifest = modeManifest{Format: modeFormat, Local: local}
		}
		if seen[id] || len(current.Members) != len(nodes) || (local && len(nodes) != 1) ||
			local != plan.manifest.Local || cluster != name || roster.ConfigID != current.ConfigID || !slices.Equal(roster.Members, current.Members) {
			return nil, errors.New("mode export requires exactly one Local source or all distinct voters of one fixed cluster")
		}
		seen[id] = true
	}
	for _, member := range roster.Members {
		if !seen[member.ID] {
			return nil, errors.New("missing mode export voter")
		}
	}
	return plan, nil
}

// Shutdown closes one voter, retaining checkpoint files only for voter zero.
func (p *ModeExport) Shutdown(ctx context.Context, i int, stage string) error {
	n := p.nodes[i]
	n.membershipWorkMu.Lock()
	defer n.membershipWorkMu.Unlock()
	n.shutdownMu.Lock()
	defer n.shutdownMu.Unlock()
	if !n.opened.Load() {
		return errors.New("mode export voter already closed")
	}
	return n.shutdownWithCapture(true, true, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		tip := n.core.Tip()
		if tip == 0 || n.core.RecorderTip() > tip {
			return errors.New("mode export requires a nonempty prefix without unresolved slots")
		}
		if err := n.core.EnsureDurableThrough(ctx, tip); err != nil {
			return fmt.Errorf("sync mode export prefix: %w", err)
		}
		prefix, ok := n.core.PrefixHash(tip)
		if !ok {
			return errors.New("mode export prefix unavailable")
		}
		if err := n.replayLocalDecisionsThrough(ctx, tip); err != nil {
			return fmt.Errorf("apply mode export prefix: %w", err)
		}
		if n.material.Tip() != uint64(tip) {
			return errors.New("mode export materializer differs from decided tip")
		}
		p.cuts[i] = ModeCut{Tip: uint64(tip), Prefix: prefix}
		if i != 0 {
			return nil
		}
		if p.voter != nil {
			stage = filepath.Join(stage, "checkpoint")
			if err := os.Mkdir(stage, 0700); err != nil {
				return err
			}
		}
		files, index, cleanup, err := n.material.CheckpointFilesAt(ctx)
		if err != nil {
			return err
		}
		defer cleanup()
		if index != uint64(tip) || len(files) != len(modeRoles) {
			return errors.New("invalid mode checkpoint cut")
		}
		var total uint64
		for j, role := range modeRoles {
			if files[j].Role != role {
				return errors.New("unexpected mode checkpoint role")
			}
			size, digest, err := copyAndHashLocalFile(ctx, files[j].Path, filepath.Join(stage, string(role)), localCheckpointMaxBytes-total)
			if err != nil {
				return err
			}
			if size == 0 {
				return errors.New("empty mode checkpoint file")
			}
			total += size
			p.manifest.Files[j] = modeFile{Length: size, Hash: digest}
		}
		return nil
	})
}

// Seal writes a checksummed descriptor only after all voters closed cleanly.
func (p *ModeExport) Seal(ctx context.Context, stage string) error {
	bundle := stage
	if p.voter != nil {
		stage = filepath.Join(bundle, "checkpoint")
	}
	for _, cut := range p.cuts {
		if cut != p.cuts[0] {
			return errors.New("mode export voters disagree on final tip or prefix")
		}
	}
	p.manifest.Cut = p.cuts[0]
	data, err := json.Marshal(p.manifest)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	if err := writeSyncedExclusive(filepath.Join(stage, "manifest"), append(sum[:], data...)); err != nil {
		return err
	}
	if err := syncLocalDir(stage); err != nil {
		return err
	}
	local, _, cut, err := ReadModeCheckpoint(ctx, stage)
	if err != nil {
		return err
	}
	if local != p.manifest.Local || cut != p.manifest.Cut {
		return errors.New("sealed mode checkpoint differs from source")
	}
	if p.voter == nil {
		return nil
	}
	digest := sha256.Sum256(append(sum[:], data...))
	p.voter.ManifestSHA256 = hex.EncodeToString(digest[:])
	p.voter.Tip = cut.Tip
	p.voter.Prefix = hex.EncodeToString(cut.Prefix[:])
	receipt, err := json.Marshal(p.voter)
	if err != nil {
		return err
	}
	if err := writeSyncedExclusive(filepath.Join(bundle, "receipt.json"), receipt); err != nil {
		return err
	}
	return syncLocalDir(bundle)
}

// ReadModeCheckpoint verifies a private, offline checkpoint. The owner must
// exclude concurrent changes to the directory until import completes.
func ReadModeCheckpoint(ctx context.Context, dir string) (bool, []materializer.CheckpointFile, ModeCut, error) {
	var m modeManifest
	files, err := m.read(ctx, dir)
	if err != nil {
		return false, nil, ModeCut{}, err
	}
	return m.Local, files, m.Cut, nil
}

func (m *modeManifest) read(ctx context.Context, dir string) ([]materializer.CheckpointFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("invalid mode checkpoint directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if len(entries) != 3 {
		return nil, errors.New("unexpected mode checkpoint inventory")
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("mode checkpoint requires regular files")
		}
		switch e.Name() {
		case "manifest":
			if info.Size() > 4096 {
				return nil, errors.New("oversized mode checkpoint manifest")
			}
		case string(materializer.CheckpointSQLite), string(materializer.CheckpointGraphData):
		default:
			return nil, errors.New("unexpected mode checkpoint filename")
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest"))
	if err != nil {
		return nil, err
	}
	if len(data) <= sha256.Size || sha256.Sum256(data[sha256.Size:]) != [32]byte(data[:sha256.Size]) {
		return nil, errors.New("mode checkpoint manifest checksum mismatch")
	}
	if err := decodeLocalJSON(data[sha256.Size:], m); err != nil {
		return nil, err
	}
	// Missing fields (especially Local), duplicate keys and truncated arrays
	// must not silently decode to a different valid transition.
	if canonical, err := json.Marshal(m); err != nil || !bytes.Equal(canonical, data[sha256.Size:]) {
		return nil, errors.New("noncanonical mode checkpoint manifest")
	}
	if m.Format != modeFormat || m.Cut.Tip == 0 || m.Cut.Prefix == [32]byte{} {
		return nil, errors.New("invalid mode checkpoint format or prefix")
	}
	files := make([]materializer.CheckpointFile, len(modeRoles))
	var total uint64
	for i, role := range modeRoles {
		fd := m.Files[i]
		if fd.Length == 0 || fd.Length > localCheckpointMaxBytes-total {
			return nil, errors.New("invalid mode checkpoint length")
		}
		total += fd.Length
		path := filepath.Join(dir, string(role))
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		hash := sha256.New()
		count, copyErr := io.Copy(hash, contextReader{ctx: ctx, reader: io.LimitReader(f, int64(fd.Length)+1)})
		if err := errors.Join(copyErr, f.Close()); err != nil {
			return nil, err
		}
		if uint64(count) != fd.Length || hex.EncodeToString(hash.Sum(nil)) != fd.Hash {
			return nil, fmt.Errorf("mode checkpoint %s checksum mismatch", role)
		}
		files[i] = materializer.CheckpointFile{Role: role, Path: path, ExpectedLength: fd.Length, ExpectedSHA256: fd.Hash}
	}
	return files, ctx.Err()
}
