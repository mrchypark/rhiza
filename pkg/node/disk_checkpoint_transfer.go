package node

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func (n *Node) validateIncomingDiskSeal(seal quepaxa.CheckpointSeal) error {
	if !n.diskOnly || seal.Index == 0 || seal.Index == ^quepaxa.Slot(0) ||
		seal.Membership != nil || seal.ConfigID != n.core.ConfigIDForSlot(seal.Index+1) ||
		seal.PrefixHash == ([32]byte{}) || seal.StateHash != seal.PrefixHash ||
		seal.GenerationAnchorHash != n.core.GenerationAnchorHash() {
		return fmt.Errorf("invalid fixed voter disk checkpoint identity")
	}
	bound, err := n.bindDiskSeal(seal)
	if err != nil || bound.RootHash != seal.RootHash {
		return fmt.Errorf("disk checkpoint cluster binding mismatch")
	}
	return nil
}

// Bytes need not be identical across voters. The authenticated source
// verifies its local descriptor before advertising the pair; the receiver
// checks each file against that manifest and binds it to its own WAL.
type diskManifest struct {
	Decision   quepaxa.DecidedValue
	Descriptor [32]byte
	Files      []localFileDescriptor
}

var diskParts = [...]struct {
	role materializer.CheckpointRole
	name string
}{{materializer.CheckpointSQLite, "sqlite.db"}, {materializer.CheckpointGraphData, "graph.ltdb"}}

// An empty request selects the current floor. Every chunk request names the
// same floor and descriptor, a fixed role number and a byte offset. No lock
// spans an RPC; concurrent floor changes abort the transfer.
func (n *Node) serveDiskCheckpoint(ctx context.Context, sender quepaxa.NodeID, request []byte) ([]byte, error) {
	cluster := n.core.CurrentCluster()
	if _, ok := cluster.MemberSet()[sender]; !ok || sender == n.core.NodeID() || !n.diskOnly {
		return nil, fmt.Errorf("invalid disk checkpoint requester")
	}
	n.compactionMu.Lock()
	defer n.compactionMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	floor, root, exists := n.core.RecoveryRoot()
	if !exists {
		return nil, fmt.Errorf("no installed disk checkpoint")
	}
	if len(request) > 0 {
		if len(request) != 73 || [32]byte(request[:32]) != root || int(request[64]) >= len(diskParts) {
			return nil, fmt.Errorf("invalid or stale disk checkpoint chunk")
		}
		offset := binary.BigEndian.Uint64(request[65:])
		if offset >= localCheckpointMaxBytes || offset%network.MaxDiskCheckpointResponse != 0 {
			return nil, fmt.Errorf("invalid disk checkpoint offset")
		}
		dir, err := os.OpenRoot(n.config.DataDir)
		if err != nil {
			return nil, err
		}
		defer dir.Close()
		path := filepath.Join("disk-cut-"+hex.EncodeToString(root[:]), hex.EncodeToString(request[32:64]), diskParts[request[64]].name)
		file, err := dir.Open(path)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		part := make([]byte, network.MaxDiskCheckpointResponse)
		read, err := file.ReadAt(part, int64(offset))
		if err != nil && !(err == io.EOF && read > 0) {
			return nil, err
		}
		return part[:read], nil
	}
	decision, certified := n.core.RecoverySealDecision()
	if !certified {
		return nil, fmt.Errorf("no certified disk checkpoint")
	}
	seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(decision.Value)
	if err != nil || !checkpoint || seal.Index != floor || seal.RootHash != root {
		return nil, fmt.Errorf("disk checkpoint certificate does not match floor")
	}
	if err := n.core.ValidateCertifiedValue(ctx, decision); err != nil {
		return nil, err
	}
	files, err := n.diskFiles(seal)
	if err != nil {
		return nil, err
	}
	m := diskManifest{Decision: decision, Descriptor: mustLocalHash(filepath.Base(filepath.Dir(files[0].Path)))}
	for i, file := range files {
		m.Files = append(m.Files, localFileDescriptor{Role: string(file.Role), Name: diskParts[i].name, Length: file.ExpectedLength, SHA256: file.ExpectedSHA256})
	}
	return json.Marshal(m)
}

func receiveDiskFiles(ctx context.Context, transport *network.Transport, source quepaxa.NodeID, root [32]byte, manifest diskManifest, dir string) ([]materializer.CheckpointFile, error) {
	if len(manifest.Files) != len(diskParts) || manifest.Descriptor == ([32]byte{}) {
		return nil, fmt.Errorf("invalid disk checkpoint manifest")
	}
	var request [73]byte
	copy(request[:32], root[:])
	copy(request[32:64], manifest.Descriptor[:])
	var files []materializer.CheckpointFile
	var total uint64
	for i, part := range diskParts {
		fd := manifest.Files[i]
		if fd.Name != part.name || fd.Role != string(part.role) || fd.Length == 0 || fd.Length > localCheckpointMaxBytes-total || len(fd.SHA256) != 64 {
			return nil, fmt.Errorf("invalid disk checkpoint file descriptor")
		}
		total += fd.Length
		request[64] = byte(i)
		path := filepath.Join(dir, part.name)
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return nil, err
		}
		hash := sha256.New()
		out := io.MultiWriter(file, hash)
		for offset := uint64(0); offset < fd.Length; {
			binary.BigEndian.PutUint64(request[65:], offset)
			data, err := transport.FetchDiskCheckpoint(ctx, source, request[:])
			if err != nil {
				return nil, errors.Join(err, file.Close())
			}
			if uint64(len(data)) != min(fd.Length-offset, network.MaxDiskCheckpointResponse) {
				return nil, errors.Join(fmt.Errorf("invalid disk checkpoint chunk length"), file.Close())
			}
			if _, err := out.Write(data); err != nil {
				return nil, errors.Join(err, file.Close())
			}
			offset += uint64(len(data))
		}
		if err := file.Close(); err != nil {
			return nil, err
		}
		if hex.EncodeToString(hash.Sum(nil)) != fd.SHA256 {
			return nil, fmt.Errorf("disk checkpoint file digest mismatch")
		}
		files = append(files, materializer.CheckpointFile{Role: part.role, Path: path, ExpectedLength: fd.Length, ExpectedSHA256: fd.SHA256})
	}
	return files, nil
}

func (n *Node) restoreDiskPeer(ctx context.Context, transport *network.Transport, source quepaxa.NodeID) error {
	n.recoveryMu.Lock()
	defer n.recoveryMu.Unlock()
	n.ready.Store(false)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	dir, err := os.MkdirTemp(n.config.DataDir, ".disk-transfer-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	raw, err := transport.FetchDiskCheckpoint(ctx, source, nil)
	if err != nil {
		return err
	}
	var manifest diskManifest
	if err := decodeLocalJSON(raw, &manifest); err != nil {
		return err
	}
	decision := manifest.Decision
	seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(decision.Value)
	if err != nil || !checkpoint || decision.Slot <= seal.Index {
		return fmt.Errorf("invalid transferred disk checkpoint decision")
	}
	if err := n.validateIncomingDiskSeal(seal); err != nil {
		return err
	}
	if err := n.core.ValidateCertifiedValue(ctx, decision); err != nil {
		return err
	}
	if n.core.Tip() >= seal.Index {
		return nil
	}
	files, err := receiveDiskFiles(ctx, transport, source, seal.RootHash, manifest, dir)
	if err != nil {
		return err
	}
	// Verify the incoming pair against the running application's restore
	// policy and slot in isolation before replacing the durable WAL.
	probe, err := n.openMaterializer(filepath.Join(dir, "probe.db"), 1)
	if err != nil {
		return err
	}
	err = probe.RestoreCheckpoint(ctx, files)
	if err == nil && probe.Tip() != uint64(seal.Index) {
		err = fmt.Errorf("transferred disk checkpoint tip mismatch")
	}
	if err := errors.Join(err, probe.Close()); err != nil {
		return err
	}
	resume, err := n.server.Quiesce(ctx)
	if err != nil {
		return err
	}
	defer resume()
	n.compactionMu.Lock()
	defer n.compactionMu.Unlock()
	n.replayMu.Lock()
	defer n.replayMu.Unlock()
	if n.core.Tip() >= seal.Index {
		return nil // concurrent learner traffic filled the gap
	}
	if _, err := n.diskFiles(seal); errors.Is(err, errNoDiskSnapshot) {
		if _, err := n.diskStore(seal).Publish(ctx, files, uint64(seal.Index), seal.PrefixHash, seal.ConfigID); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := syncLocalDir(n.diskStore(seal).rootDir); err != nil {
		return err
	}
	if err := syncLocalDir(n.config.DataDir); err != nil {
		return err
	}
	// Only the receiver's descriptor binds its WAL identity. Once the WAL
	// replacement is durable even an interrupted install will replay this
	// same pair on restart; ordinary catch-up supplies the remaining suffix.
	if err := n.core.RestoreCheckpointBase(ctx, seal, decision); err != nil {
		return err
	}
	if err := n.restoreDiskBase(ctx, n.material); err != nil {
		// Local reads do not require quorum readiness. Retire the materializer
		// before releasing the apply barrier, and prevent the catch-up worker
		// from replaying on a stale pair or reopening admission. The new WAL
		// already names the durable pair that Open will reinstall.
		n.diskRecoveryErr = errors.Join(fmt.Errorf("disk checkpoint requires reopen: %w", err), n.material.Close())
		return n.diskRecoveryErr
	}
	n.collectOldDiskCuts()
	return nil
}
