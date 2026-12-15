//go:build unix

package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type checkpointKillEvidence struct {
	DB, WAL, Scratch string
	WALIdentity      string
	Members          []quepaxa.Member
	Receipt          types.MutationReceipt
}

func TestManagedCheckpointSnapshotHardKillReopen(t *testing.T) {
	root := t.TempDir()
	marker := filepath.Join(root, "snapshot-ready.json")
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestManagedCheckpointHardKillHelper$")
	cmd.Env = append(os.Environ(), "TMPDIR="+root, "RHIZA_CHECKPOINT_KILL_MARKER="+marker)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	deadline := time.Now().Add(30 * time.Second)
	var evidence checkpointKillEvidence
	for {
		if data, err := os.ReadFile(marker); err == nil && json.Unmarshal(data, &evidence) == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("checkpoint boundary not reached: %s", output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	before, err := os.ReadFile(evidence.Scratch)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Kill(); err != nil {
		_ = cmd.Wait()
		t.Fatal(err)
	}
	var killed *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &killed) || killed.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected actual hard kill, got %v", err)
	}
	t.Logf("child_pid=%d actual_signal_kill=true child_reaped=true scratch_sha256=%x", cmd.Process.Pid, sha256.Sum256(before))
	wal, err := qlog.Open(evidence.WAL)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.NewObserver(quepaxa.Config{NodeID: "checkpoint-reopen-observer", Cluster: quepaxa.Cluster{ConfigID: 1, Members: evidence.Members}, WAL: wal})
	if err != nil {
		t.Fatal("same WAL reopen", err)
	}
	if core.WALIdentity() != evidence.WALIdentity {
		t.Fatal("reopened a different WAL identity")
	}
	decision, exists := core.CertifiedValue(quepaxa.Slot(evidence.Receipt.Slot))
	if !exists || len(decision.Certificate) == 0 || core.ValidateCertifiedValue(t.Context(), decision) != nil {
		t.Fatal("ACK lost its exact WAL certificate")
	}
	m, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(evidence.DB, 1)
	if err != nil {
		t.Fatal("same DB/WAL reopen rejected read-only producer scratch", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	command := types.KVCommand{RequestID: "checkpoint-kill-ack", Operation: "put", Key: "durable-key", Value: []byte("durable-value")}
	fingerprint, err := types.ManagedKVFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	receipt, found, matches, err := m.KVRequestStatusFingerprint(t.Context(), command.RequestID, fingerprint)
	if err != nil || !found || !matches || !reflect.DeepEqual(receipt, evidence.Receipt) {
		t.Fatal("same-WAL ACK receipt changed", err)
	}
	value, found, err := m.KVGet(t.Context(), command.Key, time.Now())
	if err != nil || !found || !bytes.Equal(value, command.Value) {
		t.Fatal("same-WAL ACK readback changed", err)
	}
	after, err := os.ReadFile(evidence.Scratch)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("startup removed or changed scratch evidence", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	ambiguous := filepath.Join(filepath.Dir(evidence.DB), ".rhiza-checkpoint-restore-ambiguous")
	if err := os.Mkdir(ambiguous, 0700); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(ambiguous, "sqlite.db")
	if err := os.WriteFile(unknown, []byte("preserve unknown restore evidence"), 0600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(evidence.DB, 1); err == nil {
		_ = reopened.Close()
		t.Fatal("ambiguous restore directory admitted")
	} else if !strings.Contains(err.Error(), "mixed materialization found interrupted restore/checkpoint artifact") {
		t.Fatalf("unexpected restore refusal: %v", err)
	}
	if data, err := os.ReadFile(unknown); err != nil || string(data) != "preserve unknown restore evidence" {
		t.Fatal("ambiguous evidence changed", err)
	}
}

func TestManagedCheckpointHardKillHelper(t *testing.T) {
	marker := os.Getenv("RHIZA_CHECKPOINT_KILL_MARKER")
	if marker == "" {
		t.Skip("subprocess helper only")
	}
	n, _, _ := newKVWrapperFixture(t)
	response, err := n.ExecuteManagedKV(t.Context(), "put", network.KVMutationRequest{RequestID: "checkpoint-kill-ack", Key: "durable-key", Value: []byte("durable-value")})
	if err != nil || response.Status != types.MutationCommitted {
		t.Fatal("actual durable ACK", err)
	}
	files, cut, cleanup, err := n.material.CheckpointFilesAt(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if len(files) != 1 || files[0].Role != materializer.CheckpointSQLite || cut < response.Slot {
		t.Fatal("expected SQLite checkpoint covering acknowledged mutation")
	}
	data, err := json.Marshal(checkpointKillEvidence{DB: filepath.Join(n.config.DataDir, "sqlite.db"), WAL: filepath.Join(n.config.DataDir, "qlog"), WALIdentity: n.core.WALIdentity(), Scratch: files[0].Path, Members: n.config.Members, Receipt: response.MutationReceipt})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, data, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Minute) // Parent sends SIGKILL after the completed copy, before cleanup.
	t.Fatal("parent did not terminate the child")
}
