package qlog

import (
	"bytes"
	"crypto/sha256"
	"os"
	"sync"
	"testing"
	"time"
)

func TestEntryEncodeIntoAndPooled(t *testing.T) {
	payloads := [][]byte{
		nil,
		[]byte("small payload"),
		bytes.Repeat([]byte{0x5a}, 4096),
		bytes.Repeat([]byte{0x7f}, maxPooledEntryCap+1024),
	}
	for i, payload := range payloads {
		entry := Entry{
			Slot:    uint64(i + 1),
			Hash:    sha256.Sum256(payload),
			Type:    EntryDecide,
			Payload: payload,
		}
		want := entry.Encode()

		if got := entry.EncodeInto(nil); !bytes.Equal(got, want) {
			t.Fatalf("case %d EncodeInto(nil) mismatch", i)
		}

		// Dirty backing buffer with larger capacity must produce identical bytes.
		dirty := bytes.Repeat([]byte{0xff}, len(want)+64)
		if got := entry.EncodeInto(dirty[:10]); !bytes.Equal(got, want) {
			t.Fatalf("case %d EncodeInto(dirty) mismatch", i)
		}

		pooled, release := EncodeEntryPooled(entry)
		if !bytes.Equal(pooled, want) {
			t.Fatalf("case %d EncodeEntryPooled mismatch", i)
		}
		decoded, n, err := DecodeEntry(pooled)
		if err != nil || n != len(pooled) || decoded.Slot != entry.Slot || decoded.Type != entry.Type || decoded.Hash != entry.Hash || !bytes.Equal(decoded.Payload, entry.Payload) {
			t.Fatalf("case %d DecodeEntry failed: err=%v n=%d", i, err, n)
		}
		release()
		release() // idempotent
	}
}

func TestWALAppendPreencodedAtAndErrors(t *testing.T) {
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	for _, bad := range [][]byte{
		nil,
		[]byte("too-short"),
		make([]byte, entryHeaderSize), // zeroed length marker missing format bits
	} {
		if _, err := w.AppendPreencodedAt(bad); err == nil {
			t.Fatalf("AppendPreencodedAt(%d bytes) succeeded, want error", len(bad))
		}
	}

	payload := []byte("preencoded-entry")
	entry := Entry{
		Slot:    7,
		Hash:    sha256.Sum256(payload),
		Type:    EntryProposal,
		Payload: payload,
	}
	data, release := EncodeEntryPooled(entry)
	loc, seq, err := w.AppendPreencodedAtWithSeq(data)
	release()
	if err != nil {
		t.Fatalf("AppendPreencodedAtWithSeq: %v", err)
	}
	if seq != 1 || loc.Length != int32(len(entry.Encode())) {
		t.Fatalf("got loc=%+v seq=%d, want seq=1 len=%d", loc, seq, len(entry.Encode()))
	}
	got, err := w.ReadEntryAt(loc)
	if err != nil {
		t.Fatalf("ReadEntryAt: %v", err)
	}
	if got.Slot != entry.Slot || got.Type != entry.Type || got.Hash != entry.Hash || !bytes.Equal(got.Payload, entry.Payload) {
		t.Fatalf("decoded entry mismatch: got=%+v want=%+v", got, entry)
	}
}

func TestWALAppendBytesMonotonicAcrossOpenAppendAndCompaction(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	var expected int64
	for slot := uint64(1); slot <= 4; slot++ {
		payload := bytes.Repeat([]byte{byte(slot)}, 64)
		e := Entry{Slot: slot, Hash: sha256.Sum256(payload), Type: EntryDecide, Payload: payload}
		if _, err := w.AppendAt(e); err != nil {
			t.Fatal(err)
		}
		expected += int64(len(e.Encode()))
	}
	pre := Entry{Slot: 5, Hash: sha256.Sum256([]byte("five")), Type: EntryDecide, Payload: []byte("five")}
	preBytes, release := EncodeEntryPooled(pre)
	if _, err := w.AppendPreencodedAt(preBytes); err != nil {
		release()
		t.Fatal(err)
	}
	expected += int64(len(preBytes))
	release()

	if got := w.AppendBytes(); got != expected {
		t.Fatalf("AppendBytes=%d, want %d", got, expected)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.AppendBytes(); got != expected || reopened.Bytes() != expected {
		t.Fatalf("reopened AppendBytes=%d Bytes=%d, want %d", got, reopened.Bytes(), expected)
	}

	base := Entry{Slot: 4, Type: EntryCheckpoint, Payload: []byte("checkpoint-base")}
	if err := reopened.Compact(base, nil); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if reopened.Bytes() >= expected {
		t.Fatalf("expected WAL Bytes() to shrink after compaction: got=%d before=%d", reopened.Bytes(), expected)
	}
	if got := reopened.AppendBytes(); got != expected {
		t.Fatalf("AppendBytes shrank after compaction: got=%d want=%d", got, expected)
	}
}

func TestWALSyncedSeqTracksSyncProgress(t *testing.T) {
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	entered := make(chan struct{})
	release := make(chan struct{})
	var gateOnce sync.Once
	w.syncFile = func(f *os.File) error {
		gateOnce.Do(func() {
			close(entered)
			<-release
		})
		return f.Sync()
	}

	if err := w.Append(Entry{Slot: 1, Type: EntryProposal, Payload: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	if w.AppendSeq() != 1 || w.SyncedSeq() != 0 {
		t.Fatalf("before sync: appendSeq=%d syncedSeq=%d", w.AppendSeq(), w.SyncedSeq())
	}

	syncErr := make(chan error, 1)
	go func() { syncErr <- w.Sync() }()
	<-entered

	// Concurrent append during fsync receives seq=2.
	if err := w.Append(Entry{Slot: 2, Type: EntryProposal, Payload: []byte("two")}); err != nil {
		close(release)
		t.Fatal(err)
	}
	if w.AppendSeq() != 2 || w.SyncedSeq() != 0 {
		close(release)
		t.Fatalf("during sync: appendSeq=%d syncedSeq=%d", w.AppendSeq(), w.SyncedSeq())
	}

	close(release)
	if err := <-syncErr; err != nil {
		t.Fatal(err)
	}
	if got := w.SyncedSeq(); got != 1 {
		t.Fatalf("after first sync: syncedSeq=%d, want 1", got)
	}

	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := w.SyncedSeq(); got != 2 {
		t.Fatalf("after second sync: syncedSeq=%d, want 2", got)
	}
}

func TestWALAppendAtEncodesBeforeLock(t *testing.T) {
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	payload := bytes.Repeat([]byte("z"), 4096)
	entry := Entry{Slot: 1, Hash: sha256.Sum256(payload), Type: EntryProposal, Payload: payload}

	w.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := w.AppendAt(entry)
		done <- err
	}()
	// Give AppendAt time to finish encoding and block on w.mu.Lock().
	time.Sleep(10 * time.Millisecond)
	select {
	case err := <-done:
		w.mu.Unlock()
		t.Fatalf("AppendAt finished while w.mu held: %v", err)
	default:
	}
	w.mu.Unlock()

	if err := <-done; err != nil {
		t.Fatalf("AppendAt: %v", err)
	}
}

func BenchmarkEntryEncode(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 4096)
	entry := Entry{Slot: 42, Hash: sha256.Sum256(payload), Type: EntryDecide, Payload: payload}
	b.ReportAllocs()
	for b.Loop() {
		_ = entry.Encode()
	}
}

func BenchmarkEntryEncodeInto(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 4096)
	entry := Entry{Slot: 42, Hash: sha256.Sum256(payload), Type: EntryDecide, Payload: payload}
	buf := make([]byte, 0, entryHeaderSize+len(payload))
	b.ReportAllocs()
	for b.Loop() {
		buf = entry.EncodeInto(buf[:0])
	}
}

func BenchmarkEncodeEntryPooled(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 4096)
	entry := Entry{Slot: 42, Hash: sha256.Sum256(payload), Type: EntryDecide, Payload: payload}
	b.ReportAllocs()
	for b.Loop() {
		data, release := EncodeEntryPooled(entry)
		_ = len(data)
		release()
	}
}

func BenchmarkWALAppendAt(b *testing.B) {
	w, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	payload := bytes.Repeat([]byte("p"), 1024)
	entry := Entry{Hash: sha256.Sum256(payload), Type: EntryProposal, Payload: payload}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		entry.Slot++
		if _, err := w.AppendAt(entry); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWALAppendPreencodedAt(b *testing.B) {
	w, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	payload := bytes.Repeat([]byte("p"), 1024)
	entry := Entry{Slot: 1, Hash: sha256.Sum256(payload), Type: EntryProposal, Payload: payload}
	data, release := EncodeEntryPooled(entry)
	defer release()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := w.AppendPreencodedAt(data); err != nil {
			b.Fatal(err)
		}
	}
}
