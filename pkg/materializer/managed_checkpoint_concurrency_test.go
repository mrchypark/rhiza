package materializer

import (
	"context"
	"path/filepath"
	"testing"
)

func TestManagedLocalSchemaCacheHitAndResetOnClose(t *testing.T) {
	ctx := context.Background()
	m, err := OpenManagedSQLKVWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })

	if m.managedSchemaValidated.Load() {
		t.Fatal("schema cache unexpectedly warm before first validation")
	}
	if err := m.ValidateManagedLocalSchema(ctx); err != nil {
		t.Fatalf("first ValidateManagedLocalSchema: %v", err)
	}
	if !m.managedSchemaValidated.Load() {
		t.Fatal("schema cache not populated after valid schema check")
	}
	// Second call hits the schema_version fast path.
	if err := m.ValidateManagedLocalSchema(ctx); err != nil {
		t.Fatalf("cached ValidateManagedLocalSchema: %v", err)
	}

	// CheckpointFilesAt releases m.mu before Backup/inspectApplicationFile and
	// still succeeds cleanly.
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatalf("managed CheckpointFilesAt: %v", err)
	}
	defer cleanup()
	if len(files) != 1 || files[0].Role != CheckpointSQLite {
		t.Fatalf("unexpected checkpoint files: %+v", files)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if m.managedSchemaValidated.Load() {
		t.Fatal("schema cache not cleared on Close")
	}
}
