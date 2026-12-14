package recovery

import (
	"errors"
	"testing"
)

func TestCheckUnsealedTipLiveCoverage(t *testing.T) {
	f := newLargeProofFixture(t, 64, "live-tip", false)
	reader, err := NewAppendOnlyManager(f.bucket, f.prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx := t.Context()
	if tip, err := reader.CheckUnsealedTip(ctx); err != nil || tip == 0 || tip != f.archive.Tip() {
		t.Fatalf("initial coverage %d: %v", tip, err)
	}
	sealer, err := NewAppendOnlyManager(f.bucket, f.prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	if err := sealer.SealForRecovery(ctx, "external"); err != nil {
		t.Fatal(err)
	}
	if tip, err := reader.CheckUnsealedTip(ctx); tip != 0 || !errors.Is(err, ErrArchiveSealed) {
		t.Fatalf("sealed coverage %d: %v", tip, err)
	}
	if err := f.bucket.Delete(ctx, f.prefix+"/archive/head.bin"); err != nil {
		t.Fatal(err)
	}
	if tip, err := reader.CheckUnsealedTip(ctx); tip != 0 || err == nil {
		t.Fatalf("missing coverage %d: %v", tip, err)
	}
}
