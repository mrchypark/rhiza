package recovery

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestInlineRetrySize(t *testing.T) {
	for _, target := range []int{inlineMergeTarget, maxInlineExtentSize} {
		upper := target + target/8
		if inlineRetrySize(target, target+1, target) || inlineRetrySize(target-1, target+1, target) {
			t.Fatal("already fitting raw extent retried")
		}
		for _, size := range []int{target - 1, target, target + 1, upper, upper + 1} {
			want := size > target && size <= upper
			if inlineRetrySize(64<<10, size, target) != want || inlineRetrySize(64<<10+1, size, target) || inlineRetrySize(64<<10, size, 0) {
				t.Fatalf("wrong retry window: target=%d size=%d", target, size)
			}
		}
	}
}

func TestInlineCASBetterColdReopen(t *testing.T) {
	for _, target := range []int{inlineMergeTarget, maxInlineExtentSize} {
		t.Run(fmt.Sprint(target), func(t *testing.T) {
			ctx := t.Context()
			b := &countingBucket{Bucket: objstore.NewInMemBucket()}
			t.Cleanup(func() { b.Close() })
			writer := inlineTestManager(t, b)
			src := archiveBenchmarkSource{prefixes: [][32]byte{{}}}
			if target == inlineMergeTarget {
				first := localFixtureDecision(t, 1, []byte("first"))
				src.decisions = append(src.decisions, first)
				src.prefixes = append(src.prefixes, quepaxa.AdvancePrefixHash(src.prefixes[0], 1, first.Hash))
				if err := writer.syncNow(ctx, src, 1); err != nil {
					t.Fatal(err)
				}
			}
			// Locate a crossing using actual encoded decisions, without assuming
			// a particular compressed length on every architecture.
			slot := src.Tip() + 1
			var value, want []byte
			for i := 0; i < 1000; i++ {
				value = fmt.Appendf(value, "key=%d,category=%d,payload=archive-value-%d;", i, i%7, i%19)
				if len(value) < target {
					continue
				}
				d := localFixtureDecision(t, slot, value)
				end := quepaxa.AdvancePrefixHash(src.prefixes[slot-1], slot, d.Hash)
				decisions := append(src.decisions, d)
				raw, err := encodeExtent(Extent{ConfigID: 1, Start: 1, End: slot, EndPrefix: end, Decisions: decisions})
				if err != nil {
					t.Fatal(err)
				}
				fast, err := compressArchiveExtent(raw)
				if err != nil {
					t.Fatal(err)
				}
				if !inlineRetrySize(len(raw), len(fast), target) {
					continue
				}
				better := append([]byte(compressedExtentMagic), s2.EncodeBetter(nil, raw)...)
				if len(better) > target || len(better) > len(raw)*7/8 {
					continue
				}
				want = better
				src.decisions = decisions
				src.prefixes = append(src.prefixes, end)
				break
			}
			if want == nil {
				t.Fatal("no encoded threshold crossing")
			}
			if err := writer.syncNow(ctx, src, slot); err != nil {
				t.Fatal(err)
			}
			cold := inlineTestManager(t, b)
			if err := cold.Load(ctx); err != nil {
				t.Fatal(err)
			}
			if b.blockPuts.Load() != 0 || cold.Tip() != slot || !bytes.Equal(cold.head.Inline, want) || cold.head.TailHash != sha256.Sum256(want) {
				t.Fatalf("cold inline bytes=%d want=%d blocks=%d tip=%d", len(cold.head.Inline), len(want), b.blockPuts.Load(), cold.Tip())
			}
		})
	}
}

func TestInlineCompressionThresholds(t *testing.T) {
	for _, target := range []int{inlineMergeTarget, maxInlineExtentSize} {
		var raw []byte
		crossed, missed := false, false
		for i := 0; i < 1000; i++ {
			raw = fmt.Appendf(raw, "key=%d,category=%d,payload=archive-value-%d;", i, i%7, i%19)
			if len(raw) < target {
				continue
			}
			fast := s2.Encode(nil, raw)
			size := len(compressedExtentMagic) + len(fast)
			if size > target+target/8 {
				break
			}
			if size <= target {
				continue
			}
			normal, err := compressArchiveExtent(raw)
			if err != nil || !bytes.Equal(normal, append([]byte(compressedExtentMagic), fast...)) {
				t.Fatalf("ordinary S2 changed: %v", err)
			}
			stored, err := compressArchiveExtentAtTarget(raw, target)
			if err != nil {
				t.Fatal(err)
			}
			better := s2.EncodeBetter(nil, raw)
			if len(compressedExtentMagic)+len(better) <= target {
				if len(stored) > target || len(stored) > len(raw)*7/8 || !bytes.Equal(stored[len(compressedExtentMagic):], better) {
					t.Fatal("missed inline placement")
				}
				crossed = true
			} else {
				if !bytes.Equal(stored, normal) {
					t.Fatal("changed bytes without crossing target")
				}
				missed = true
			}
			for _, data := range [][]byte{normal, stored} {
				got, err := decompressArchiveExtent(data)
				if err != nil || !bytes.Equal(got, raw) {
					t.Fatalf("decode: %v", err)
				}
			}
			if crossed && missed {
				break
			}
		}
		if !crossed || !missed {
			t.Fatalf("target=%d crossed=%t missed=%t", target, crossed, missed)
		}
	}
}
