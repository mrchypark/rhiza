package recovery

import (
	"bytes"
	"testing"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestArchiveInlineEnableRequiresCanonicalRegistrationAndCAS(t *testing.T) {
	ctx := t.Context()
	record := NewMembershipRecord("ha", []quepaxa.Member{{ID: "a"}, {ID: "b"}}, "async")
	record.ArchiveCodec = ArchiveCodecInlineS2
	valid := mustJSON(record)
	for _, tc := range []struct {
		name string
		data []byte
		cas  bool
		want bool
	}{
		{"no CAS", valid, false, false},
		{"noncanonical", append(bytes.Clone(valid), ' '), true, false},
		{"valid", valid, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := objstore.NewInMemBucket()
			defer b.Close()
			if err := b.Upload(ctx, "ha/voters/membership.json", bytes.NewReader(tc.data)); err != nil {
				t.Fatal(err)
			}
			m, err := NewAppendOnlyManager(b, "ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if !tc.cas {
				m.cas = false
			}
			err = m.EnableArchiveInline(ctx)
			if (err == nil) != tc.want || m.inline.Load() != tc.want || m.compression.Load() != tc.want {
				t.Fatalf("inline=%v compression=%v err=%v", m.inline.Load(), m.compression.Load(), err)
			}
		})
	}
}

func TestManagedSealRechecksEnvelopeAfterPreflight(t *testing.T) {
	for _, codec := range []string{ArchiveCodecS2, ArchiveCodecInlineS2} {
		t.Run(codec, func(t *testing.T) {
			ctx := t.Context()
			b := objstore.NewInMemBucket()
			defer b.Close()
			m, err := NewAppendOnlyManager(b, "ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			src, err := newArchiveMemorySource(1, 32)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.SyncThrough(ctx, src, 1); err != nil {
				t.Fatal(err)
			}
			members := []quepaxa.Member{{ID: "a", PublicKey: testPublicKey("a")}}
			target := []quepaxa.Member{{ID: "b", PublicKey: testPublicKey("b")}}
			registerArchiveCodec(t, m, members, "async", codec)
			o := ForkOptions{SourcePrefix: "ha", TargetPrefix: "next", SourceBootstrap: quepaxa.Cluster{ConfigID: 1, Members: members},
				TargetMembers: target, TargetMembership: NewMembershipRecord("next", target, "async"), OperationID: "seal", ApplicationProtocol: preparedGraphApplicationProtocol}
			o.TargetMembership.ArchiveCodec = codec
			head := m.head
			publish := func(inline bool) {
				head.InlineFormat = inline
				data, err := encodeHead(head)
				if err != nil {
					t.Fatal(err)
				}
				if err := b.Upload(ctx, "ha/archive/head.bin", bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
			}
			publish(codec == ArchiveCodecInlineS2)
			if err := VerifyManagedForkSource(ctx, b, o); err != nil {
				t.Fatal(err)
			}
			publish(codec != ArchiveCodecInlineS2)
			sealer, err := NewAppendOnlyManager(b, "ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer sealer.Close()
			if err := sealer.SealForRecovery(ctx, "seal"); err == nil {
				t.Fatal("sealed mismatched envelope")
			}
			if err := sealer.CheckUnsealed(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
