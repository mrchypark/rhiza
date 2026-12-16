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
