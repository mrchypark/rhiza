package network

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// Compare the previous detached conversion and 512-byte builder with the
// synchronous Learned packer, excluding proposal creation and QUIC fan-out.
func BenchmarkLearnedFrameOwnership(b *testing.B) {
	transport := &Transport{clusterID: "cluster", localID: "n1", configID: 1}
	detached := func(d quepaxa.Decision) []byte {
		req := transport.request(peerfb.OperationLearned)
		req.Decision = decisionToWire(d)
		return encodePeerRequestFrame(req)
	}
	for _, size := range []int{32, 1023, 1024, 1025, 64 << 10, 128 << 10} {
		value := bytes.Repeat([]byte{0xab}, size)
		proposal := quepaxa.Proposal{ProposerID: "n1", Hash: sha256.Sum256(value), Value: value}
		decision := quepaxa.Decision{Slot: 3, Step: 1, ConfigID: 1, Proposal: proposal, Summaries: []quepaxa.Summary{
			{RecorderID: "n1", Step: 1, FirstCurrent: &proposal},
			{RecorderID: "n2", Step: 1, FirstCurrent: &proposal},
		}}
		if !bytes.Equal(detached(decision), transport.encodeLearnedFrame(decision)) {
			b.Fatalf("Learned frame differs for %d bytes", size)
		}
		for _, tc := range []struct {
			name string
			pack func(quepaxa.Decision) []byte
		}{
			{"detached", detached},
			{"owned", transport.encodeLearnedFrame},
		} {
			b.Run(fmt.Sprintf("%d/%s", size, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(size))
				for b.Loop() {
					tc.pack(decision)
				}
			})
		}
	}
}
