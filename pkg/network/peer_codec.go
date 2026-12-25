package network

//go:generate flatc --go --gen-object-api -o . peer.fbs

import (
	"encoding/binary"
	"fmt"
	"sync"

	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const (
	peerWireMagic         uint32 = 0x52485a42
	maxPeerFrame                 = 1 << 20
	maxPooledFBBuilderCap        = 256 << 10
	maxPooledReadFrameCap        = 64 << 10
)

var fbBuilderPool = sync.Pool{
	New: func() any {
		return flatbuffers.NewBuilder(512)
	},
}

var frameBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4<<10)
		return &b
	},
}

func borrowFBBuilder(size int) (*flatbuffers.Builder, func()) {
	if size > maxPooledFBBuilderCap {
		return flatbuffers.NewBuilder(size), func() {}
	}
	builder := fbBuilderPool.Get().(*flatbuffers.Builder)
	if cap(builder.Bytes) < size {
		builder = flatbuffers.NewBuilder(size)
	} else {
		builder.Reset()
	}
	return builder, func() {
		if cap(builder.Bytes) <= maxPooledFBBuilderCap {
			builder.Reset()
			fbBuilderPool.Put(builder)
		}
	}
}

func requestFrameSizeHint(request *peerfb.RequestT) int {
	n := len(request.Value)
	if request.Record != nil && request.Record.Proposal != nil && len(request.Record.Proposal.Value) > n {
		n = len(request.Record.Proposal.Value)
	}
	if request.Decision != nil && request.Decision.Proposal != nil && len(request.Decision.Proposal.Value) > n {
		n = len(request.Decision.Proposal.Value)
	}
	if n >= 1024 && n <= maxPeerFrame-1024 {
		return (n + 1024 + 7) &^ 7
	}
	return 512
}

func encodePeerRequest(request *peerfb.RequestT) []byte {
	return encodePeerRequestFrame(request)[4:]
}

func encodePeerRequestFrame(request *peerfb.RequestT) []byte {
	return packPeerRequestFrame(request, requestFrameSizeHint(request))
}

// encodeLearnedHashRefFrame omits Proposal.Value (and summary values) so
// recorders that already persisted the proposal during OperationRecord can
// hydrate locally from Core.HydrateLocalValue.
func (t *Transport) encodeLearnedHashRefFrame(decision quepaxa.Decision) []byte {
	decision.Proposal.Value = nil
	return t.encodeLearnedFrame(decision)
}

// encodeLearnedFrame borrows the proposal only for synchronous packing.
// Fan-out goroutines receive an independent, immutable frame copy.
func (t *Transport) encodeLearnedFrame(decision quepaxa.Decision) []byte {
	request := t.request(peerfb.OperationLearned)
	payload := decision.Proposal.Value
	decision.Proposal.Value = nil
	request.Decision = decisionToWire(decision)
	if len(payload) != 0 { // match proposalToWire's empty-to-nil normalization
		request.Decision.Proposal.Value = payload
	}
	size := 512
	// Reserve room for ordinary quorum metadata on larger writes. This is
	// only a capacity hint; the framed writer still checks the final size.
	if n := len(payload); n >= 1024 && n <= maxPeerFrame-1024 {
		size = (n + 1024 + 7) &^ 7
	}
	return packPeerRequestFrame(request, size)
}

func packPeerRequestFrame(request *peerfb.RequestT, size int) []byte {
	builder, release := borrowFBBuilder(size)
	defer release()
	request.Magic = peerWireMagic
	offset := request.Pack(builder)
	peerfb.FinishRequestBuffer(builder, offset)
	payload := builder.FinishedBytes()
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

func packPeerRequestFrameWith(request *peerfb.RequestT, size int, fn func([]byte) error) error {
	builder, release := borrowFBBuilder(size)
	defer release()
	request.Magic = peerWireMagic
	offset := request.Pack(builder)
	peerfb.FinishRequestBuffer(builder, offset)
	return fn(peerFrame(builder))
}

func packPeerResponseFrameWith(response *peerfb.ResponseT, size int, fn func([]byte) error) error {
	builder, release := borrowFBBuilder(size)
	defer release()
	response.Magic = peerWireMagic
	offset := response.Pack(builder)
	peerfb.FinishResponseBuffer(builder, offset)
	return fn(peerFrame(builder))
}

// FlatBuffers builds backwards. When the unused prefix before FinishedBytes is
// at least 4 bytes, it carries the big-endian QUIC length prefix in place.
func peerFrame(builder *flatbuffers.Builder) []byte {
	payload := builder.FinishedBytes()
	var frame []byte
	if builder.Head() >= 4 {
		frame = builder.Bytes[builder.Head()-4:]
	} else {
		frame = make([]byte, 4+len(payload))
		copy(frame[4:], payload)
	}
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	return frame
}

func decodePeerRequest(data []byte) (request *peerfb.RequestT, err error) {
	if len(data) < 8 || len(data) > maxPeerFrame || !peerfb.RequestBufferHasIdentifier(data) {
		return nil, fmt.Errorf("invalid peer frame")
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			request = nil
			err = fmt.Errorf("invalid peer frame: %v", recovered)
		}
	}()
	// Cap the slice so an accessor cannot read past the logical frame, then
	// bound what UnPack may materialize before it runs.
	data = data[:len(data):len(data)]
	if err := peerRequestBounds(data); err != nil {
		return nil, fmt.Errorf("invalid peer frame: %w", err)
	}
	request = peerfb.GetRootAsRequest(data, 0).UnPack()
	if request.Magic != peerWireMagic {
		return nil, fmt.Errorf("invalid peer frame marker")
	}
	return request, nil
}

func encodePeerResponse(response *peerfb.ResponseT) []byte {
	return encodePeerResponseFrame(response)[4:]
}

func encodePeerResponseFrame(response *peerfb.ResponseT) []byte {
	builder, release := borrowFBBuilder(512)
	defer release()
	response.Magic = peerWireMagic
	offset := response.Pack(builder)
	peerfb.FinishResponseBuffer(builder, offset)
	payload := builder.FinishedBytes()
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

func decodePeerResponse(data []byte) (response *peerfb.ResponseT, err error) {
	if len(data) < 4 || len(data) > maxPeerFrame {
		return nil, fmt.Errorf("invalid peer response")
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			response = nil
			err = fmt.Errorf("invalid peer response: %v", recovered)
		}
	}()
	data = data[:len(data):len(data)]
	if err := peerResponseBounds(data); err != nil {
		return nil, fmt.Errorf("invalid peer response: %w", err)
	}
	response = peerfb.GetRootAsResponse(data, 0).UnPack()
	if response.Magic != peerWireMagic {
		return nil, fmt.Errorf("invalid peer response marker")
	}
	if response.Error != "" {
		return response, fmt.Errorf("peer rejected request: %s", response.Error)
	}
	return response, nil
}

func proposalToWire(value quepaxa.Proposal) *peerfb.ProposalT {
	return &peerfb.ProposalT{
		Priority: append([]byte(nil), value.Priority[:]...), ProposerId: string(value.ProposerID),
		Hash: append([]byte(nil), value.Hash[:]...), Value: append([]byte(nil), value.Value...),
	}
}

func proposalFromWire(value *peerfb.ProposalT) (quepaxa.Proposal, error) {
	if value == nil || len(value.Priority) != 32 || len(value.Hash) != 32 || value.ProposerId == "" {
		return quepaxa.Proposal{}, fmt.Errorf("invalid proposal")
	}
	result := quepaxa.Proposal{ProposerID: quepaxa.NodeID(value.ProposerId), Value: append([]byte(nil), value.Value...)}
	copy(result.Priority[:], value.Priority)
	copy(result.Hash[:], value.Hash)
	return result, nil
}

func summaryToWire(value quepaxa.Summary) *peerfb.SummaryT {
	return wireSummary(value, true)
}

func wireSummary(value quepaxa.Summary, includeValue bool) *peerfb.SummaryT {
	result := &peerfb.SummaryT{RecorderId: string(value.RecorderID), Step: uint64(value.Step)}
	if value.ReconfigurationID != (quepaxa.ValueHash{}) {
		result.ReconfigurationId = append([]byte(nil), value.ReconfigurationID[:]...)
	}
	encode := func(p *quepaxa.Proposal) *peerfb.ProposalT {
		if p == nil {
			return nil
		}
		proposal := *p
		if !includeValue {
			proposal.Value = nil
		}
		return proposalToWire(proposal)
	}
	result.FirstCurrent = encode(value.FirstCurrent)
	result.AggregatePrior = encode(value.AggregatePrior)
	return result
}

func summaryFromWire(value *peerfb.SummaryT) (quepaxa.Summary, error) {
	if value == nil || value.RecorderId == "" {
		return quepaxa.Summary{}, fmt.Errorf("invalid summary")
	}
	if len(value.ReconfigurationId) != 0 && len(value.ReconfigurationId) != 32 {
		return quepaxa.Summary{}, fmt.Errorf("invalid summary reconfiguration ID")
	}
	result := quepaxa.Summary{RecorderID: quepaxa.NodeID(value.RecorderId), Step: quepaxa.Step(value.Step)}
	copy(result.ReconfigurationID[:], value.ReconfigurationId)
	if value.FirstCurrent != nil {
		proposal, err := proposalFromWire(value.FirstCurrent)
		if err != nil {
			return quepaxa.Summary{}, err
		}
		result.FirstCurrent = &proposal
	}
	if value.AggregatePrior != nil {
		proposal, err := proposalFromWire(value.AggregatePrior)
		if err != nil {
			return quepaxa.Summary{}, err
		}
		result.AggregatePrior = &proposal
	}
	return result, nil
}

func decisionToWire(value quepaxa.Decision) *peerfb.DecisionT {
	summaries := make([]*peerfb.SummaryT, len(value.Summaries))
	for i := range value.Summaries {
		summaries[i] = wireSummary(value.Summaries[i], false)
	}
	return &peerfb.DecisionT{Slot: uint64(value.Slot), Step: uint64(value.Step), ConfigId: uint64(value.ConfigID), Proposal: proposalToWire(value.Proposal), Summaries: summaries}
}

func decisionFromWire(value *peerfb.DecisionT) (quepaxa.Decision, error) {
	if value == nil || value.Slot == 0 {
		return quepaxa.Decision{}, fmt.Errorf("invalid decision")
	}
	proposal, err := proposalFromWire(value.Proposal)
	if err != nil {
		return quepaxa.Decision{}, err
	}
	result := quepaxa.Decision{Slot: quepaxa.Slot(value.Slot), Step: quepaxa.Step(value.Step), ConfigID: uint(value.ConfigId), Proposal: proposal, Summaries: make([]quepaxa.Summary, len(value.Summaries))}
	for i := range value.Summaries {
		result.Summaries[i], err = summaryFromWire(value.Summaries[i])
		if err != nil {
			return quepaxa.Decision{}, err
		}
	}
	return result, nil
}

func decidedToWire(value quepaxa.DecidedValue) *peerfb.DecidedValueT {
	return &peerfb.DecidedValueT{Slot: uint64(value.Slot), Hash: append([]byte(nil), value.Hash[:]...), Value: append([]byte(nil), value.Value...), Certificate: append([]byte(nil), value.Certificate...)}
}

func decidedFromWire(value *peerfb.DecidedValueT) (quepaxa.DecidedValue, error) {
	if value == nil || value.Slot == 0 || len(value.Hash) != 32 {
		return quepaxa.DecidedValue{}, fmt.Errorf("invalid decided value")
	}
	result := quepaxa.DecidedValue{Slot: quepaxa.Slot(value.Slot), Value: append([]byte(nil), value.Value...), Certificate: append([]byte(nil), value.Certificate...)}
	copy(result.Hash[:], value.Hash)
	return result, nil
}
