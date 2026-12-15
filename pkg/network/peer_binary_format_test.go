package network

import (
	"testing"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
)

func TestBinaryPeerRejectsPreviousMagic(t *testing.T) {
	const old = 0x52485a41
	request := encodePeerRequest(&peerfb.RequestT{Operation: peerfb.OperationStageValue, Value: []byte("value")})
	if got, err := decodePeerRequest(request); err != nil || string(got.Value) != "value" {
		t.Fatal("request round trip", err)
	}
	if !peerfb.GetRootAsRequest(request, 0).MutateMagic(old) {
		t.Fatal("missing request marker")
	}
	if got, err := decodePeerRequest(request); err == nil || got != nil {
		t.Fatal("accepted old request")
	}
	response := encodePeerResponse(&peerfb.ResponseT{Value: []byte("reply")})
	if got, err := decodePeerResponse(response); err != nil || string(got.Value) != "reply" {
		t.Fatal("response round trip", err)
	}
	if !peerfb.GetRootAsResponse(response, 0).MutateMagic(old) {
		t.Fatal("missing response marker")
	}
	if got, err := decodePeerResponse(response); err == nil || got != nil {
		t.Fatal("accepted old response")
	}
}
