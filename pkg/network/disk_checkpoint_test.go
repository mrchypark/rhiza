package network

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestFetchDiskCheckpointVoterAndBounds(t *testing.T) {
	peers := newForegroundAPIPeers(t, t.TempDir())
	client := peers.transports[0]
	server := peers.servers["n2"]
	ctx := t.Context()
	request := bytes.Repeat([]byte{3}, maxDiskCheckpointRequest)
	if _, err := client.FetchDiskCheckpoint(ctx, "n2", request); err == nil {
		t.Fatal("unconfigured server disclosed checkpoint")
	}
	chunk := bytes.Repeat([]byte{0x6d}, MaxDiskCheckpointResponse)
	server.SetDiskCheckpointFetch(func(_ context.Context, sender quepaxa.NodeID, got []byte) ([]byte, error) {
		if sender != "n1" || !bytes.Equal(got, request) {
			return nil, errors.New("unexpected client or request")
		}
		return chunk, nil
	})
	got, err := client.FetchDiskCheckpoint(ctx, "n2", request)
	if err != nil || !bytes.Equal(got, chunk) {
		t.Fatalf("maximum chunk: got %d bytes, %v", len(got), err)
	}
	admin := client.request(peerfb.OperationFetchDiskCheckpoint)
	admin.AdminToken = "foreground-admin"
	admin.Value = request
	if _, err := peers.peerServers[1].handle(ctx, nil, admin); err == nil {
		t.Fatal("admin token alone authorized disk transfer")
	}
	for _, id := range []quepaxa.NodeID{"n1", "unknown"} {
		if _, err := client.FetchDiskCheckpoint(ctx, id, request); err == nil {
			t.Fatalf("accepted source %q", id)
		}
	}
	if _, err := client.FetchDiskCheckpoint(ctx, "n2", make([]byte, maxDiskCheckpointRequest+1)); err == nil {
		t.Fatal("accepted oversized request")
	}
	server.SetDiskCheckpointFetch(func(context.Context, quepaxa.NodeID, []byte) ([]byte, error) {
		return make([]byte, MaxDiskCheckpointResponse+1), nil
	})
	if _, err := client.FetchDiskCheckpoint(ctx, "n2", request); err == nil {
		t.Fatal("accepted oversized response")
	}
}
