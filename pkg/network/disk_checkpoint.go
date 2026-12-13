package network

import (
	"context"
	"fmt"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// MaxDiskCheckpointResponse leaves space for the authenticated response
// envelope. Each request identifies a manifest or one bounded snapshot chunk.
const MaxDiskCheckpointResponse = maxPeerFrame / 2

const maxDiskCheckpointRequest = 73

// SetDiskCheckpointFetch enables checkpoint reads for authenticated voters.
// A nil handler (the default) refuses all requests.
func (s *Server) SetDiskCheckpointFetch(fetch func(context.Context, quepaxa.NodeID, []byte) ([]byte, error)) {
	s.proposeMu.Lock()
	s.diskCheckpointFetch = fetch
	s.proposeMu.Unlock()
}

func (s *Server) fetchDiskCheckpoint(ctx context.Context, from quepaxa.NodeID, request []byte) ([]byte, error) {
	if len(request) > maxDiskCheckpointRequest || from == s.core.NodeID() {
		return nil, fmt.Errorf("invalid disk checkpoint request")
	}
	s.proposeMu.Lock()
	fetch := s.diskCheckpointFetch
	s.proposeMu.Unlock()
	if fetch == nil {
		return nil, fmt.Errorf("disk checkpoint transfer disabled")
	}
	value, err := fetch(ctx, from, request)
	if err != nil {
		return nil, err
	}
	if len(value) > MaxDiskCheckpointResponse {
		return nil, fmt.Errorf("disk checkpoint response exceeds chunk limit")
	}
	return value, nil
}

// FetchDiskCheckpoint reads one bounded response from a specific voter.
// The caller verifies the complete image against its certified checkpoint.
func (t *Transport) FetchDiskCheckpoint(ctx context.Context, from quepaxa.NodeID, request []byte) ([]byte, error) {
	if _, ok := t.members[from]; !ok || from == "" || from == t.localID || len(request) > maxDiskCheckpointRequest {
		return nil, fmt.Errorf("invalid disk checkpoint request")
	}
	req := t.request(peerfb.OperationFetchDiskCheckpoint)
	req.Value = request
	response, err := t.call(ctx, from, req)
	if err != nil {
		return nil, err
	}
	if response == nil || response.ErrorCode != 0 || response.ClusterId != string(t.clusterID) ||
		response.ConfigId != uint64(t.configID) || response.ProposerId != string(from) ||
		len(response.Value) > MaxDiskCheckpointResponse {
		return nil, fmt.Errorf("invalid disk checkpoint response")
	}
	return response.Value, nil
}
