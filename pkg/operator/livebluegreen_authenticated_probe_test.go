package operator

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// This exercises the actual Rhiza HTTP recovery handler and the operator's
// nonce/HMAC probe, not the package-private callback used by fixture tests.
func TestLiveBlueGreenOperatorProbeAuthenticatesRealHTTP(t *testing.T) {
	mode := "ok"
	s := network.NewServer(nil, nil, "cluster", false, nil)
	defer s.Close()
	s.SetRecoveryArchive("private-token", func(context.Context) error { return nil })
	s.SetVoterRecoveryStatus(func(context.Context) network.VoterRecoveryStatus {
		cluster, node := "cluster", "node"
		if mode == "wrong-cluster" {
			cluster = "other"
		}
		if mode == "wrong-node" {
			node = "other"
		}
		return network.VoterRecoveryStatus{ClusterID: cluster, NodeID: node, Ready: true, Quorum: true}
	})
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, r)
		if rec.Code != http.StatusOK {
			w.WriteHeader(rec.Code)
			return
		}
		var value network.RecoveryProbe
		if err := json.Unmarshal(rec.Body.Bytes(), &value); err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		if mode == "bad-mac" {
			value.MAC = "00"
		}
		if mode == "wrong-nonce" {
			value.Nonce = "replayed"
		}
		_ = json.NewEncoder(w).Encode(value)
	}))
	defer httpServer.Close()
	host, portText, err := net.SplitHostPort(httpServer.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	pod := object{"status": object{"podIP": host}, "spec": object{"containers": []any{object{"ports": []any{object{"name": "http", "containerPort": port}}}}}}
	probe := defaultV1Alpha2RecoveryProbe(httpServer.Client())
	for _, tc := range []struct {
		name, token string
		ok          bool
	}{
		{"ok", "private-token", true}, {"wrong-cluster", "private-token", false}, {"wrong-node", "private-token", false}, {"bad-mac", "private-token", false}, {"wrong-nonce", "private-token", false}, {"ok", "wrong-token", false},
	} {
		mode = tc.name
		_, ok := probe(t.Context(), pod, types.ClusterID("cluster"), quepaxa.NodeID("node"), tc.token)
		if ok != tc.ok {
			t.Fatalf("mode=%s accepted=%v", tc.name, ok)
		}
	}
}
