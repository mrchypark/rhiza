//go:build rhiza_local_testhooks

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestHARoleEndpointOptInAndAuthentication(t *testing.T) {
	for _, optIn := range []string{"", "true", "1"} {
		t.Run("opt-in="+optIn, func(t *testing.T) {
			t.Setenv("RHIZA_TEST_HA_ROLE", optIn)
			handler, err := managedHandler(&managedsql.Host{}, "private-admin")
			if err != nil {
				t.Fatal(err)
			}
			for _, auth := range []string{"", "Bearer wrong", "Bearer private-admin"} {
				for _, method := range []string{http.MethodGet, http.MethodPost} {
					request := httptest.NewRequest(method, "/debug/ha-role", nil)
					request.Header.Set("Authorization", auth)
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, request)
					want := http.StatusUnauthorized
					if auth == "Bearer private-admin" {
						want = http.StatusNotFound
						if optIn == "1" {
							want = http.StatusServiceUnavailable
							if method != http.MethodGet {
								want = http.StatusMethodNotAllowed
							}
						}
					}
					if response.Code != want || strings.Contains(response.Body.String(), "private-admin") {
						t.Fatalf("%s: status %d, want %d", method, response.Code, want)
					}
				}
			}
		})
	}
}

func TestHARoleEndpointActualManagedCore(t *testing.T) {
	t.Setenv("RHIZA_TEST_HA_ROLE", "1")
	_, cfg, server, _, _ := managedHTTPQuorum(t)
	request, err := http.NewRequest(http.MethodGet, server.URL+"/debug/ha-role", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer private-admin")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("observation status %d", response.StatusCode)
	}
	var fields map[string]json.RawMessage
	if err := json.NewDecoder(response.Body).Decode(&fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 5 {
		t.Fatal("unexpected observation fields")
	}
	for _, field := range []string{"node_id", "config_id", "tip", "next_slot", "proposer_order"} {
		if _, ok := fields[field]; !ok {
			t.Fatal("missing snake_case field", field)
		}
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var observed quepaxa.HARoleObservation
	if err := json.Unmarshal(raw, &observed); err != nil {
		t.Fatal(err)
	}
	if observed.NodeID != quepaxa.NodeID(cfg.Runtime.NodeID) || observed.NextSlot != observed.Tip+1 || len(observed.ProposerOrder) != len(cfg.Runtime.Members) {
		t.Fatalf("incorrect actual role snapshot: %+v", observed)
	}
	members := map[quepaxa.NodeID]bool{}
	for _, member := range cfg.Runtime.Members {
		members[member.ID] = true
	}
	for _, id := range observed.ProposerOrder {
		if !members[id] {
			t.Fatal("foreign or duplicate proposer", id)
		}
		delete(members, id)
	}
}
