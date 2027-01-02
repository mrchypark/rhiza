package operator

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func TestLiveDrainExchange(t *testing.T) {
	op := strings.Repeat("a", 64)
	for _, mode := range []string{"ack", "resume", "wrong operation", "changed UID", "stale source", "CAS conflict", "wrong ack", "missing target"} {
		t.Run(mode, func(t *testing.T) {
			meta := object{"name": "sql-handoff", "namespace": "ns", "uid": "gate", "resourceVersion": "1"}
			data := object{"serviceUID": "service", "sourceUID": "blue"}
			cm := object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": data}
			if mode == "resume" || mode == "wrong operation" {
				data["targetUID"], data["phase"], data["operation"], data["ack"] = "green", "drain", op, op
				if mode == "wrong operation" {
					data["operation"] = strings.Repeat("b", 64)
				}
			}
			if mode == "stale source" {
				data["sourceUID"] = "unrelated"
			}
			puts := 0
			k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/api/v1/namespaces/ns/configmaps/sql-handoff" {
					t.Fatal(r.URL.Path)
				}
				if r.Method == http.MethodGet {
					return phase2Response(200, string(mustMarshal(cm))), nil
				}
				puts++
				var body object
				if puts != 1 || r.Method != http.MethodPut || json.NewDecoder(r.Body).Decode(&body) != nil ||
					nested(body, "metadata", "resourceVersion") != "1" || nested(body, "data", "phase") != "drain" ||
					nested(body, "data", "operation") != op || nested(body, "data", "targetUID") != "green" ||
					nested(body, "data", "ack") != nil {
					t.Fatalf("invalid drain request: %v", body)
				}
				if mode == "CAS conflict" {
					return phase2Response(409, "{}"), nil
				}
				cm = body
				asObject(cm["data"])["ack"] = op
				switch mode {
				case "changed UID":
					asObject(cm["metadata"])["uid"] = "replaced"
				case "wrong ack":
					asObject(cm["data"])["ack"] = "wrong"
				case "missing target":
					delete(asObject(cm["data"]), "targetUID")
				}
				return phase2Response(200, "{}"), nil
			}).Kube
			err := drainLiveGateway(t.Context(), k, "sql", "service", "blue", "green", op)
			if (err == nil) != (mode == "ack" || mode == "resume") {
				t.Fatalf("drain result: %v", err)
			}
			if (mode == "resume" || mode == "wrong operation" || mode == "stale source") && puts != 0 {
				t.Fatal("changed existing handoff")
			}
		})
	}
}

func TestHasLiveHandoffConfigMap(t *testing.T) {
	k404 := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		return phase2Response(http.StatusNotFound, `{}`), nil
	}).Kube
	exists, err := hasLiveHandoffConfigMap(t.Context(), k404, "sql")
	if err != nil || exists {
		t.Fatalf("expected (false, nil) on 404, got (%v, %v)", exists, err)
	}

	k200 := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		return phase2Response(http.StatusOK, `{"kind":"ConfigMap"}`), nil
	}).Kube
	exists, err = hasLiveHandoffConfigMap(t.Context(), k200, "sql")
	if err != nil || !exists {
		t.Fatalf("expected (true, nil) on 200, got (%v, %v)", exists, err)
	}
}

func TestDrainAndNotifyLiveSourcePods(t *testing.T) {
	op := strings.Repeat("c", 64)
	const token = "secret-admin"
	var drains, handoffs atomic.Int32
	var rejectSecond atomic.Bool

	makeMockPod := func(name string, reject bool) (*httptest.Server, object) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			switch r.URL.Path {
			case "/recovery/drain":
				if reject && rejectSecond.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				drains.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"drained":true,"operation":"` + op + `","phase":"drained"}`))
			case "/recovery/handoff":
				var body struct {
					Operation string   `json:"operation"`
					TargetUID string   `json:"targetUID"`
					Targets   []string `json:"targets"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Operation != op || body.TargetUID != "green-uid" || len(body.Targets) != 1 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				handoffs.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"handedOff":true}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		host, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
		port, _ := strconv.Atoi(portStr)
		pod := object{
			"metadata": object{"name": name},
			"spec": object{
				"containers": []any{object{
					"name":  "app",
					"ports": []any{object{"name": "http", "containerPort": port, "protocol": "TCP"}},
				}},
			},
			"status": object{
				"phase": "Running",
				"podIP": host,
				"containerStatuses": []any{object{
					"name":  "app",
					"state": object{"running": object{}},
				}},
			},
		}
		return srv, pod
	}

	s1, p1 := makeMockPod("blue-0", false)
	defer s1.Close()
	s2, p2 := makeMockPod("blue-1", true)
	defer s2.Close()
	sGreen, pGreen := makeMockPod("green-0", false)
	defer sGreen.Close()

	// 1. All running pods drain successfully.
	if err := drainLiveSourcePods(t.Context(), http.DefaultClient, []object{p1, p2}, token, op, "green-uid"); err != nil {
		t.Fatalf("expected parallel drain success, got %v", err)
	}
	if drains.Load() != 2 {
		t.Fatalf("expected 2 pod drains, got %d", drains.Load())
	}

	// 2. If any running pod fails drain, drainLiveSourcePods must fail-closed.
	rejectSecond.Store(true)
	if err := drainLiveSourcePods(t.Context(), http.DefaultClient, []object{p1, p2}, token, op, "green-uid"); err == nil {
		t.Fatal("expected drain failure when one pod rejects")
	}

	// 3. notifyLiveSourcePodsHandoff delivers verified Green targets to all Blue pods.
	if err := notifyLiveSourcePodsHandoff(t.Context(), http.DefaultClient, []object{p1, p2}, []object{pGreen}, token, op, "green-uid"); err != nil {
		t.Fatalf("expected handoff notify success, got %v", err)
	}
	if handoffs.Load() != 2 {
		t.Fatalf("expected 2 handoff notifications, got %d", handoffs.Load())
	}
}
