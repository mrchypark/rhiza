package operator

import (
	"encoding/json"
	"net/http"
	"strings"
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
