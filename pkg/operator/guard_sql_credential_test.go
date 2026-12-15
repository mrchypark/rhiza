package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGuardedSQLSecretPointInTimeValidation(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "immutable": true, "metadata": map[string]any{"name": "sql-only", "namespace": "ns", "uid": "uid-1"}, "data": map[string][]byte{"token": []byte(token)}}
	status := 200
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/api/v1/namespaces/ns/secrets/sql-only" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if status != 200 {
			http.Error(w, "private sentinel", status)
			return
		}
		_ = json.NewEncoder(w).Encode(secret)
	}))
	t.Cleanup(server.Close)
	kube := profileTestKube(t, server, "ns")
	digest := sha256.Sum256([]byte(token))
	binding := V1Alpha2GuardSQLSecret{Name: "sql-only", Key: "token", UID: "uid-1", SHA256: hex.EncodeToString(digest[:])}
	check := func(ok bool) {
		t.Helper()
		err := verifyGuardedSQLSecret(context.Background(), kube, binding, "runtime", "admin")
		if (err == nil) != ok {
			t.Fatalf("verified=%t error=%v", ok, err)
		}
		if err != nil && (strings.Contains(err.Error(), token) || strings.Contains(err.Error(), "sentinel")) {
			t.Fatal("error leaked credential or server response")
		}
	}
	check(true)
	meta := secret["metadata"].(map[string]any)
	meta["uid"] = "recreated"
	check(false)
	meta["uid"] = "uid-1"
	secret["immutable"] = false
	check(false)
	secret["immutable"] = true
	meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	check(false)
	delete(meta, "deletionTimestamp")
	secret["data"] = map[string][]byte{"token": []byte(token), "admin": []byte("secret")}
	check(false)
	secret["data"] = map[string][]byte{"token": []byte(strings.Repeat("x", 32))}
	check(false)
	secret["data"] = map[string][]byte{"token": []byte(token)}
	if err := verifyGuardedSQLSecret(context.Background(), kube, binding, "runtime", token); err == nil {
		t.Fatal("admin token reused")
	}
	if err := verifyGuardedSQLSecret(context.Background(), kube, binding, "sql-only", "admin"); err == nil {
		t.Fatal("runtime secret reused")
	}
	status = 503
	check(false)
}
