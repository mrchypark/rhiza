package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/operator"
)

const testSQLToken = "0123456789abcdef0123456789abcdef"

func TestScopedSQLCredentialsAndAuthorization(t *testing.T) {
	for _, tc := range []struct{ admin, sql string }{
		{"admin", ""}, {"admin", strings.Repeat("a", 31)}, {testSQLToken, testSQLToken},
		{"", testSQLToken}, {"admin", strings.Repeat("a", 32) + "\n"},
		{"admin token", testSQLToken}, {strings.Repeat("a", 4097), testSQLToken},
	} {
		if _, err := scopedSQLHandler(&managedsql.Host{}, tc.admin, tc.sql); err == nil {
			t.Fatalf("invalid credentials accepted")
		}
	}
	h, err := scopedSQLHandler(&managedsql.Host{}, "admin", testSQLToken)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, auth, body string
		want                     int
	}{
		{"POST", "/leave-voter", testSQLToken, `{}`, 403},
		{"POST", "/recover-pending", testSQLToken, `{}`, 403},
		{"POST", "/request/recover", testSQLToken, `{}`, 403},
		{"POST", "/seal", testSQLToken, `{}`, 403},
		{"POST", "/v1/sql/execute/../leave-voter", testSQLToken, `{}`, 403},
		{"POST", "/v1/sql/%71uery", testSQLToken, `{}`, 403},
		{"POST", "/v1/sql/query?x=1", testSQLToken, `{}`, 403},
		{"GET", "/v1/sql/query", testSQLToken, `{}`, 403},
		{"POST", "/v1/sql/query", "wrong", `{}`, 401},
		{"POST", "/v1/sql/query", testSQLToken, `{"unknown":1}`, 400},
		{"POST", "/v1/sql/execute", testSQLToken, `{"unknown":1}`, 400},
		{"POST", "/v1/sql/migrate", testSQLToken, `{"unknown":1}`, 400},
		{"POST", "/v1/sql/status", testSQLToken, `{"kind":"kv","request_id":"x"}`, 400},
		{"POST", "/v1/sql/recover", testSQLToken, `{"kind":"kv","request_id":"x"}`, 400},
		{"POST", "/v1/sql/query-batch", testSQLToken, `{}`, 400},
		{"GET", "/leave-voter", "admin", ``, 405},
		{"POST", "/v1/sql/migrate", "admin", `{"unknown":1}`, 400},
		{"POST", "/v1/sql/status", "admin", `{"kind":"kv","request_id":"x"}`, 400},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s %s: got %d want %d", tc.method, tc.path, w.Code, tc.want)
		}
	}
	r := httptest.NewRequest("POST", "/v1/sql/query", strings.NewReader(`{}`))
	r.Header.Add("Authorization", "Bearer "+testSQLToken)
	r.Header.Add("Authorization", "Bearer admin")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatalf("duplicate authorization: %d", w.Code)
	}
}

func TestGuardSQLCredentialCheckFailsClosed(t *testing.T) {
	uid, apiStatus := "uid-1", 200
	secretAPI := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if apiStatus != 200 {
			w.WriteHeader(apiStatus)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Secret", "immutable": true, "metadata": map[string]any{"name": "sql-only", "namespace": "ns", "uid": uid}, "data": map[string][]byte{"token": []byte(testSQLToken)}})
	}))
	t.Cleanup(secretAPI.Close)
	dir := t.TempDir()
	projected := filepath.Join(dir, "sql-token")
	service := filepath.Join(dir, "service-token")
	if err := os.WriteFile(projected, []byte(testSQLToken), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(service, []byte("service-account"), 0600); err != nil {
		t.Fatal(err)
	}
	kube := &operator.Kubernetes{BaseURL: secretAPI.URL, Namespace: "ns", Client: secretAPI.Client(), TokenFile: service}
	digest := sha256.Sum256([]byte(testSQLToken))
	profile := operator.V1Alpha2RuntimeProfile{ProfileSecretName: "runtime", Storage: types.ExecutionConfig{AdminToken: "private-admin"}, GuardOnly: &operator.V1Alpha2GuardOnlyProfile{SQLSecret: &operator.V1Alpha2GuardSQLSecret{Name: "sql-only", Key: "token", UID: "uid-1", SHA256: hex.EncodeToString(digest[:])}}}
	host, _, _, _, _ := managedHTTPQuorum(t)
	h, err := scopedSQLHandlerWithCheck(host, "private-admin", testSQLToken, guardSQLCredentialCheck(kube, profile, projected, testSQLToken))
	if err != nil {
		t.Fatal(err)
	}
	check := func(path, body string, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+testSQLToken)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s got %d want %d", path, w.Code, want)
		}
	}
	check("/v1/sql/query", `{"sql":"SELECT 1","consistency":"linearizable"}`, 200)
	check("/leave-voter", `{}`, 403)
	uid = "replaced"
	check("/v1/sql/query", `{"sql":"SELECT 1"}`, 503)
	uid = "uid-1"
	apiStatus = 403
	check("/v1/sql/query", `{"sql":"SELECT 1"}`, 503)
	apiStatus = 200
	if err := os.WriteFile(projected, []byte(strings.Repeat("z", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	check("/v1/sql/query", `{"sql":"SELECT 1"}`, 503)
	if err := os.Remove(projected); err != nil {
		t.Fatal(err)
	}
	check("/v1/sql/query", `{"sql":"SELECT 1"}`, 503)
}

func TestScopedSQLManagementWithManagedHost(t *testing.T) {
	host, _, _, _, _ := managedHTTPQuorum(t)
	h, err := scopedSQLHandler(host, "private-admin", testSQLToken)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	post := func(path string, payload any) (int, []byte) {
		t.Helper()
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest("POST", server.URL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testSQLToken)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, data
	}
	plan := map[string]any{"migrations": []any{map[string]any{"version": 1, "name": "init", "statements": []any{map[string]any{"sql": "CREATE TABLE scoped_values (n INTEGER)"}}}}}
	if status, body := post("/v1/sql/migrate", plan); status != 204 || len(body) != 0 {
		t.Fatalf("migration: %d %s", status, body)
	}
	write := map[string]any{"request_id": "scoped-write", "sql": "INSERT INTO scoped_values VALUES (?)", "args": []any{map[string]any{"type": "int64", "value": "9007199254740993"}}}
	if status, body := post("/v1/sql/execute", write); status != 200 {
		t.Fatalf("write: %d %s", status, body)
	}
	if status, body := post("/v1/sql/status", map[string]any{"kind": "sql", "request_id": "scoped-write"}); status != 200 || !bytes.Contains(body, []byte(`"state":"committed"`)) {
		t.Fatalf("status: %d %s", status, body)
	}
	if status, body := post("/v1/sql/status", map[string]any{"kind": "sql", "request_id": "never-seen"}); status != 200 || !bytes.Contains(body, []byte(`"state":"unknown_or_expired"`)) {
		t.Fatalf("unknown status: %d %s", status, body)
	}
}
