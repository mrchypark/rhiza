package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/mrchypark/rhiza/pkg/operator"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// sqlCredentialMinBytes is a minimum encoded-token length, not a guarantee of
// entropy. Provisioners must generate cryptographically random credentials.
const sqlCredentialMinBytes = 32
const sqlCredentialMaxBytes = 4096

// scopedSQLHandler is the credential-scoped reference-host handler.
func scopedSQLHandler(host *managedsql.Host, adminToken, sqlToken string) (http.Handler, error) {
	return scopedSQLHandlerWithCheck(host, adminToken, sqlToken, nil)
}

func scopedSQLHandlerWithCheck(host *managedsql.Host, adminToken, sqlToken string, check func(context.Context) error) (http.Handler, error) {
	if host == nil || !validScopedCredential(adminToken) || !validScopedCredential(sqlToken) || len(sqlToken) < sqlCredentialMinBytes {
		return nil, errors.New("invalid scoped credentials")
	}
	adminHash, sqlHash := sha256.Sum256([]byte(adminToken)), sha256.Sum256([]byte(sqlToken))
	if subtle.ConstantTimeCompare(adminHash[:], sqlHash[:]) == 1 {
		return nil, errors.New("invalid scoped credentials")
	}
	admin, err := managedHandler(host, adminToken)
	if err != nil {
		return nil, err
	}
	sqlMux := http.NewServeMux()
	registerManagedSQLV1(sqlMux, host)
	registerManagedSQLBatchV1(sqlMux, host)
	registerScopedSQLManagement(sqlMux, host)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values("Authorization")
		if len(values) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		gotHash := sha256.Sum256([]byte(values[0]))
		adminBearer := sha256.Sum256([]byte("Bearer " + adminToken))
		sqlBearer := sha256.Sum256([]byte("Bearer " + sqlToken))
		isAdmin := subtle.ConstantTimeCompare(gotHash[:], adminBearer[:])
		isSQL := subtle.ConstantTimeCompare(gotHash[:], sqlBearer[:])
		if isAdmin == 1 {
			admin.ServeHTTP(w, r)
			return
		}
		if isSQL != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Check the original escaped path before ServeMux can normalize or redirect.
		if r.Method != http.MethodPost || r.URL.RawQuery != "" || r.URL.EscapedPath() != r.URL.Path || !scopedSQLPath(r.URL.Path) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if check != nil && check(r.Context()) != nil {
			http.Error(w, "operation unavailable", http.StatusServiceUnavailable)
			return
		}
		sqlMux.ServeHTTP(w, r)
	}), nil
}

// guardSQLCredentialCheck rechecks both the projected bytes and Kubernetes
// Secret identity; a successful read is not a lease and cannot rule out a
// deletion racing immediately after the check.
func guardSQLCredentialCheck(k *operator.Kubernetes, profile operator.V1Alpha2RuntimeProfile, path, original string) func(context.Context) error {
	return func(ctx context.Context) error {
		invalid := errors.New("unverified SQL credential")
		if profile.GuardOnly == nil || profile.GuardOnly.SQLSecret == nil {
			return invalid
		}
		file, err := os.Open(path)
		if err != nil {
			return invalid
		}
		data, readErr := io.ReadAll(io.LimitReader(file, sqlCredentialMaxBytes+1))
		closeErr := file.Close()
		originalHash := sha256.Sum256([]byte(original))
		currentHash := sha256.Sum256(data)
		want, digestErr := hex.DecodeString(profile.GuardOnly.SQLSecret.SHA256)
		if readErr != nil || closeErr != nil || digestErr != nil || len(data) < sqlCredentialMinBytes || len(data) > sqlCredentialMaxBytes || subtle.ConstantTimeCompare(originalHash[:], currentHash[:]) != 1 || subtle.ConstantTimeCompare(currentHash[:], want) != 1 {
			return invalid
		}
		if err := operator.VerifyGuardSQLSecret(ctx, k, *profile.GuardOnly.SQLSecret, profile.ProfileSecretName, profile.Storage.AdminToken); err != nil {
			return invalid
		}
		return nil
	}
}

func readGuardSQLToken(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("unverified SQL credential")
	}
	data, readErr := io.ReadAll(io.LimitReader(f, sqlCredentialMaxBytes+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil || len(data) < sqlCredentialMinBytes || len(data) > sqlCredentialMaxBytes || !validScopedCredential(string(data)) {
		return "", errors.New("unverified SQL credential")
	}
	return string(data), nil
}

func validScopedCredential(s string) bool {
	return operator.ValidGuardBearerToken(s)
}

func scopedSQLPath(path string) bool {
	switch path {
	case "/v1/sql/query", "/v1/sql/execute", "/v1/sql/migrate", "/v1/sql/status", "/v1/sql/recover", "/v1/sql/query-batch":
		return true
	default:
		return false
	}
}

func registerScopedSQLManagement(mux *http.ServeMux, host *managedsql.Host) {
	mux.HandleFunc("/v1/sql/migrate", func(w http.ResponseWriter, r *http.Request) {
		var req *struct {
			Migrations *[]managedsql.Migration `json:"migrations"`
		}
		if !sqlV1Decode(w, r, &req) {
			return
		}
		if req == nil || req.Migrations == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if err := host.Migrate(r.Context(), *req.Migrations); err != nil {
			// A plan is not atomic; do not classify the error as an outcome.
			managedOperationUnavailable(w, "unknown", errors.New("migration outcome unknown"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/sql/status", func(w http.ResponseWriter, r *http.Request) {
		var req *network.RequestStatusRequest
		if !sqlV1Decode(w, r, &req) {
			return
		}
		if req == nil || req.Kind != "sql" || req.RequestID == "" {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		result, err := host.RequestStatus(r.Context(), *req)
		if err != nil {
			managedOperationUnavailable(w, "request-status", err)
			return
		}
		// This is a local retained-history observation, not a commit proof.
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(result)
	})
}
