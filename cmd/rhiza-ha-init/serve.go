package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func managedConfig(ctx context.Context, kube *operator.Kubernetes, ref operator.V1Alpha2ClusterRef, podName, podUID, identityPath, handoffPath string, profile operator.V1Alpha2RuntimeProfile) (managedsql.Config, error) {
	return managedbootstrap.ManagedConfig(ctx, kube, ref, podName, podUID, identityPath, handoffPath, profile)
}

func managedRuntimeConfig(ctx context.Context, kube *operator.Kubernetes, ref operator.V1Alpha2ClusterRef, podUID, identityPath string, profile operator.V1Alpha2RuntimeProfile, plan operator.V1Alpha2BootstrapPlan) (managedsql.Config, error) {
	return managedbootstrap.ManagedRuntimeConfig(ctx, kube, ref, podUID, identityPath, profile, plan)
}

func serveManaged(ctx context.Context, cfg managedsql.Config, listen string) (resultErr error) {
	return serveManagedWithTLS(ctx, cfg, listen, managedTLSPaths{})
}

func serveManagedWithTLS(ctx context.Context, cfg managedsql.Config, listen string, paths managedTLSPaths) (resultErr error) {
	return serveManagedWithAuth(ctx, cfg, listen, paths, nil)
}

type guardedSQLAuth struct {
	kube    *operator.Kubernetes
	profile operator.V1Alpha2RuntimeProfile
}

func serveManagedGuarded(ctx context.Context, cfg managedsql.Config, listen string, paths managedTLSPaths, kube *operator.Kubernetes, profile operator.V1Alpha2RuntimeProfile) error {
	if !cfg.ExperimentalGenerationGuard || kube == nil || profile.GuardOnly == nil || profile.GuardOnly.SQLSecret == nil || subtle.ConstantTimeCompare([]byte(cfg.Runtime.AdminToken), []byte(profile.Storage.AdminToken)) != 1 {
		return errors.New("guarded SQL credential binding required")
	}
	return serveManagedWithAuth(ctx, cfg, listen, paths, &guardedSQLAuth{kube, profile})
}

func serveManagedWithAuth(ctx context.Context, cfg managedsql.Config, listen string, paths managedTLSPaths, auth *guardedSQLAuth) (resultErr error) {
	host, err := managedsql.Open(ctx, cfg)
	if host != nil {
		defer func() { resultErr = errors.Join(resultErr, host.Close()) }()
	}
	if err != nil {
		return err
	}
	var handler http.Handler
	if auth == nil {
		handler, err = managedHandler(host, cfg.Runtime.AdminToken)
	} else {
		path := operator.V1Alpha2GuardSQLSecretPath + "/token"
		token, readErr := readGuardSQLToken(path)
		if readErr != nil {
			return readErr
		}
		check := guardSQLCredentialCheck(auth.kube, auth.profile, path, token)
		if err := check(ctx); err != nil {
			return err
		}
		handler, err = scopedSQLHandlerWithCheck(host, cfg.Runtime.AdminToken, token, check)
	}
	if err != nil {
		return err
	}
	if cfg.ExperimentalGenerationGuard {
		handler = guardProbeHandler(handler, cfg, host.Query)
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	if paths.enabled() {
		config, err := newManagedServerTLSConfig(paths)
		if err != nil {
			_ = listener.Close()
			return err
		}
		listener = tls.NewListener(listener, config)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second}
	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()
	repairDone := make(chan struct{})
	go func() {
		defer close(repairDone)
		if !cfg.ExperimentalGenerationGuard {
			managedruntime.RunReplacementLoop(serveCtx, host, cfg)
		}
	}()
	defer func() { cancelServe(); <-repairDone }()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-serveCtx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	err = server.Serve(listener)
	cancelServe()
	<-shutdownDone
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// The private reference host does not expose the node's HTTP server. Prove
// quorum through a real linearizable managed read, never local readiness.
func guardProbeHandler(next http.Handler, cfg managedsql.Config, query func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/recovery/probe" {
			next.ServeHTTP(w, r)
			return
		}
		token := cfg.Runtime.AdminToken
		nonce := r.URL.Query().Get("nonce")
		b, err := hex.DecodeString(nonce)
		if token == "" || r.Method != http.MethodGet || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 || err != nil || len(b) != 32 || r.URL.Query().Get("exclude") != "" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		res, err := query(ctx, managedsql.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"})
		if err != nil {
			http.Error(w, "quorum unverified", http.StatusServiceUnavailable)
			return
		}
		probe := network.RecoveryProbe{Nonce: nonce, Status: network.VoterRecoveryStatus{ClusterID: string(cfg.Runtime.ClusterID), NodeID: string(cfg.Runtime.NodeID), Durability: string(cfg.Runtime.ObjStoreDurability), Ready: true, Quorum: true, CertifiedTip: res.ConsensusTip, AppliedTip: res.AppliedSlot}}
		payload, err := json.Marshal(probe)
		if err != nil {
			http.Error(w, "probe unavailable", http.StatusServiceUnavailable)
			return
		}
		mac := hmac.New(sha256.New, []byte(token))
		mac.Write(payload)
		probe.MAC = hex.EncodeToString(mac.Sum(nil))
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(probe)
	})
}

func checkReady(ctx context.Context, client *http.Client, endpoint, token string) error {
	if token == "" {
		return errors.New("private API authentication token required")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("invalid readiness endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("managed host not ready")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("managed host not ready")
	}
	return nil
}

func managedOperationUnavailable(w http.ResponseWriter, operation string, err error) {
	switch operation {
	case "execute", "query", "recover-pending", "leave-voter", "kv", "graph", "request-status", "request-recover":
	default:
		operation = "unknown"
	}
	code, stage, recoveryRequired := "internal", "unknown", false
	switch {
	case errors.Is(err, network.ErrCommitUnknown):
		code, recoveryRequired = "commit_unknown", true
	case errors.Is(err, managedsql.ErrKVNotSubmitted):
		code = "kv_not_submitted"
		if pre, ok := errors.AsType[*managedsql.KVNotSubmittedError](err); ok {
			recoveryRequired = pre.RecoveryRequired
		}
	case errors.Is(err, managedsql.ErrGraphNotSubmitted):
		code = "graph_not_submitted"
		if pre, ok := errors.AsType[*managedsql.GraphNotSubmittedError](err); ok {
			recoveryRequired = pre.RecoveryRequired
		}
	case errors.Is(err, managedsql.ErrSQLNotSubmitted):
		code = "sql_not_submitted"
		var pre *managedsql.SQLNotSubmittedError
		if errors.As(err, &pre) {
			recoveryRequired = pre.RecoveryRequired
			if recoveryRequired {
				code = "sql_recovery_required"
			}
			switch pre.Stage {
			case managedsql.SQLStageValidation, managedsql.SQLStageAuthority, managedsql.SQLStagePending, managedsql.SQLStageRepair, managedsql.SQLStageAdmission, managedsql.SQLStageReservation:
				stage = string(pre.Stage)
			}
		}
	case errors.Is(err, context.DeadlineExceeded):
		code = "timeout"
	case errors.Is(err, context.Canceled):
		code = "canceled"
	case errors.Is(err, network.ErrInvalidRequest):
		code = "invalid_request"
	case errors.Is(err, network.ErrNotReady):
		code = "not_ready"
	case errors.Is(err, quepaxa.ErrQuorumUnavailable):
		code = "quorum_unavailable"
	case errors.Is(err, network.ErrRequestConflict):
		code = "request_conflict"
	case errors.Is(err, network.ErrDurabilityUnavailable):
		code = "durability_unavailable"
	case errors.Is(err, network.ErrOverloaded):
		code = "overloaded"
	}
	// Only allowlisted values: causes may contain SQL, request IDs or credentials.
	log.Printf("managed SQL unavailable operation=%s code=%s stage=%s recovery_required=%t", operation, code, stage, recoveryRequired)
	http.Error(w, "operation unavailable", http.StatusServiceUnavailable)
}

// managedHandler exposes the private reference host's guarded operations.
func managedHandler(host *managedsql.Host, token string) (http.Handler, error) {
	if host == nil || token == "" {
		return nil, errors.New("managed host and authentication token required")
	}
	mux := http.NewServeMux()
	registerManagedData(mux, host)
	registerManagedSQLV1(mux, host)
	registerManagedSQLBatchV1(mux, host)
	registerScopedSQLManagement(mux, host)
	decode := func(w http.ResponseWriter, r *http.Request, dst any) bool {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return false
		}
		r.Body = http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes)
		d := json.NewDecoder(r.Body)
		d.UseNumber()
		d.DisallowUnknownFields()
		if d.Decode(dst) != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return false
		}
		var extra any
		if d.Decode(&extra) != io.EOF {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return false
		}
		return true
	}
	decodeSQL := func(w http.ResponseWriter, r *http.Request, dst any) bool {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return false
		}
		body := http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes)
		if jsonv2.UnmarshalRead(body, dst, managedNumbers, jsonv2.RejectUnknownMembers(true)) != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return false
		}
		return true
	}
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if host.Ready(r.Context()) != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/execute", func(w http.ResponseWriter, r *http.Request) {
		var req managedsql.ExecuteRequest
		if !decodeSQL(w, r, &req) {
			return
		}
		result, err := host.Execute(r.Context(), req)
		if err != nil {
			managedOperationUnavailable(w, "execute", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	// A migration plan is not atomic: errors can follow an applied prefix or
	// an uncertain write. Do not classify host errors as plan-level outcomes.
	mux.HandleFunc("/migrate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req *struct {
			Migrations *[]managedsql.Migration `json:"migrations"`
		}
		body := http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes)
		if jsonv2.UnmarshalRead(body, &req, managedNumbers, jsonv2.RejectUnknownMembers(true)) != nil || req == nil || req.Migrations == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if err := host.Migrate(r.Context(), *req.Migrations); err != nil {
			// Even a typed pre-submission error may follow earlier commits.
			log.Print("managed SQL unavailable operation=migrate")
			http.Error(w, "operation unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/recover-pending", func(w http.ResponseWriter, r *http.Request) {
		var req struct{}
		if !decode(w, r, &req) {
			return
		}
		// Resolve only the durable original; never accept replacement SQL or
		// replay the canceled mutation. Unknown outcomes stay write-blocked.
		if err := host.RecoverPending(r.Context()); err != nil {
			managedOperationUnavailable(w, "recover-pending", err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/query", func(w http.ResponseWriter, r *http.Request) {
		var req managedsql.QueryRequest
		if !decodeSQL(w, r, &req) {
			return
		}
		result, err := host.Query(r.Context(), req)
		if err != nil {
			managedOperationUnavailable(w, "query", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	mux.HandleFunc("/leave-voter", func(w http.ResponseWriter, r *http.Request) {
		var req managedsql.LeaveVoterRequest
		if !decode(w, r, &req) {
			return
		}
		if err := host.LeaveVoter(r.Context(), req); err != nil {
			managedOperationUnavailable(w, "leave-voter", err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		want := "Bearer " + token
		if !strings.HasPrefix(got, "Bearer ") || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}
