//go:build cgo

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestGuardedFFIOpenRejectedBeforeStartup(t *testing.T) {
	for _, key := range []string{"RHIZA_CLUSTER_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID"} {
		t.Setenv(key, "fixture")
	}
	rejected := func(response []byte) {
		t.Helper()
		if responseErrorCode(t, response) != "invalid_request" {
			t.Fatal("missing explicit guard rejection")
		}
	}
	for _, guard := range []string{"", operator.GuardOnlyVersion, operator.AsyncGuardVersion} {
		t.Setenv(operator.GenerationGuardEnv, guard)
		t.Setenv("RHIZA_APP_MODE", "direct")
		rejected(goOpen([]byte("{}")))
		rejected(goOpenFromEnv())
		rejected(goOpenManaged([]byte("{}")))
		rejected(goOpen([]byte("{\"app_from_env\":true}")))
		t.Setenv("RHIZA_APP_MODE", "managed")
		rejected(goOpenManaged([]byte("{\"runtime_profile\":\"/unauthorized\"}")))
	}
	if err := os.Unsetenv(operator.GenerationGuardEnv); err != nil {
		t.Fatal(err)
	}
	// The profile itself must block opening even without the injected env.
	var p operator.V1Alpha2RuntimeProfile
	p.ApplicationProtocol = "rhiza-managed-request-append-only/v1"
	p.EvidenceFormat = p.ApplicationProtocol
	p.PeerPort = 9090
	p.ProfileSecretName = "runtime"
	p.InitImage = "example.invalid/init@sha256:" + strings.Repeat("a", 64)
	p.GuardOnly = &operator.V1Alpha2GuardOnlyProfile{Version: operator.GuardOnlyVersion,
		SQLSecret:   &operator.V1Alpha2GuardSQLSecret{Name: "sql-only", Key: "token", UID: "uid", SHA256: strings.Repeat("c", 64)},
		WriterImage: "example.invalid/app@sha256:" + strings.Repeat("b", 64), Service: "app",
		Policy: operator.AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}}
	p.Storage.AdminToken = "fixture"
	p.Storage.ObjStoreDurability = "before-ack"
	p.Storage.ObjStoreProvider = "s3"
	p.Storage.ObjStoreBucket = "fixture"
	p.Storage.ObjStoreEndpoint = "s3.example.invalid"
	profile := filepath.Join(t.TempDir(), "runtime.json")
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(profile, raw, 0600); err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(managedOpenRequest{RuntimeProfile: profile})
	if err != nil {
		t.Fatal(err)
	}
	if response := goOpenManaged(input); !strings.Contains(string(response), "guarded runtime differs from installed profile") {
		t.Fatal("missing explicit profile guard rejection")
	}
}

func TestManagedOpenRejectsOverridesAndMissingIdentity(t *testing.T) {
	for _, key := range []string{"RHIZA_CLUSTER_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID"} {
		t.Setenv(key, "")
	}
	for _, input := range []string{`null`, `[]`, `{"authority":{}}`, `{"runtime_profile":2}`, `{}`} {
		if code := responseErrorCode(t, goOpenManaged([]byte(input))); code != "invalid_request" {
			t.Fatalf("managed open %s: %s", input, code)
		}
	}
	for _, key := range []string{"RHIZA_CLUSTER_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID"} {
		t.Setenv(key, "fixture")
	}
	profile := filepath.Join(t.TempDir(), "runtime.json")
	secret := "DO-NOT-ECHO-PRIVATE-PROFILE"
	if err := os.WriteFile(profile, []byte(`{"unknown":"`+secret+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	input, _ := json.Marshal(managedOpenRequest{RuntimeProfile: profile})
	response := goOpenManaged(input)
	if responseErrorCode(t, response) != "invalid_request" || strings.Contains(string(response), secret) || strings.Contains(string(response), profile) {
		t.Fatal("invalid profile was accepted or exposed")
	}
}

func TestManagedDispatchRejectsLegacySurfaceWithoutHostAccess(t *testing.T) {
	entry := &ffiEntry{managed: &managedsql.Host{}}
	for _, operation := range []string{"membership_change", "membership_abort", "membership_status", "execute_returning", "notify_publish", "kv_put", "object_store_stats"} {
		_, err := dispatch(context.Background(), entry, callEnvelope{Operation: operation, Request: json.RawMessage(`{}`)})
		var typed *ffiError
		if !errors.As(err, &typed) || typed.Code != "invalid_request" {
			t.Fatalf("legacy operation %s was accepted", operation)
		}
	}
}

func TestManagedCleanupSharesDrainedHandleLifecycle(t *testing.T) {
	handle := openTestDB(t)
	entry, release, err := acquire(handle)
	if err != nil {
		t.Fatal(err)
	}
	cleaned := make(chan struct{})
	entry.cleanup = func() error { close(cleaned); return nil }
	done := make(chan []byte, 1)
	go func() { done <- goClose(handle) }()
	select {
	case <-entry.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("close did not cancel active calls")
	}
	select {
	case <-cleaned:
		t.Fatal("cleanup ran before active calls drained")
	default:
	}
	release()
	select {
	case result := <-done:
		requireData(t, mustResponse(t, result))
	case <-time.After(5 * time.Second):
		t.Fatal("close did not finish")
	}
	select {
	case <-cleaned:
	default:
		t.Fatal("owned cleanup omitted")
	}
}

func TestManagedCleanupWaitsForReplacementLoop(t *testing.T) {
	handle := openTestDB(t)
	entry, release, err := acquire(handle)
	if err != nil {
		t.Fatal(err)
	}
	repairDone := make(chan struct{})
	cleaned := make(chan struct{})
	entry.repairDone = repairDone
	entry.cleanup = func() error { close(cleaned); return nil }
	release()

	done := make(chan []byte, 1)
	go func() { done <- goClose(handle) }()
	select {
	case <-entry.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("close did not cancel the runtime")
	}
	select {
	case <-cleaned:
		t.Fatal("cleanup ran before the replacement loop exited")
	default:
	}
	close(repairDone)
	select {
	case result := <-done:
		requireData(t, mustResponse(t, result))
	case <-time.After(5 * time.Second):
		t.Fatal("close did not wait for replacement loop shutdown")
	}
	select {
	case <-cleaned:
	default:
		t.Fatal("cleanup was not called")
	}
}
