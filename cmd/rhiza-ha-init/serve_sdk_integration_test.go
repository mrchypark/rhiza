package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/client"
)

// sdkDropCommittedResponse delegates to the actual handler and discards one
// completed response, simulating a lost acknowledgement without replaying it.
type sdkDropCommittedResponse struct {
	base   *http.Transport
	writes atomic.Int32
}

func (tr *sdkDropCommittedResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer private-admin")
	resp, err := tr.base.RoundTrip(r)
	if err != nil || r.URL.Path != "/v1/sql/execute" {
		return resp, err
	}
	tr.writes.Add(1)
	if resp.StatusCode != http.StatusOK {
		return resp, nil
	}
	_, err = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	return nil, errors.New("test: response lost after server completed")
}

func (tr *sdkDropCommittedResponse) CloseIdleConnections() { tr.base.CloseIdleConnections() }

type sdkDropMigrationResponse struct {
	base    *http.Transport
	calls   atomic.Int32
	dropped atomic.Int32
}

func (tr *sdkDropMigrationResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer private-admin")
	resp, err := tr.base.RoundTrip(r)
	if err != nil || r.URL.Path != "/v1/sql/migrate" {
		return resp, err
	}
	tr.calls.Add(1)
	if resp.StatusCode != http.StatusNoContent {
		return resp, nil
	}
	_, err = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	tr.dropped.Add(1)
	return nil, errors.New("test: migration response lost")
}
func (tr *sdkDropMigrationResponse) CloseIdleConnections() { tr.base.CloseIdleConnections() }

func TestManagedRealSDKTaggedSQLAndUnknownOutcome(t *testing.T) {
	host, _, server, _, _ := managedHTTPQuorum(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c, err := client.NewManagedBearer([]string{server.URL}, "private-admin", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	bad, err := client.NewManagedBearer([]string{server.URL}, "wrong-token", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bad.Close() })
	if _, err := bad.Query(ctx, rhiza.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); !errors.Is(err, client.ErrReadRejected) {
		t.Fatalf("unauthorized query: %v", err)
	}
	if err := c.Migrate(ctx, nil); err != nil {
		t.Fatalf("nil plan: %v", err)
	}
	if err := c.Migrate(ctx, []rhiza.Migration{}); err != nil {
		t.Fatalf("empty plan: %v", err)
	}

	// Count actual TCP connections to the real authenticated managed handler.
	handler, err := managedHandler(host, "private-admin")
	if err != nil {
		t.Fatal(err)
	}
	var connections atomic.Int32
	redialServer := httptest.NewUnstartedServer(handler)
	redialServer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	redialServer.Start()
	t.Cleanup(redialServer.Close)
	redial, err := client.NewManagedBearer([]string{redialServer.URL}, "private-admin", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = redial.Close() })
	if _, err := redial.Query(ctx, rhiza.QueryRequest{SQL: "SELECT missing_column", Consistency: "linearizable"}); !errors.Is(err, client.ErrReadUnavailable) {
		t.Fatalf("failed strong read: %v", err)
	}
	if _, err := redial.Query(ctx, rhiza.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); err != nil {
		t.Fatalf("read after reset: %v", err)
	}
	if connections.Load() != 2 {
		t.Fatalf("failed read did not force redial: %d connections", connections.Load())
	}

	plan := []rhiza.Migration{{Version: 1, Name: "sdk_values", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_values (n INTEGER PRIMARY KEY, b BLOB, t TEXT, z TEXT)"}}}}
	if err := c.Migrate(ctx, plan); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := c.Migrate(ctx, plan); err != nil {
		t.Fatalf("repeat migration: %v", err)
	}

	const large int64 = 9007199254740993
	blob := []byte{0, 255, 1}
	wantRow := []any{large, blob, "AP8B", nil}
	insert := rhiza.ExecuteRequest{RequestID: "sdk-tagged-insert", SQL: "INSERT INTO sdk_values VALUES (?, ?, ?, ?) RETURNING n,b,t,z", Args: []any{large, blob, "AP8B", nil}, WantRows: true}
	write, err := c.Execute(ctx, insert)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if write.Status != "committed" || write.Slot == 0 || len(write.Statements) != 1 || len(write.Statements[0].Rows) != 1 || !reflect.DeepEqual(write.Statements[0].Rows[0], wantRow) {
		t.Fatalf("RETURNING receipt: %+v", write)
	}
	query := rhiza.QueryRequest{SQL: "SELECT n,b,t,z FROM sdk_values WHERE n=? AND b=?", Args: []any{large, blob}, Consistency: "linearizable"}
	got, err := c.Query(ctx, query)
	if err != nil || len(got.Rows) != 1 || !reflect.DeepEqual(got.Rows[0], wantRow) || got.AppliedSlot < write.Slot {
		t.Fatalf("linearizable query=%+v err=%v", got, err)
	}

	lost := &sdkDropCommittedResponse{base: &http.Transport{}}
	t.Cleanup(lost.CloseIdleConnections)
	uncertain, err := client.New([]string{server.URL}, &http.Client{Transport: lost}, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	original := rhiza.ExecuteRequest{RequestID: "sdk-lost-response", SQL: "INSERT INTO sdk_values VALUES (?, ?, ?, ?) RETURNING n,b,t,z", Args: []any{large + 1, blob, "lost", nil}, WantRows: true}
	if _, err := uncertain.Execute(ctx, original); !errors.Is(err, client.ErrOutcomeUnknown) {
		t.Fatalf("lost response should be unknown: %v", err)
	}
	if lost.writes.Load() != 1 {
		t.Fatalf("uncertain operation replayed: %d calls", lost.writes.Load())
	}

	recovered, err := c.RecoverManagedSQL(ctx, original.RequestID)
	if err != nil {
		t.Fatalf("recover retained request: %v", err)
	}
	wantRecovered := []any{large + 1, blob, "lost", nil}
	if recovered.Status != "committed" || recovered.Slot == 0 || len(recovered.Statements) != 1 || len(recovered.Statements[0].Rows) != 1 || !reflect.DeepEqual(recovered.Statements[0].Rows[0], wantRecovered) {
		t.Fatalf("recovery receipt: %+v", recovered)
	}
	if _, err := c.RecoverManagedSQL(ctx, "sdk-never-submitted"); !errors.Is(err, client.ErrOutcomeUnknown) {
		t.Fatalf("unresolved recovery should remain unknown: %v", err)
	}
	count, err := c.Query(ctx, rhiza.QueryRequest{SQL: "SELECT COUNT(*) FROM sdk_values WHERE n=?", Args: []any{large + 1}, Consistency: "linearizable"})
	if err != nil || !reflect.DeepEqual(count.Rows, [][]any{{int64(1)}}) {
		t.Fatalf("post-recovery count=%+v err=%v", count, err)
	}
	if lost.writes.Load() != 1 {
		t.Fatal(fmt.Sprintf("unexpected write count %d", lost.writes.Load()))
	}
}

func TestManagedSDKMigrationNoContentSurvivesConcurrentReset(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	fail := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-fail:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	c, err := client.NewManagedBearer([]string{server.URL}, "private-admin", nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	failed := make(chan error, 1)
	go func() { failed <- c.Migrate(ctx, nil) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// HTTP/1 can pool a bodyless response before RoundTrip hands it to the
	// caller. Force the other migration's reset into that exact window.
	idle := make(chan struct{}, 1)
	release := make(chan struct{})
	trace := &httptrace.ClientTrace{PutIdleConn: func(err error) {
		if err == nil {
			idle <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}}
	done := make(chan error, 1)
	go func() { done <- c.Migrate(httptrace.WithClientTrace(ctx, trace), nil) }()
	var first error
	select {
	case <-idle:
	case first = <-done:
		done = nil
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(fail)
	second := <-failed
	close(release)
	if done != nil {
		first = <-done
	}
	var unknown *client.MigrationOutcomeUnknownError
	if first != nil || !errors.As(second, &unknown) || unknown.StatusCode != 503 || calls.Load() != 2 {
		t.Fatalf("204=%v 503=%v calls=%d", first, second, calls.Load())
	}
}

func TestManagedRealSDKConcurrentConflictingMigrations(t *testing.T) {
	_, _, server, _, _ := managedHTTPQuorum(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c, err := client.NewManagedBearer([]string{server.URL}, "private-admin", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	plans := [][]rhiza.Migration{
		{{Version: 1, Name: "alpha", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_migration_alpha (n INTEGER)"}}}},
		{{Version: 1, Name: "beta", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_migration_beta (n INTEGER)"}}}},
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	var results [2]error
	for i := range plans {
		wg.Add(1)
		go func(i int) { defer wg.Done(); <-start; results[i] = c.Migrate(ctx, plans[i]) }(i)
	}
	close(start)
	wg.Wait()
	if (results[0] == nil) == (results[1] == nil) {
		t.Fatalf("expected exactly one accepted conflicting migration: %v", results)
	}
	winner := 0
	if results[0] != nil {
		winner = 1
	}
	loser := 1 - winner
	if !errors.Is(results[loser], client.ErrOutcomeUnknown) {
		t.Fatalf("loser must remain conservative: %v", results[loser])
	}
	if err := c.Migrate(ctx, plans[winner]); err != nil {
		t.Fatalf("repeat winning migration: %v", err)
	}
	if err := c.Migrate(ctx, plans[loser]); !errors.Is(err, client.ErrOutcomeUnknown) {
		t.Fatalf("conflicting plan unexpectedly accepted: %v", err)
	}
	result, err := c.Query(ctx, rhiza.QueryRequest{SQL: "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('sdk_migration_alpha','sdk_migration_beta')", Consistency: "linearizable"})
	wantName := []string{"sdk_migration_alpha", "sdk_migration_beta"}[winner]
	if err != nil || !reflect.DeepEqual(result.Rows, [][]any{{wantName}}) {
		t.Fatalf("migration tables=%+v err=%v want=%s", result, err, wantName)
	}
}

func TestManagedRealSDKMigrationSelectorsLostResponseAndPrefix(t *testing.T) {
	_, _, server, _, _ := managedHTTPQuorum(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	reader, err := client.NewManagedBearer([]string{server.URL}, "private-admin", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	plan := []rhiza.Migration{
		{Version: 1, Name: "first", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_mig_first (n INTEGER)"}}},
		{Version: 2, Name: "second", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_mig_second (n INTEGER)"}}},
	}
	selectors, err := client.MigrationSelectors(plan)
	if err != nil || len(selectors) != 2 {
		t.Fatalf("selectors=%v err=%v", selectors, err)
	}
	transport := &sdkDropMigrationResponse{base: &http.Transport{}}
	t.Cleanup(transport.CloseIdleConnections)
	writer, err := client.New([]string{server.URL}, &http.Client{Transport: transport}, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Migrate(ctx, plan); !errors.Is(err, client.ErrOutcomeUnknown) || transport.calls.Load() != 1 || transport.dropped.Load() != 1 {
		t.Fatalf("lost migration err=%v calls=%d completed responses dropped=%d", err, transport.calls.Load(), transport.dropped.Load())
	}
	for _, selector := range selectors {
		status, err := reader.MigrationStatus(ctx, selector)
		if err != nil || status.State != "committed" || status.Receipt == nil {
			t.Fatalf("local status=%+v err=%v", status, err)
		}
		recovered, err := reader.ReconcileMigration(ctx, selector)
		if err != nil || recovered.Status != "committed" || recovered.Slot != status.Receipt.Slot {
			t.Fatalf("recovery=%+v err=%v", recovered, err)
		}
	}
	if transport.calls.Load() != 1 {
		t.Fatal("migration was resubmitted")
	}
	// A third version can fail after the committed prefix. A fourth version has
	// no receipt, which is an unknown observation, not proof of non-submission.
	plan = append(plan,
		rhiza.Migration{Version: 3, Name: "bad", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE broken ("}}},
		rhiza.Migration{Version: 4, Name: "later", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE sdk_mig_later (n INTEGER)"}}},
	)
	selectors, err = client.MigrationSelectors(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Migrate(ctx, plan); !errors.Is(err, client.ErrOutcomeUnknown) {
		t.Fatalf("partial plan err=%v", err)
	}
	for _, selector := range selectors[:2] {
		result, err := reader.ReconcileMigration(ctx, selector)
		if err != nil || result.Status != "committed" {
			t.Fatalf("prefix recovery=%+v err=%v", result, err)
		}
	}
	status, err := reader.MigrationStatus(ctx, selectors[3])
	if err != nil || status.State != "unknown_or_expired" || status.Receipt != nil {
		t.Fatalf("later status=%+v err=%v", status, err)
	}
	if _, err := reader.ReconcileMigration(ctx, selectors[3]); !errors.Is(err, client.ErrOutcomeUnknown) {
		t.Fatalf("later recovery err=%v", err)
	}
}
