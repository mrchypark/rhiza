//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// The source keeps its quorum and process alive. The recovery seal is written
// after the batch snapshot closes but before finishRead's live verification.
func TestExperimentalBatchInFlightSealFailsClosed(t *testing.T) {
	configs, fixture := sqlCluster(t)
	fixture.source.deferCheckpoints.Store(true)
	var hosts []*Host
	for _, config := range configs {
		config.ExperimentalGenerationGuard = true
		h, err := fixture.open(context.Background(), config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := fixture.closeHost(h); err != nil && !onlyArchiveSealed(err) {
				t.Error(err)
			}
		})
		hosts = append(hosts, h)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, h := range hosts {
		awaitPublicInternalReady(t, ctx, h)
	}
	if _, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "inflight-batch-schema", SQL: "CREATE TABLE batch_seal(v INTEGER)"}); err != nil {
		t.Fatal(err)
	}
	cfg, prefix := configs[0].Runtime, fixture.source.finalPrefix
	bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	sealer, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	entered, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(resume) })
	restore := localtesthooks.Set(func(event string) {
		if event == "network:experimental-batch:before-finish-read" {
			close(entered)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	})
	defer restore()
	type outcome struct {
		result ExperimentalQueryBatchResponse
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := hosts[0].ExperimentalQueryBatch(ctx, []ExperimentalBatchQuery{{SQL: "SELECT COUNT(*) FROM batch_seal"}, {SQL: "SELECT 1"}})
		done <- outcome{result, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := sealer.SealForRecovery(ctx, "inflight-batch-seal"); err != nil {
		t.Fatal(err)
	}
	if err := sealer.VerifyRecoverySeal(ctx, "inflight-batch-seal"); err != nil {
		t.Fatal(err)
	}
	release.Do(func() { close(resume) })
	select {
	case got := <-done:
		if !errors.Is(got.err, network.ErrDurabilityUnavailable) || len(got.result.Results) != 0 || got.result.AppliedSlot != 0 {
			t.Fatalf("in-flight sealed batch: %+v %v", got.result, got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
