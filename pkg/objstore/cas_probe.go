// Package objstore provides an isolated-emulator CAS diagnostic.
package objstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync/atomic"

	internal "github.com/mrchypark/rhiza/internal/objstore"
	store "github.com/thanos-io/objstore"
)

// Config describes an explicitly owned, disposable S3-compatible emulator.
// IsolatedOwnedEmulator is the caller's assertion that endpoint and bucket are
// dedicated to this test, have no shared/PVC data, and will be destroyed by the
// caller. This assertion is not independently verified by the diagnostic.
type Config struct {
	Endpoint, Bucket, Region, AccessKey, SecretKey, SessionToken string
	Insecure                                                     bool
	IsolatedOwnedEmulator                                        bool
}

type Outcome string

// A stuck adapter keeps this slot until both uploads finish, preventing
// repeated diagnostics from creating an unbounded number of stuck goroutines.
var concurrentProbeSlot = make(chan struct{}, 1)
var probeSlot = make(chan struct{}, 1)

const (
	OutcomePassed       Outcome = "passed"
	OutcomeFailed       Outcome = "failed"
	OutcomeInconclusive Outcome = "inconclusive"
)

// ProbeResult is the attempted-key manifest. A nonempty Key must be considered
// potentially present even after a failed or timed-out operation. No deletion
// is performed. Destroy the dedicated emulator/namespace after the diagnostic.
type ProbeResult struct {
	Key     string
	Outcome Outcome
	Stage   string
}

// ProbeCAS checks conditional create and replace through Rhiza's S3 adapter.
// A deadline is mandatory. Cancellation bounds the client wait only; it does
// not guarantee that an already-issued remote mutation cannot complete later.
// Timeout, transport errors and other uncertain outcomes are inconclusive. The
// caller must provide isolated infrastructure and dispose of it after all users
// have stopped. An adapter that ignores cancellation can leave the bounded
// worker and up to two upload goroutines running and retain their slots until
// they exit. Credentials and underlying provider errors are never returned.
func ProbeCAS(ctx context.Context, cfg Config) (ProbeResult, error) {
	if ctx == nil {
		return ProbeResult{}, errors.New("CAS probe: context required")
	}
	if _, ok := ctx.Deadline(); !ok {
		return ProbeResult{}, errors.New("CAS probe: deadline required")
	}
	if err := ctx.Err(); err != nil {
		return ProbeResult{Outcome: OutcomeInconclusive, Stage: "not attempted; context ended"}, err
	}
	if !cfg.IsolatedOwnedEmulator {
		return ProbeResult{}, errors.New("CAS probe: explicit isolated owned emulator assertion required")
	}
	if cfg.Endpoint == "" || cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return ProbeResult{}, errors.New("CAS probe: endpoint, bucket and static credentials required")
	}
	u, err := url.Parse("http://" + cfg.Endpoint)
	if err != nil || u.Host != cfg.Endpoint || u.Hostname() == "" || u.User != nil || strings.ContainsAny(cfg.Endpoint, "/?#@") {
		return ProbeResult{}, errors.New("CAS probe: endpoint must be a host with optional port")
	}
	key, err := newProbeKey()
	if err != nil {
		return ProbeResult{}, err
	}
	return runBounded(ctx, key, func() (ProbeResult, error) {
		b, err := internal.NewBucketWithoutProvisioning(ctx, internal.Config{Provider: internal.ProviderS3, Endpoint: cfg.Endpoint, Bucket: cfg.Bucket, Region: cfg.Region, Insecure: cfg.Insecure, AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey, SessionToken: cfg.SessionToken})
		if err != nil {
			return ProbeResult{Key: key, Outcome: OutcomeInconclusive, Stage: "adapter initialization"}, errors.New("CAS probe: adapter initialization failed")
		}
		defer b.Close()
		return probeKey(ctx, contextBucket{Bucket: b}, key)
	})
}

type probeReply struct {
	result ProbeResult
	err    error
}

func runBounded(ctx context.Context, key string, run func() (ProbeResult, error)) (ProbeResult, error) {
	select {
	case probeSlot <- struct{}{}:
	default:
		return ProbeResult{Key: key, Outcome: OutcomeInconclusive, Stage: "diagnostic unavailable"}, errors.New("CAS probe: diagnostic unavailable")
	}
	if err := ctx.Err(); err != nil {
		<-probeSlot
		return ProbeResult{Key: key, Outcome: OutcomeInconclusive, Stage: "deadline"}, err
	}
	replies := make(chan probeReply, 1)
	go func() {
		r, e := run()
		// A timed-out concurrent phase may have returned while its uploads
		// still run. Retain the overall slot until that phase is quiescent.
		concurrentProbeSlot <- struct{}{}
		<-concurrentProbeSlot
		<-probeSlot
		replies <- probeReply{r, e}
	}()
	select {
	case <-ctx.Done():
		return ProbeResult{Key: key, Outcome: OutcomeInconclusive, Stage: "deadline; remote outcome unknown"}, ctx.Err()
	case reply := <-replies:
		if err := ctx.Err(); err != nil {
			return ProbeResult{Key: key, Outcome: OutcomeInconclusive, Stage: "deadline; remote outcome unknown"}, err
		}
		return reply.result, reply.err
	}
}

type contextBucket struct{ store.Bucket }

func (b contextBucket) Exists(ctx context.Context, key string) (bool, error) {
	if e := ctx.Err(); e != nil {
		return false, e
	}
	return b.Bucket.Exists(ctx, key)
}
func (b contextBucket) Attributes(ctx context.Context, key string) (store.ObjectAttributes, error) {
	if e := ctx.Err(); e != nil {
		return store.ObjectAttributes{}, e
	}
	return b.Bucket.Attributes(ctx, key)
}
func (b contextBucket) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	return b.Bucket.Get(ctx, key)
}
func (b contextBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	return b.Bucket.Upload(ctx, key, r, opts...)
}

func newProbeKey() (string, error) {
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", errors.New("CAS probe: random key generation failed")
	}
	return "rhiza-cas-probe/" + hex.EncodeToString(nonce[:]), nil
}
func probe(ctx context.Context, b store.Bucket) (ProbeResult, error) {
	key, err := newProbeKey()
	if err != nil {
		return ProbeResult{}, err
	}
	return probeKey(ctx, contextBucket{Bucket: b}, key)
}
func probeKey(ctx context.Context, b store.Bucket, key string) (result ProbeResult, err error) {
	result.Outcome = OutcomeInconclusive
	result.Key = key
	token := strings.TrimPrefix(key, "rhiza-cas-probe/")
	value := func(s string) []byte { return []byte(token + ":" + s) }
	fail := func(stage string, outcome Outcome) (ProbeResult, error) {
		result.Stage = stage
		result.Outcome = outcome
		return result, errors.New("CAS probe: " + stage)
	}
	read := func() (data []byte, version *store.ObjectVersion, err error) {
		before, e := b.Attributes(ctx, key)
		if e != nil || before.Version == nil || before.Version.Value == "" {
			return nil, nil, errors.New("attributes unavailable")
		}
		r, e := b.Get(ctx, key)
		if e != nil {
			return nil, nil, e
		}
		data, e = io.ReadAll(io.LimitReader(r, 1025))
		e = errors.Join(e, r.Close())
		if e != nil {
			return nil, nil, e
		}
		after, e := b.Attributes(ctx, key)
		if e != nil || after.Version == nil || *before.Version != *after.Version {
			return nil, nil, errors.New("object changed during read")
		}
		v := *after.Version
		return data, &v, nil
	}
	put := func(s string, opts ...store.ObjectUploadOption) error {
		return b.Upload(ctx, key, bytes.NewReader(value(s)), opts...)
	}
	exists, e := b.Exists(ctx, key)
	if e != nil {
		return fail("initial existence check", OutcomeInconclusive)
	}
	if exists {
		return fail("generated key already exists", OutcomeInconclusive)
	}
	if e = put("initial", store.WithIfNotExists()); e != nil {
		return fail("conditional create", OutcomeInconclusive)
	}
	data, initial, e := read()
	if e != nil {
		return fail("initial readback", OutcomeInconclusive)
	}
	if !bytes.Equal(data, value("initial")) {
		return fail("initial value mismatch", OutcomeFailed)
	}
	e = put("duplicate", store.WithIfNotExists())
	if e == nil {
		return fail("duplicate create accepted", OutcomeFailed)
	}
	if !b.IsConditionNotMetErr(e) {
		return fail("duplicate create outcome unknown", OutcomeInconclusive)
	}
	data, after, e := read()
	if e != nil {
		return fail("duplicate rejection readback", OutcomeInconclusive)
	}
	if *after != *initial || !bytes.Equal(data, value("initial")) {
		return fail("duplicate rejection changed object", OutcomeFailed)
	}
	if e = put("updated", store.WithIfMatch(initial)); e != nil {
		return fail("matching version update", OutcomeInconclusive)
	}
	data, current, e := read()
	if e != nil {
		return fail("updated readback", OutcomeInconclusive)
	}
	if !bytes.Equal(data, value("updated")) || *current == *initial {
		return fail("update value or version mismatch", OutcomeFailed)
	}
	e = put("stale", store.WithIfMatch(initial))
	if e == nil {
		return fail("stale update accepted", OutcomeFailed)
	}
	if !b.IsConditionNotMetErr(e) {
		return fail("stale update outcome unknown", OutcomeInconclusive)
	}
	data, after, e = read()
	if e != nil {
		return fail("stale rejection readback", OutcomeInconclusive)
	}
	if *after != *current || !bytes.Equal(data, value("updated")) {
		return fail("stale rejection changed object", OutcomeFailed)
	}
	type outcome struct {
		name string
		err  error
	}
	select {
	case concurrentProbeSlot <- struct{}{}:
	default:
		return fail("concurrent diagnostic unavailable", OutcomeInconclusive)
	}
	outcomes := make(chan outcome, 2)
	start := make(chan struct{})
	var remaining atomic.Int32
	remaining.Store(2)
	for _, name := range []string{"contender-a", "contender-b"} {
		go func(name string) {
			<-start
			err := put(name, store.WithIfMatch(current))
			if remaining.Add(-1) == 0 {
				<-concurrentProbeSlot
			}
			outcomes <- outcome{name, err}
		}(name)
	}
	close(start)
	winner := ""
	wins := 0
	rejects := 0
	unknown := false
	for i := 0; i < 2; i++ {
		var o outcome
		select {
		case o = <-outcomes:
		case <-ctx.Done():
			return fail("concurrent update deadline; remote outcome unknown", OutcomeInconclusive)
		}
		if o.err == nil {
			wins++
			winner = o.name
		} else if b.IsConditionNotMetErr(o.err) {
			rejects++
		} else {
			unknown = true
		}
	}
	if unknown {
		return fail("concurrent update outcome unknown", OutcomeInconclusive)
	}
	if wins != 1 || rejects != 1 {
		return fail("concurrent updates did not yield one winner", OutcomeFailed)
	}
	data, _, e = read()
	if e != nil {
		return fail("winner readback", OutcomeInconclusive)
	}
	if !bytes.Equal(data, value(winner)) {
		return fail("winner value mismatch", OutcomeFailed)
	}
	result.Outcome = OutcomePassed
	result.Stage = "complete"
	return result, nil
}
