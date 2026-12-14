//go:build cgo

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func (entry *ffiEntry) operationError(op string, err error) *ffiError {
	result := managedCallError(op, err)
	// Never turn an uncertain commit into an apparent pre-submission denial.
	if entry.guarded != nil && (op == "execute" || op == "query") &&
		!errors.Is(err, rhiza.ErrCommitUnknown) && errors.Is(err, rhiza.ErrDurabilityUnavailable) &&
		errors.Is(err, recovery.ErrArchiveSealed) {
		result.Code, result.Message = "archive_sealed", "archive sealed"
	}
	return result
}

func openGuarded() []byte {
	if os.Getenv(operator.GenerationGuardEnv) != operator.GuardOnlyVersion {
		return marshalError("invalid_request", "guarded environment required")
	}
	if cfg, err := managedruntime.AppConfigFromEnvironment(); err != nil || cfg != nil {
		return marshalError("invalid_request", "managed configuration required")
	}
	ctx, cancel := context.WithCancel(context.Background())
	opening, finish := managedStartupContext(ctx, defaultTimeout)
	rt, err := managedruntime.OpenFromEnvironment(opening)
	if err = errors.Join(err, finish()); err != nil {
		cancel()
		if rt != nil {
			_ = rt.Close()
		}
		return managedOpenError(true, err)
	}
	return registerOpenedEntry(&ffiEntry{managed: rt.Host(), guarded: rt, ctx: ctx, cancel: cancel, drained: make(chan struct{})}, false)
}

// Only the canonical operator target is accepted. No URL is dialed, and the
// application supplies neither signing material nor fields of the proof.
func forwardProbe(ctx context.Context, handler http.Handler, input []byte) (any, error) {
	var req struct {
		Method        string
		Target        string
		Authorization []string
	}
	if decodeStrict(input, &req) != nil {
		return nil, &ffiError{Code: "invalid_request", Message: "invalid probe request"}
	}
	const prefix = "/recovery/probe?nonce="
	if !strings.HasPrefix(req.Target, prefix) || len(req.Target) != len(prefix)+64 {
		return map[string]any{"status": 403, "body": "forbidden\n"}, nil
	}
	r := &http.Request{Method: req.Method, URL: &url.URL{Path: "/recovery/probe", RawQuery: req.Target[len("/recovery/probe?"):]}, Header: http.Header{"Authorization": req.Authorization}}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r.WithContext(ctx))
	return map[string]any{"status": w.Code, "body": w.Body.String()}, nil
}
