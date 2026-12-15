//go:build cgo

package main

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/http"
	"strings"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func (entry *ffiEntry) operationError(op string, err error) *ffiError {
	result := managedCallError(op, err)
	// Never turn an uncertain commit into an apparent pre-submission denial.
	if entry.guarded && (op == "execute" || op == "query") &&
		!errors.Is(err, rhiza.ErrCommitUnknown) && errors.Is(err, rhiza.ErrDurabilityUnavailable) &&
		errors.Is(err, recovery.ErrArchiveSealed) {
		result.Code, result.Message = "archive_sealed", "archive sealed"
	}
	return result
}

// Only the canonical operator target is accepted. No URL is dialed, and the
// application supplies neither signing material nor fields of the proof.
func forwardProbe(ctx context.Context, probe func(context.Context, string, string) (network.RecoveryProbe, error), input []byte) (any, error) {
	var req struct {
		Method        string   `json:"method"`
		Target        string   `json:"target"`
		Authorization []string `json:"authorization"`
	}
	if jsonv2.Unmarshal(input, &req, jsonv2.RejectUnknownMembers(true)) != nil {
		return nil, &ffiError{Code: "invalid_request", Message: "invalid probe request"}
	}
	const prefix = "/recovery/probe?nonce="
	nonce, ok := strings.CutPrefix(req.Target, prefix)
	if !ok || len(nonce) != 64 || req.Method != http.MethodGet || len(req.Authorization) != 1 {
		return map[string]any{"status": http.StatusForbidden, "body": "forbidden\n"}, nil
	}
	result, err := probe(ctx, req.Authorization[0], nonce)
	if errors.Is(err, managedsql.ErrGuardProbeForbidden) {
		return map[string]any{"status": http.StatusForbidden, "body": "forbidden\n"}, nil
	}
	if err != nil || ctx.Err() != nil {
		return map[string]any{"status": http.StatusServiceUnavailable, "body": "quorum unverified\n"}, nil
	}
	body, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	return map[string]any{"status": http.StatusOK, "body": string(body)}, nil
}
