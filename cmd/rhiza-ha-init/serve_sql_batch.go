package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
)

var errBatchEncoding = errors.New("invalid batch response")

// The batch route must be registered inside managedHandler's authenticated
// mux; it does not provide authentication by itself. It is not yet public.
type experimentalBatchHost interface {
	ExperimentalQueryBatch(context.Context, []managedsql.ExperimentalBatchQuery) (managedsql.ExperimentalQueryBatchResponse, error)
}

type sqlV1BatchQuery struct {
	SQL  string      `json:"sql"`
	Args []sqlV1Cell `json:"args,omitempty"`
}
type sqlV1BatchRequest struct {
	Queries []sqlV1BatchQuery `json:"queries"`
}
type sqlV1BatchResult struct {
	Columns []string            `json:"columns"`
	Rows    [][]sqlV1OutputCell `json:"rows"`
}
type sqlV1BatchResponse struct {
	Results      []sqlV1BatchResult `json:"results"`
	AppliedSlot  uint64             `json:"applied_slot"`
	ConsensusTip uint64             `json:"consensus_tip"`
}

func registerManagedSQLBatchV1(mux *http.ServeMux, host *managedsql.Host) {
	mux.HandleFunc("/v1/sql/query-batch", managedSQLBatchV1Handler(host))
}

func managedSQLBatchV1Handler(host experimentalBatchHost) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req *sqlV1BatchRequest
		if !sqlV1Decode(w, r, &req) {
			return
		}
		if req == nil || len(req.Queries) == 0 || len(req.Queries) > materializer.ExperimentalQueryBatchLimit {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		queries := make([]managedsql.ExperimentalBatchQuery, len(req.Queries))
		totalSQL, totalArgs := 0, 0
		for i, q := range req.Queries {
			if strings.TrimSpace(q.SQL) == "" || len(q.SQL) > materializer.MaxSQLBytes-totalSQL || len(q.Args) > materializer.MaxSQLArgs-totalArgs {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			totalSQL += len(q.SQL)
			totalArgs += len(q.Args)
			args, err := sqlV1Args(q.Args)
			if err != nil {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			queries[i] = managedsql.ExperimentalBatchQuery{SQL: q.SQL, Args: args}
		}
		result, err := host.ExperimentalQueryBatch(r.Context(), queries)
		if err != nil {
			managedOperationUnavailable(w, "query", err)
			return
		}
		if len(result.Results) != len(queries) {
			managedOperationUnavailable(w, "query", errBatchEncoding)
			return
		}
		response := sqlV1BatchResponse{Results: make([]sqlV1BatchResult, len(result.Results)), AppliedSlot: result.AppliedSlot, ConsensusTip: result.ConsensusTip}
		for i, item := range result.Results {
			if err := sqlV1Columns(item.Columns); err != nil {
				managedOperationUnavailable(w, "query", err)
				return
			}
			for _, row := range item.Rows {
				if len(row) != len(item.Columns) {
					managedOperationUnavailable(w, "query", errBatchEncoding)
					return
				}
			}
			rows, err := sqlV1Rows(item.Rows)
			if err != nil {
				managedOperationUnavailable(w, "query", err)
				return
			}
			response.Results[i] = sqlV1BatchResult{Columns: item.Columns, Rows: rows}
		}
		// Marshal before writing headers so malformed or oversized results never
		// expose a partial successful response. Match the SDK response limit.
		body, err := json.Marshal(response)
		if err != nil || len(body) > 17<<20 {
			managedOperationUnavailable(w, "query", errBatchEncoding)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}
}
