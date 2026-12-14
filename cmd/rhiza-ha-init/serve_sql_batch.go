package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"math"
	"net/http"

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
	SQL  string   `json:"sql"`
	Args []uint16 `json:"args"`
}
type sqlV1BatchRequest struct {
	Values  []sqlV1Cell       `json:"values"`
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

// Limit each array while decoding: a wire-sized run of zeroes or nulls
// must not first grow an unbounded slice. Each budget belongs to one request.
func batchArray[T any](perArray, remaining int) *jsonv2.Unmarshalers {
	return jsonv2.UnmarshalFromFunc(func(d *jsontext.Decoder, dst *[]T) error {
		if tok, err := d.ReadToken(); err != nil || tok.Kind() != '[' {
			return errBatchRequest
		}
		*dst = []T{}
		for d.PeekKind() != ']' {
			if len(*dst) >= perArray || remaining == 0 || d.PeekKind() == 'n' {
				return errBatchRequest
			}
			var item T
			if err := jsonv2.UnmarshalDecode(d, &item); err != nil {
				return err
			}
			*dst = append(*dst, item)
			remaining--
		}
		_, err := d.ReadToken()
		return err
	})
}

var errBatchRequest = errors.New("invalid batch request")

func decodeSQLBatch(w http.ResponseWriter, r *http.Request) ([]managedsql.ExperimentalBatchQuery, error) {
	const limit = materializer.ExperimentalBatchArgLimit
	arrays := jsonv2.JoinUnmarshalers(
		batchArray[sqlV1BatchQuery](materializer.ExperimentalQueryBatchLimit, materializer.ExperimentalQueryBatchLimit),
		batchArray[sqlV1Cell](limit, limit),
		batchArray[uint16](materializer.MaxSQLArgs, limit),
	)
	var req sqlV1BatchRequest
	body := http.MaxBytesReader(w, r.Body, materializer.ExperimentalBatchWireBytes)
	if err := jsonv2.UnmarshalRead(body, &req, jsonv2.WithUnmarshalers(arrays), jsonv2.RejectUnknownMembers(true)); err != nil || len(req.Queries) == 0 || req.Values == nil {
		return nil, errBatchRequest
	}
	values, err := sqlV1Args(req.Values)
	if err != nil {
		return nil, err
	}
	queries := make([]managedsql.ExperimentalBatchQuery, len(req.Queries))
	used := make([]bool, len(values))
	var budget materializer.ExperimentalBatchBudget
	for i, q := range req.Queries {
		if q.Args == nil {
			return nil, errBatchRequest
		}
		args := make([]any, len(q.Args))
		for j, ref := range q.Args {
			if int(ref) >= len(values) {
				return nil, errBatchRequest
			}
			used[ref] = true
			args[j] = values[ref]
		}
		if err := budget.Add(q.SQL, args); err != nil {
			return nil, err
		}
		queries[i] = managedsql.ExperimentalBatchQuery{SQL: q.SQL, Args: args}
	}
	// The decoded dynamic types distinguish SQL types. Use comparable
	// keys for blobs and preserve the sign of floating-point zero.
	seen := make(map[any]bool, len(values))
	type blob string
	for i, v := range values {
		if !used[i] {
			return nil, errBatchRequest
		}
		switch x := v.(type) {
		case []byte:
			v = blob(x)
		case float64:
			v = math.Float64bits(x)
		}
		if seen[v] {
			return nil, errBatchRequest
		}
		seen[v] = true
	}
	// Until the complete expanded size passes, args only reference values.
	for _, q := range queries {
		for j, v := range q.Args {
			if b, ok := v.([]byte); ok {
				q.Args[j] = bytes.Clone(b)
			}
		}
	}
	return queries, nil
}

func managedSQLBatchV1Handler(host experimentalBatchHost) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		queries, err := decodeSQLBatch(w, r)
		if err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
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
		if err != nil || len(body) > materializer.ExperimentalBatchWireBytes {
			managedOperationUnavailable(w, "query", errBatchEncoding)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}
}
