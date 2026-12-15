package main

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/mrchypark/rhiza/internal/batchwire"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
)

var errBatchEncoding = errors.New("invalid batch response")

// The batch route must be registered inside managedHandler's authenticated
// mux; it does not provide authentication by itself. It is not yet public.
type experimentalBatchHost interface {
	ExperimentalQueryBatch(context.Context, []managedsql.ExperimentalBatchQuery) (managedsql.ExperimentalQueryBatchResponse, error)
}

func registerManagedSQLBatchV1(mux *http.ServeMux, host *managedsql.Host) {
	mux.HandleFunc("/v1/sql/query-batch", managedSQLBatchV1Handler(host))
}

func decodeSQLBatch(w http.ResponseWriter, r *http.Request) ([]managedsql.ExperimentalBatchQuery, error) {
	if types := r.Header.Values("Content-Type"); len(types) != 1 || types[0] != batchwire.ContentType {
		return nil, errors.New("invalid batch request content type")
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, batchwire.MaxRequestBytes))
	if err != nil {
		return nil, err
	}
	return batchwire.DecodeRequest(r.Context(), body)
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
		// Finish encoding before committing a successful status.
		body, err := batchwire.EncodeResponse(r.Context(), result)
		if err != nil || len(body) > materializer.ExperimentalBatchWireBytes {
			managedOperationUnavailable(w, "query", errBatchEncoding)
			return
		}
		w.Header().Set("Content-Type", batchwire.ContentType)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	}
}
