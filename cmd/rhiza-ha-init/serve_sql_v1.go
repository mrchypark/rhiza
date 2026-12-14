package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"math"
	"net/http"
	"strconv"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// SQL v1 cells distinguish SQL text from binary values. Integer values are
// signed decimal strings; SQL does not support unsigned integers above MaxInt64.
type sqlV1Cell struct {
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value,omitempty"`
}

type sqlV1Statement struct {
	SQL                  string                        `json:"sql"`
	Args                 []sqlV1Cell                   `json:"args,omitempty"`
	WantRows             bool                          `json:"want_rows,omitempty"`
	ExpectedRowsAffected *int64                        `json:"expected_rows_affected,omitempty"`
	ExpectedReturnedRows *int64                        `json:"expected_returned_rows,omitempty"`
	OutputRefs           []types.SQLStatementOutputRef `json:"output_refs,omitempty"`
}

type sqlV1Query struct {
	SQL         string      `json:"sql"`
	Args        []sqlV1Cell `json:"args,omitempty"`
	Consistency string      `json:"consistency,omitempty"`
}

type sqlV1Execute struct {
	RequestID  string              `json:"request_id"`
	SQL        string              `json:"sql,omitempty"`
	Args       []sqlV1Cell         `json:"args,omitempty"`
	WantRows   bool                `json:"want_rows,omitempty"`
	RequireOne bool                `json:"require_one,omitempty"`
	Statements []sqlV1Statement    `json:"statements,omitempty"`
	Migration  *types.SQLMigration `json:"migration,omitempty"`
}

func sqlV1Args(cells []sqlV1Cell) ([]any, error) {
	if cells == nil {
		return nil, nil
	}
	args := make([]any, len(cells))
	for i, cell := range cells {
		v := bytes.TrimSpace(cell.Value)
		invalid := errors.New("invalid SQL cell")
		switch cell.Type {
		case "null":
			if len(v) != 0 {
				return nil, invalid
			}
		case "int64", "bytes", "text":
			if len(v) < 2 || v[0] != '"' {
				return nil, invalid
			}
			var s string
			if json.Unmarshal(v, &s) != nil {
				return nil, invalid
			}
			switch cell.Type {
			case "int64":
				n, err := strconv.ParseInt(s, 10, 64)
				if err != nil || strconv.FormatInt(n, 10) != s {
					return nil, invalid
				}
				args[i] = n
			case "bytes":
				b, err := base64.StdEncoding.Strict().DecodeString(s)
				if err != nil || base64.StdEncoding.EncodeToString(b) != s {
					return nil, invalid
				}
				args[i] = b
			case "text":
				args[i] = s
			}
		case "bool":
			if string(v) != "true" && string(v) != "false" {
				return nil, invalid
			}
			args[i] = string(v) == "true"
		case "float":
			if len(v) == 0 || (v[0] != '-' && (v[0] < '0' || v[0] > '9')) {
				return nil, invalid
			}
			var n float64
			if json.Unmarshal(v, &n) != nil || math.IsNaN(n) || math.IsInf(n, 0) {
				return nil, invalid
			}
			args[i] = n
		default:
			return nil, invalid
		}
	}
	return args, nil
}

type sqlV1OutputCell struct {
	Type  string `json:"type"`
	Value any    `json:"value,omitempty"`
}

func sqlV1Rows(rows [][]any) ([][]sqlV1OutputCell, error) {
	if rows == nil {
		return nil, nil
	}
	out := make([][]sqlV1OutputCell, len(rows))
	for i, row := range rows {
		out[i] = make([]sqlV1OutputCell, len(row))
		for j, value := range row {
			cell := sqlV1OutputCell{}
			switch v := value.(type) {
			case nil:
				cell.Type = "null"
			case int64:
				cell.Type, cell.Value = "int64", strconv.FormatInt(v, 10)
			case []byte:
				cell.Type, cell.Value = "bytes", base64.StdEncoding.EncodeToString(v)
			case string:
				if !utf8.ValidString(v) {
					return nil, errors.New("invalid SQL result")
				}
				cell.Type, cell.Value = "text", v
			case float64:
				if math.IsInf(v, 0) || math.IsNaN(v) {
					return nil, errors.New("invalid SQL result")
				}
				cell.Type, cell.Value = "float", v
			case bool:
				cell.Type, cell.Value = "bool", v
			default:
				return nil, errors.New("invalid SQL result")
			}
			out[i][j] = cell
		}
	}
	return out, nil
}

type sqlV1StatementResult struct {
	RowsAffected int64               `json:"rows_affected,omitempty"`
	LastInsertID int64               `json:"last_insert_id,omitempty"`
	Columns      []string            `json:"columns,omitempty"`
	Rows         [][]sqlV1OutputCell `json:"rows,omitempty"`
}

type sqlV1ExecuteResult struct {
	types.MutationReceipt
	Statements []sqlV1StatementResult `json:"statements,omitempty"`
}

func sqlV1Columns(columns []string) error {
	for _, column := range columns {
		if !utf8.ValidString(column) {
			return errors.New("invalid SQL result")
		}
	}
	return nil
}

func sqlV1EncodeExecute(result managedsql.ExecuteResponse) (sqlV1ExecuteResult, error) {
	statements := make([]sqlV1StatementResult, len(result.Statements))
	for i, s := range result.Statements {
		if err := sqlV1Columns(s.Columns); err != nil {
			return sqlV1ExecuteResult{}, err
		}
		rows, err := sqlV1Rows(s.Rows)
		if err != nil {
			return sqlV1ExecuteResult{}, err
		}
		statements[i] = sqlV1StatementResult{s.RowsAffected, s.LastInsertID, s.Columns, rows}
	}
	return sqlV1ExecuteResult{result.MutationReceipt, statements}, nil
}

func sqlV1Decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	body := http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes)
	if jsonv2.UnmarshalRead(body, dst, jsonv2.RejectUnknownMembers(true)) != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	return true
}

func registerManagedSQLV1(mux *http.ServeMux, host *managedsql.Host) {
	mux.HandleFunc("/v1/sql/query", func(w http.ResponseWriter, r *http.Request) {
		var req *sqlV1Query
		if !sqlV1Decode(w, r, &req) {
			return
		}
		if req == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		args, err := sqlV1Args(req.Args)
		if err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		result, err := host.Query(r.Context(), managedsql.QueryRequest{SQL: req.SQL, Args: args, Consistency: req.Consistency})
		if err != nil {
			managedOperationUnavailable(w, "query", err)
			return
		}
		rows, err := sqlV1Rows(result.Rows)
		if err != nil {
			managedOperationUnavailable(w, "query", err)
			return
		}
		if err := sqlV1Columns(result.Columns); err != nil {
			managedOperationUnavailable(w, "query", err)
			return
		}
		payload := struct {
			Columns      []string            `json:"columns"`
			Rows         [][]sqlV1OutputCell `json:"rows"`
			AppliedSlot  uint64              `json:"applied_slot"`
			ConsensusTip uint64              `json:"consensus_tip"`
		}{result.Columns, rows, result.AppliedSlot, result.ConsensusTip}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
	mux.HandleFunc("/v1/sql/execute", func(w http.ResponseWriter, r *http.Request) {
		var req *sqlV1Execute
		if !sqlV1Decode(w, r, &req) {
			return
		}
		if req == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		args, err := sqlV1Args(req.Args)
		if err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		stmts := make([]types.SQLStatement, len(req.Statements))
		for i, s := range req.Statements {
			args, err := sqlV1Args(s.Args)
			if err != nil {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			stmts[i] = types.SQLStatement{SQL: s.SQL, Args: args, WantRows: s.WantRows, ExpectedRowsAffected: s.ExpectedRowsAffected, ExpectedReturnedRows: s.ExpectedReturnedRows, OutputRefs: s.OutputRefs}
		}
		result, err := host.Execute(r.Context(), managedsql.ExecuteRequest{RequestID: req.RequestID, SQL: req.SQL, Args: args, WantRows: req.WantRows, RequireOne: req.RequireOne, Statements: stmts, Migration: req.Migration})
		if err != nil {
			managedOperationUnavailable(w, "execute", err)
			return
		}
		payload, err := sqlV1EncodeExecute(result)
		if err != nil {
			managedOperationUnavailable(w, "execute", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
	// Resolve only the retained SQL original selected by the caller; never
	// accept replacement SQL. A failed conversion after recovery remains an
	// unknown outcome and must not encourage the caller to resubmit a write.
	mux.HandleFunc("/v1/sql/recover", func(w http.ResponseWriter, r *http.Request) {
		var selector *network.RequestStatusRequest
		if !sqlV1Decode(w, r, &selector) {
			return
		}
		if selector == nil || selector.Kind != "sql" || selector.RequestID == "" {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		result, err := host.RecoverRequest(r.Context(), *selector)
		if err != nil || result.Kind != "sql" || string(result.RequestID) != selector.RequestID || result.SQL == nil {
			managedOperationUnavailable(w, "request-recover", network.ErrCommitUnknown)
			return
		}
		payload, err := sqlV1EncodeExecute(*result.SQL)
		if err != nil {
			managedOperationUnavailable(w, "request-recover", network.ErrCommitUnknown)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
}
