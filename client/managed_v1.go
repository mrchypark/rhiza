package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

type bearerTransport struct {
	base  *http.Transport
	token string
}

func (t *bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(r)
}
func (t *bearerTransport) CloseIdleConnections() { t.base.CloseIdleConnections() }

// NewManagedBearer creates an owned connection pool with bearer authentication.
// If base is non-nil it is cloned; neither it nor its connections are modified.
func NewManagedBearer(endpoints []string, token string, base *http.Transport, timeout time.Duration) (*Client, error) {
	if token == "" {
		return nil, errors.New("bearer token required")
	}
	if base == nil {
		var ok bool
		base, ok = http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, errors.New("default HTTP transport is not *http.Transport")
		}
	}
	t := &bearerTransport{base: base.Clone(), token: token}
	c, err := New(endpoints, &http.Client{Transport: t}, timeout)
	if err != nil {
		t.CloseIdleConnections()
		return nil, err
	}
	return c, nil
}

type v1Cell struct{ value any }

func (c v1Cell) MarshalJSON() ([]byte, error) {
	var kind string
	var value any
	switch v := c.value.(type) {
	case nil:
		return []byte(`{"type":"null"}`), nil
	case string:
		if !utf8.ValidString(v) {
			return nil, errors.New("invalid UTF-8 SQL text")
		}
		kind, value = "text", v
	case []byte:
		kind, value = "bytes", base64.StdEncoding.EncodeToString(v)
	case bool:
		kind, value = "bool", v
	case float64:
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, errors.New("non-finite SQL real")
		}
		kind, value = "float", v
	case float32:
		if math.IsInf(float64(v), 0) || math.IsNaN(float64(v)) {
			return nil, errors.New("non-finite SQL real")
		}
		kind, value = "float", float64(v)
	case int:
		kind, value = "int64", strconv.FormatInt(int64(v), 10)
	case int8:
		kind, value = "int64", strconv.FormatInt(int64(v), 10)
	case int16:
		kind, value = "int64", strconv.FormatInt(int64(v), 10)
	case int32:
		kind, value = "int64", strconv.FormatInt(int64(v), 10)
	case int64:
		kind, value = "int64", strconv.FormatInt(v, 10)
	case uint:
		return unsignedCell(uint64(v))
	case uint8:
		return unsignedCell(uint64(v))
	case uint16:
		return unsignedCell(uint64(v))
	case uint32:
		return unsignedCell(uint64(v))
	case uint64:
		return unsignedCell(v)
	default:
		return nil, fmt.Errorf("unsupported SQL value %T", c.value)
	}
	return json.Marshal(struct {
		Type  string `json:"type"`
		Value any    `json:"value"`
	}{kind, value})
}
func unsignedCell(v uint64) ([]byte, error) {
	if v > math.MaxInt64 {
		return nil, errors.New("SQL unsigned value exceeds int64")
	}
	return (v1Cell{value: int64(v)}).MarshalJSON()
}

func (c *v1Cell) UnmarshalJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return errors.New("SQL cell must be an object")
	}
	fields := map[string]json.RawMessage{}
	for d.More() {
		keyToken, err := d.Token()
		if err != nil {
			return err
		}
		key, ok := keyToken.(string)
		if !ok || (key != "type" && key != "value") {
			return errors.New("unknown SQL cell member")
		}
		if _, exists := fields[key]; exists {
			return errors.New("duplicate SQL cell member")
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return err
		}
		fields[key] = raw
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("trailing SQL cell data")
	}
	var kind string
	if err := json.Unmarshal(fields["type"], &kind); err != nil {
		return errors.New("SQL cell type required")
	}
	raw, has := fields["value"]
	if kind == "null" {
		if has {
			return errors.New("null cell has value")
		}
		c.value = nil
		return nil
	}
	if !has || bytes.Equal(raw, []byte("null")) {
		return errors.New("SQL cell value required")
	}
	switch kind {
	case "int64":
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return errors.New("invalid int64 cell")
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || strconv.FormatInt(v, 10) != s {
			return errors.New("noncanonical int64 cell")
		}
		c.value = v
	case "bytes":
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return errors.New("invalid bytes cell")
		}
		v, err := base64.StdEncoding.Strict().DecodeString(s)
		if err != nil || base64.StdEncoding.EncodeToString(v) != s {
			return errors.New("noncanonical base64 cell")
		}
		c.value = v
	case "text":
		var s string
		if json.Unmarshal(raw, &s) != nil || !utf8.ValidString(s) {
			return errors.New("invalid text cell")
		}
		c.value = s
	case "bool":
		var v bool
		if json.Unmarshal(raw, &v) != nil {
			return errors.New("invalid boolean cell")
		}
		c.value = v
	case "float":
		var v float64
		if json.Unmarshal(raw, &v) != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("invalid real cell")
		}
		c.value = v
	default:
		return errors.New("unknown SQL cell type")
	}
	return nil
}

func v1Args(args []any) []v1Cell {
	if args == nil {
		return nil
	}
	out := make([]v1Cell, len(args))
	for i, v := range args {
		out[i] = v1Cell{v}
	}
	return out
}
func v1Rows(rows [][]v1Cell) [][]any {
	if rows == nil {
		return nil
	}
	out := make([][]any, len(rows))
	for i, row := range rows {
		out[i] = make([]any, len(row))
		for j, v := range row {
			out[i][j] = v.value
		}
	}
	return out
}

// Query uses the versioned tagged SQL wire. Server support must be
// separately integrated and verified. Set Consistency explicitly as needed.
func (c *Client) Query(ctx context.Context, req network.QueryRequest) (network.QueryResponse, error) {
	var out network.QueryResponse
	wire := struct {
		network.QueryRequest
		Args []v1Cell `json:"args,omitempty"`
	}{req, v1Args(req.Args)}
	body, err := json.Marshal(wire)
	if err != nil {
		return out, err
	}
	if len(body) > network.MaxRequestBodyBytes {
		return out, errors.New("request exceeds limit")
	}
	response, err := c.Read(ctx, "/v1/sql/query", body)
	if err != nil {
		return out, err
	}
	var decoded struct {
		network.QueryResponse
		Rows [][]v1Cell `json:"rows"`
	}
	if err := jsonv2.Unmarshal(response.Body, &decoded); err != nil {
		return out, fmt.Errorf("decode v1 query: %w", err)
	}
	out = decoded.QueryResponse
	out.Rows = v1Rows(decoded.Rows)
	return out, nil
}

// Execute submits one tagged SQL request, never retries it, and treats
// malformed success responses as outcome unknown.
func (c *Client) Execute(ctx context.Context, req network.ExecuteRequest) (network.ExecuteResponse, error) {
	var out network.ExecuteResponse
	type statement struct {
		types.SQLStatement
		Args []v1Cell `json:"args,omitempty"`
	}
	stmts := make([]statement, len(req.Statements))
	for i, s := range req.Statements {
		stmts[i] = statement{s, v1Args(s.Args)}
	}
	wire := struct {
		network.ExecuteRequest
		Args       []v1Cell    `json:"args,omitempty"`
		Statements []statement `json:"statements,omitempty"`
	}{req, v1Args(req.Args), stmts}
	body, err := json.Marshal(wire)
	if err != nil {
		return out, err
	}
	if len(body) > network.MaxRequestBodyBytes {
		return out, errors.New("request exceeds limit")
	}
	response, err := c.Mutate(ctx, "/v1/sql/execute", body)
	if err != nil {
		return out, err
	}
	return c.decodeV1Execute(response.Body)
}

// RecoverManagedSQL resolves the original retained SQL request without
// resubmission, returning its typed receipt and RETURNING rows. Failure does
// not prove the request was not committed.
func (c *Client) RecoverManagedSQL(ctx context.Context, requestID string) (network.ExecuteResponse, error) {
	if err := c.requireManagedReset(); err != nil {
		return network.ExecuteResponse{}, err
	}
	if requestID == "" {
		return network.ExecuteResponse{}, errors.New("request ID required")
	}
	body, err := json.Marshal(struct {
		Kind      string `json:"kind"`
		RequestID string `json:"request_id"`
	}{"sql", requestID})
	if err != nil {
		return network.ExecuteResponse{}, err
	}
	response, err := c.mutate(ctx, "/v1/sql/recover", body)
	if err != nil {
		return network.ExecuteResponse{}, err
	}
	return c.decodeV1Execute(response.Body)
}

func (c *Client) decodeV1Execute(body []byte) (network.ExecuteResponse, error) {
	var out network.ExecuteResponse
	var decoded struct {
		network.ExecuteResponse
		Statements []struct {
			types.SQLStatementResult
			Rows [][]v1Cell `json:"rows"`
		} `json:"statements"`
	}
	if err := jsonv2.Unmarshal(body, &decoded); err != nil {
		c.http.CloseIdleConnections()
		return out, fmt.Errorf("%w: decode v1 execute: %v", ErrOutcomeUnknown, err)
	}
	out = decoded.ExecuteResponse
	out.Statements = make([]types.SQLStatementResult, len(decoded.Statements))
	for i, s := range decoded.Statements {
		out.Statements[i] = s.SQLStatementResult
		out.Statements[i].Rows = v1Rows(s.Rows)
	}
	return out, nil
}
