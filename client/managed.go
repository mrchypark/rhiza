package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

// NewManagedExactNumbers configures a client for a reference host whose SQL
// request decoder preserves JSON numbers exactly. Do not use with older hosts.
func NewManagedExactNumbers(endpoints []string, transport *http.Client, timeout time.Duration) (*Client, error) {
	c, err := New(endpoints, transport, timeout)
	if err == nil {
		if err := c.requireManagedReset(); err != nil {
			return nil, err
		}
		c.exactManagedNumbers = true
	}
	return c, err
}

// A custom transport must implement and forward this method to the transport
// that actually owns its persistent connections.
func (c *Client) requireManagedReset() error {
	t := c.http.Transport
	if t == nil {
		t = http.DefaultTransport
	}
	if _, ok := t.(interface{ CloseIdleConnections() }); !ok {
		return errors.New("managed HTTP requires a transport that implements and forwards CloseIdleConnections")
	}
	return nil
}

func managedArgs(args []any, exactNumbers bool) ([]any, error) {
	out := make([]any, len(args))
	for i, arg := range args {
		switch v := arg.(type) {
		case nil, bool, string, float64:
			out[i] = v
		case []byte:
			out[i] = map[string]string{"$rhiza_blob": base64.StdEncoding.EncodeToString(v)}
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, json.Number:
			if !exactNumbers {
				return nil, errors.New("integer SQL arguments require a reference host with an exact-number decoder and NewManagedExactNumbers")
			}
			out[i] = v
		default:
			return nil, fmt.Errorf("unsupported managed HTTP SQL argument %T: integer types cannot be preserved by the reference host decoder", arg)
		}
	}
	return out, nil
}

func decodeManaged(body []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	return d.Decode(dst)
}

func normalizeManagedRows(rows [][]any) error {
	for _, row := range rows {
		for i, value := range row {
			n, ok := value.(json.Number)
			if !ok {
				continue
			}
			if strings.ContainsAny(string(n), ".eE") {
				f, err := n.Float64()
				if err != nil {
					return fmt.Errorf("invalid SQL floating point result: %w", err)
				}
				row[i] = f
			} else {
				v, err := n.Int64()
				if err != nil {
					return fmt.Errorf("SQL integer result outside int64 range: %w", err)
				}
				row[i] = v
			}
		}
	}
	return nil
}

// LegacyQuery invokes the legacy managed reference host. Set Consistency to linearizable
// explicitly for its quorum read barrier; the default is local.
// JSON integer cells become int64, fractional cells float64. The current wire
// format cannot distinguish blobs from text or integral reals from integers.
func (c *Client) LegacyQuery(ctx context.Context, req network.QueryRequest) (network.QueryResponse, error) {
	var result network.QueryResponse
	args, err := managedArgs(req.Args, c.exactManagedNumbers)
	if err != nil {
		return result, err
	}
	req.Args = args
	body, err := json.Marshal(req)
	if err != nil {
		return result, err
	}
	response, err := c.Read(ctx, "/query", body)
	if err != nil {
		return result, err
	}
	if err := decodeManaged(response.Body, &result); err != nil {
		return result, fmt.Errorf("decode query response: %w", err)
	}
	if err := normalizeManagedRows(result.Rows); err != nil {
		return network.QueryResponse{}, err
	}
	return result, nil
}

// LegacyExecute submits one legacy managed SQL mutation, without automatic retries.
// A response decoding failure is also an unknown outcome.
func (c *Client) LegacyExecute(ctx context.Context, req network.ExecuteRequest) (network.ExecuteResponse, error) {
	var result network.ExecuteResponse
	args, err := managedArgs(req.Args, c.exactManagedNumbers)
	if err != nil {
		return result, err
	}
	req.Args = args
	req.Statements = append([]types.SQLStatement(nil), req.Statements...)
	for i := range req.Statements {
		req.Statements[i].Args, err = managedArgs(req.Statements[i].Args, c.exactManagedNumbers)
		if err != nil {
			return result, err
		}
	}
	body, err := json.Marshal(req)
	if err != nil {
		return result, err
	}
	response, err := c.Mutate(ctx, "/execute", body)
	if err != nil {
		return result, err
	}
	if err := decodeManaged(response.Body, &result); err != nil {
		c.http.CloseIdleConnections()
		return result, fmt.Errorf("%w: decode execute response: %v", ErrOutcomeUnknown, err)
	}
	for _, statement := range result.Statements {
		if err := normalizeManagedRows(statement.Rows); err != nil {
			c.http.CloseIdleConnections()
			return network.ExecuteResponse{}, fmt.Errorf("%w: decode execute result: %v", ErrOutcomeUnknown, err)
		}
	}
	return result, nil
}

// Migrate targets the managed reference-host /v1/sql/migrate endpoint.
// It sends the whole plan once; a failed or lost response may leave a committed
// prefix or an uncertain migration. The endpoint must exist on the server.
func (c *Client) Migrate(ctx context.Context, migrations []types.Migration) error {
	if err := c.requireManagedReset(); err != nil {
		return err
	}
	migrations = append([]types.Migration{}, migrations...)
	for i := range migrations {
		migrations[i].Statements = append([]types.SQLStatement(nil), migrations[i].Statements...)
		for j := range migrations[i].Statements {
			var err error
			migrations[i].Statements[j].Args, err = managedArgs(migrations[i].Statements[j].Args, c.exactManagedNumbers)
			if err != nil {
				return err
			}
		}
	}
	body, err := json.Marshal(struct {
		Migrations []types.Migration `json:"migrations"`
	}{migrations})
	if err != nil {
		return err
	}
	state := c.preferred.Load()
	index := uint32(state) % uint32(len(c.endpoints))
	response, err := c.call(ctx, c.endpoints[index], "/v1/sql/migrate", body)
	if err != nil {
		c.http.CloseIdleConnections()
		return &MigrationOutcomeUnknownError{Cause: err}
	}
	if response.StatusCode != http.StatusNoContent {
		c.http.CloseIdleConnections()
		return &MigrationOutcomeUnknownError{StatusCode: response.StatusCode}
	}
	return nil
}

// MigrationOutcomeUnknownError means a migration plan may have applied in
// part. Retain the complete original plan and reconcile through the host's
// supported recovery path; HTTP status alone cannot establish its outcome.
type MigrationOutcomeUnknownError struct {
	StatusCode int
	Cause      error
}

func (e *MigrationOutcomeUnknownError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("migration outcome unknown: %v", e.Cause)
	}
	return fmt.Sprintf("migration outcome unknown: HTTP %d", e.StatusCode)
}

func (e *MigrationOutcomeUnknownError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrOutcomeUnknown, e.Cause}
	}
	return []error{ErrOutcomeUnknown}
}

// Close closes idle connections in the pool owned by NewManagedBearer. It does
// not close caller-owned HTTP transports or interrupt in-flight requests.
func (c *Client) Close() error {
	if t, ok := c.http.Transport.(*bearerTransport); ok {
		t.CloseIdleConnections()
	}
	return nil
}
