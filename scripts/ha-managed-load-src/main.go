package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	service "github.com/mrchypark/rhiza/client"
)

const table = "ha_managed_load"

type config struct {
	RatePerSecond  int           `json:"rate_per_second"`
	TokenFile      string        `json:"token_file"`
	Mode           string        `json:"mode"`
	URLs           string        `json:"urls"`
	RunID          string        `json:"run_id"`
	Phase          string        `json:"phase"`
	Duration       time.Duration `json:"duration_ns"`
	Concurrency    int           `json:"concurrency"`
	Seed           int64         `json:"seed"`
	WritePercent   int           `json:"write_percent"`
	Timeout        time.Duration `json:"timeout_ns"`
	StartFile      string        `json:"start_file"`
	ACKFiles       string        `json:"ack_files"`
	OperationFiles string        `json:"operation_files"`
	Output         string        `json:"output"`
}

type attempt struct {
	URL        string  `json:"url"`
	HTTPStatus int     `json:"http_status"`
	Code       string  `json:"code"`
	Error      string  `json:"error"`
	ElapsedMS  float64 `json:"elapsed_ms"`
}

type operation struct {
	ResponseSnippet  string    `json:"response_snippet,omitempty"`
	Kind             string    `json:"kind"`
	ID               string    `json:"id"`
	Payload          string    `json:"payload,omitempty"`
	Started          time.Time `json:"started_at"`
	ElapsedMS        float64   `json:"elapsed_ms"`
	HTTPStatus       int       `json:"http_status"`
	Code             string    `json:"code"`
	ReceiptErrorCode string    `json:"error_code"`
	Status           string    `json:"status"`
	Outcome          string    `json:"outcome"`
	Success          bool      `json:"success"`
	Unknown          bool      `json:"unknown"`
	Error            string    `json:"error"`
	Slot             uint64    `json:"slot,omitempty"`
	Applied          uint64    `json:"applied_slot,omitempty"`
	Attempts         []attempt `json:"http_attempts"`
}

type ack struct {
	ID      string `json:"id"`
	Payload string `json:"payload"`
	Slot    uint64 `json:"slot"`
}

type envelope struct {
	Code             string   `json:"code"`
	Status           string   `json:"status"`
	ErrorCode        string   `json:"error_code"`
	Slot             uint64   `json:"slot"`
	RetryThroughSlot uint64   `json:"retry_through_slot"`
	RowsAffected     int64    `json:"rows_affected"`
	AppliedSlot      uint64   `json:"applied_slot"`
	Columns          []string `json:"columns"`
	Rows             [][]any  `json:"rows"`
}

type traceKey struct{}
type requestTrace struct {
	attempts []attempt
	redact   func(string) string
}
type wireTransport struct {
	base  http.RoundTripper
	token string
}

func readToken(path string) (string, error) {
	if path == "" {
		return "", errors.New("private bearer token file required")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("cannot open private bearer token file")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0027 != 0 {
		return "", errors.New("bearer token file must be regular, non-world-readable and non-group-writable")
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 {
		return "", errors.New("cannot read bounded private bearer token file")
	}
	token := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if token == "" || !regexp.MustCompile("^[A-Za-z0-9._~+/=-]+$").MatchString(token) {
		return "", errors.New("invalid private bearer token file contents")
	}
	return token, nil
}

// Include every read failover attempt and response-body time in the evidence.
func (w wireTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	copyReq := req.Clone(req.Context())
	copyReq.GetBody = nil // Disable transport-level replay of a mutation.
	switch copyReq.URL.Path {
	case "/sql/execute":
		copyReq.URL.Path = "/execute"
	case "/sql/query":
		copyReq.URL.Path = "/query"
	default:
		return nil, errors.New("unsupported managed host route")
	}
	copyReq.Header.Set("Authorization", "Bearer "+w.token)
	redact := func(value string) string { return strings.ReplaceAll(value, w.token, "[REDACTED]") }
	a := attempt{URL: copyReq.URL.String()}
	resp, err := w.base.RoundTrip(copyReq)
	if resp != nil {
		a.HTTPStatus = resp.StatusCode
		if err == nil {
			var data []byte
			data, err = io.ReadAll(io.LimitReader(resp.Body, (17<<20)+1))
			closeErr := resp.Body.Close()
			if err == nil {
				err = closeErr
			}
			if len(data) > 17<<20 && err == nil {
				err = errors.New("response exceeds limit")
			}
			var body envelope
			_ = json.Unmarshal(data, &body)
			a.Code = redact(body.Code)
			resp.Body = io.NopCloser(bytes.NewReader(data))
		} else if resp.Body != nil {
			_ = resp.Body.Close()
		}
	}
	if err != nil {
		a.Error = redact(err.Error())
		err = errors.New(a.Error)
		resp = nil
	}
	a.ElapsedMS = float64(time.Since(start)) / float64(time.Millisecond)
	if trace, ok := req.Context().Value(traceKey{}).(*requestTrace); ok {
		trace.attempts = append(trace.attempts, a)
		trace.redact = redact
	}
	return resp, err
}

func newClient(c config, transport http.RoundTripper) (*service.Client, error) {
	token, err := readToken(c.TokenFile)
	if err != nil {
		return nil, err
	}
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConnsPerHost = c.Concurrency
		transport = t
	}
	return service.New(strings.Split(c.URLs, ","), &http.Client{Transport: wireTransport{base: transport, token: token}}, c.Timeout)
}

func call(ctx context.Context, client *service.Client, kind, id, payload, sql string, args []any) (operation, envelope) {
	op := operation{Kind: kind, ID: id, Payload: payload, Started: time.Now().UTC(), Attempts: []attempt{}}
	body := map[string]any{"sql": sql, "args": args}
	path := "/sql/query"
	if kind == "write" || kind == "init" {
		path = "/sql/execute"
		body["request_id"] = id
	} else {
		body["consistency"] = "linearizable"
	}
	data, _ := json.Marshal(body) // Inputs are only strings, integers and string args.
	trace := &requestTrace{}
	ctx = context.WithValue(ctx, traceKey{}, trace)
	start := time.Now()
	var resp service.Response
	var err error
	if path == "/sql/execute" {
		resp, err = client.Mutate(ctx, path, data)
	} else {
		resp, err = client.Read(ctx, path, data)
	}
	op.ElapsedMS = float64(time.Since(start)) / float64(time.Millisecond)
	op.Attempts = trace.attempts
	op.HTTPStatus = resp.StatusCode
	snippet := string(resp.Body)
	if trace.redact != nil {
		snippet = trace.redact(snippet)
	}
	op.ResponseSnippet = snippet[:min(len(snippet), 4096)]
	var result envelope
	decodeErr := json.Unmarshal(resp.Body, &result)
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(resp.Body, &fields)
	_, hasRows := fields["rows"]
	op.Code, op.Status, op.Slot, op.Applied = result.Code, result.Status, result.Slot, result.AppliedSlot
	op.ReceiptErrorCode = result.ErrorCode
	if err != nil {
		op.Error = err.Error()
	} else if decodeErr != nil {
		op.Error = decodeErr.Error()
	}
	validHTTP := resp.StatusCode >= 200 && resp.StatusCode < 300 && decodeErr == nil && result.Code == ""
	if path == "/sql/execute" {
		validReceipt := validHTTP && result.Slot > 0 && result.RetryThroughSlot >= result.Slot
		switch {
		case validReceipt && result.Status == "rejected":
			op.Outcome = "rejected"
		case err == nil && validReceipt && result.Status == "committed" && result.ErrorCode == "" && (kind == "init" || result.RowsAffected == 1):
			op.Success, op.Outcome = true, "ack"
		default:
			op.Unknown = true
			switch {
			case result.Code == "commit_unknown":
				op.Outcome = "commit_unknown"
			case len(op.Attempts) > 0 && op.Attempts[len(op.Attempts)-1].Error != "":
				op.Outcome = "transport_unknown"
			case resp.StatusCode < 200 || resp.StatusCode >= 300:
				op.Outcome = "http_error"
			default:
				op.Outcome = "invalid_receipt"
			}
		}
	} else {
		op.Success = err == nil && validHTTP && len(result.Columns) > 0 && hasRows
		op.Outcome = "read_error"
		if op.Success {
			op.Outcome = "read_success"
		}
	}
	if trace.redact != nil {
		op.Code, op.Status, op.ReceiptErrorCode, op.Error = trace.redact(op.Code), trace.redact(op.Status), trace.redact(op.ReceiptErrorCode), trace.redact(op.Error)
		op.ResponseSnippet = trace.redact(op.ResponseSnippet)
	}
	return op, result
}

type sink struct {
	mu        sync.Mutex
	ops, acks *os.File
	err       error
	records   []operation
}

func (s *sink) add(op operation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, op)
	if s.err != nil {
		return
	}
	s.err = json.NewEncoder(s.ops).Encode(op)
	if s.err == nil && op.Kind == "write" && op.Success {
		s.err = json.NewEncoder(s.acks).Encode(ack{op.ID, op.Payload, op.Slot})
	}
}

func writeJSON(path string, value any) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(value)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func distribution(values []float64) map[string]float64 {
	sort.Float64s(values)
	out := map[string]float64{"p50_ms": 0, "p95_ms": 0, "p99_ms": 0, "max_ms": 0}
	if len(values) > 0 {
		for key, q := range map[string]float64{"p50_ms": .50, "p95_ms": .95, "p99_ms": .99, "max_ms": 1} {
			out[key] = values[int(math.Ceil(q*float64(len(values))))-1]
		}
	}
	return out
}

func aggregate(records []operation, kind string, elapsed time.Duration) map[string]any {
	var all, success, failed []float64
	unknown, wireAttempts, wireErrors := 0, 0, 0
	kinds, statuses := map[string]int{}, map[int]int{}
	for _, r := range records {
		if r.Kind != kind {
			continue
		}
		all = append(all, r.ElapsedMS)
		kinds[r.Outcome]++
		if r.Success {
			success = append(success, r.ElapsedMS)
		} else {
			failed = append(failed, r.ElapsedMS)
		}
		if r.Unknown {
			unknown++
		}
		for _, a := range r.Attempts {
			wireAttempts++
			statuses[a.HTTPStatus]++
			if a.Error != "" || a.HTTPStatus < 200 || a.HTTPStatus >= 300 || a.Code != "" {
				wireErrors++
			}
		}
	}
	return map[string]any{
		"attempts": len(all), "success": len(success), "errors": len(failed), "unknown": unknown,
		"outcomes": kinds, "http_attempts": wireAttempts, "http_errors": wireErrors, "http_statuses": statuses,
		"attempt_ops_per_second": float64(len(all)) / elapsed.Seconds(), "success_ops_per_second": float64(len(success)) / elapsed.Seconds(),
		"latency": distribution(all), "success_latency": distribution(success), "error_latency": distribution(failed),
	}
}

func identity(c config, n uint64) (string, string, bool) {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", c.Seed, n)))
	return fmt.Sprintf("%s-%s-%d", c.RunID, c.Phase, n), hex.EncodeToString(sum[:16]), binary.BigEndian.Uint64(sum[:8])%100 < uint64(c.WritePercent)
}

func sentinel(c config) (string, string) {
	sum := sha256.Sum256([]byte("sentinel/" + c.RunID))
	return c.RunID + "-sentinel", hex.EncodeToString(sum[:16])
}

func validSentinel(result envelope, id, runID, payload string) bool {
	return len(result.Columns) == 3 && result.Columns[0] == "id" && result.Columns[1] == "run_id" && result.Columns[2] == "payload" &&
		len(result.Rows) == 1 && len(result.Rows[0]) == 3 && result.Rows[0][0] == id && result.Rows[0][1] == runID && result.Rows[0][2] == payload
}

func runLoad(ctx context.Context, c config, client *service.Client, s *sink) error {
	if err := writeJSON(filepath.Join(c.Output, "ready.json"), c); err != nil {
		return err
	}
	if c.StartFile != "" {
		deadline := time.Now().Add(time.Minute)
		for {
			info, err := os.Stat(c.StartFile)
			if err == nil {
				if !info.Mode().IsRegular() {
					return errors.New("start-file must be a regular file")
				}
				break
			}
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if time.Now().After(deadline) {
				return errors.New("start-file deadline exceeded")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	start := time.Now()
	if err := writeJSON(filepath.Join(c.Output, "started.json"), map[string]any{"started_at": start.UTC(), "config": c}); err != nil {
		return err
	}
	deadline := start.Add(c.Duration)
	admission, stopAdmission := context.WithDeadline(ctx, deadline)
	defer stopAdmission()
	ticker := time.NewTicker(time.Second / time.Duration(c.RatePerSecond))
	defer ticker.Stop()
	var sequence atomic.Uint64
	var wg sync.WaitGroup
	for range c.Concurrency {
		wg.Go(func() {
			for ctx.Err() == nil && time.Now().Before(deadline) {
				select {
				case <-admission.Done():
					return
				case <-ticker.C:
				}
				if time.Now().After(deadline) {
					return
				}
				n := sequence.Add(1)
				id, payload, write := identity(c, n)
				var op operation
				if write {
					op, _ = call(ctx, client, "write", id, payload, "INSERT INTO "+table+" (id,run_id,payload) VALUES (?,?,?)", []any{id, c.RunID, payload})
				} else {
					var result envelope
					sentinelID, sentinelPayload := sentinel(c)
					op, result = call(ctx, client, "read", id, sentinelPayload, "SELECT id,run_id,payload FROM "+table+" WHERE id = ?", []any{sentinelID})
					if op.Success && !validSentinel(result, sentinelID, c.RunID, sentinelPayload) {
						op.Success, op.Outcome, op.Error = false, "invalid_sentinel", "sentinel ID, run_id or payload mismatch"
					}
				}
				s.add(op)
				s.mu.Lock()
				failed := s.err != nil
				s.mu.Unlock()
				if failed {
					return
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if s.err != nil {
		return s.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeJSON(filepath.Join(c.Output, "summary.json"), map[string]any{
		"config": c, "started_at": start.UTC(), "finished_at": time.Now().UTC(), "elapsed_seconds": elapsed.Seconds(),
		"admission_seconds": c.Duration.Seconds(), "drain_seconds": math.Max(0, elapsed.Seconds()-c.Duration.Seconds()),
		"read": aggregate(s.records, "read", elapsed), "write": aggregate(s.records, "write", elapsed),
	})
}

func readLines(paths string, visit func([]byte) error) error {
	for _, path := range strings.Split(paths, ",") {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			if err := visit(scanner.Bytes()); err != nil {
				f.Close()
				return fmt.Errorf("%s: %w", path, err)
			}
		}
		scanErr, closeErr := scanner.Err(), f.Close()
		if scanErr != nil {
			return scanErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func verify(ctx context.Context, c config, client *service.Client, s *sink) error {
	acks := map[string]ack{}
	err := readLines(c.ACKFiles, func(data []byte) error {
		var a ack
		if json.Unmarshal(data, &a) != nil || a.ID == "" || a.Payload == "" || a.Slot == 0 {
			return errors.New("invalid ACK")
		}
		if _, found := acks[a.ID]; found {
			return errors.New("duplicate ACK")
		}
		acks[a.ID] = a
		return nil
	})
	if err != nil {
		return err
	}
	var submitted []operation
	seen := map[string]bool{}
	if c.OperationFiles != "" {
		err = readLines(c.OperationFiles, func(data []byte) error {
			var op operation
			if json.Unmarshal(data, &op) != nil {
				return errors.New("invalid operation")
			}
			if op.Kind != "write" {
				return nil
			}
			if op.ID == "" || op.Payload == "" || seen[op.ID] {
				return errors.New("invalid or duplicate submitted ID")
			}
			a, found := acks[op.ID]
			if op.Success != found || found && (a.Payload != op.Payload || a.Slot != op.Slot || op.Outcome != "ack" || op.Unknown) {
				return errors.New("ACK ledger does not match submitted write")
			}
			seen[op.ID] = true
			submitted = append(submitted, op)
			return nil
		})
		if err != nil {
			return err
		}
		for id := range acks {
			if !seen[id] {
				return errors.New("ACK absent from submitted ledger")
			}
		}
	} else {
		for _, a := range acks {
			submitted = append(submitted, operation{Kind: "write", ID: a.ID, Payload: a.Payload, Slot: a.Slot, Success: true, Outcome: "ack"})
		}
	}
	if len(submitted) == 0 {
		return errors.New("no submitted writes or ACKs to verify")
	}
	// Stable order makes readback evidence reproducible across map iteration.
	sort.Slice(submitted, func(i, j int) bool { return submitted[i].ID < submitted[j].ID })
	readbacks, err := os.OpenFile(filepath.Join(c.Output, "submitted-readback.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer readbacks.Close()
	mismatches, unknownPresent, unknownAbsent, verifiedACKs, checked := 0, 0, 0, 0, 0
	originalOutcomes := map[string]int{}
	for _, original := range submitted {
		originalOutcomes[original.Outcome]++
	}
	start := time.Now()
	batchFailed := false
	for offset := 0; offset < len(submitted); offset += 64 {
		batch := submitted[offset:min(offset+64, len(submitted))]
		args := make([]any, len(batch))
		expected := map[string]bool{}
		for i, original := range batch {
			args[i] = original.ID
			expected[original.ID] = true
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")
		op, result := call(ctx, client, "verify", fmt.Sprintf("batch-%d", offset/64), "", "SELECT id,payload FROM "+table+" WHERE id IN ("+placeholders+")", args)
		valid := op.Success && len(result.Columns) == 2 && result.Columns[0] == "id" && result.Columns[1] == "payload" && len(result.Rows) <= len(batch)
		found := map[string]string{}
		if valid {
			for _, row := range result.Rows {
				if len(row) != 2 {
					valid = false
					break
				}
				id, idOK := row[0].(string)
				payload, payloadOK := row[1].(string)
				_, duplicate := found[id]
				if !idOK || !payloadOK || !expected[id] || duplicate {
					valid = false
					break
				}
				found[id] = payload
			}
		}
		if !valid {
			op.Success = false
			op.Outcome = "invalid_batch"
			batchFailed = true
		}
		batchMismatch := false
		for _, original := range batch {
			row := op
			row.ID, row.Payload = original.ID, original.Payload
			payload, present := found[original.ID]
			if !valid {
				row.Success, row.Outcome = false, "batch_unverified"
			} else {
				checked++
				switch {
				case present && payload != original.Payload:
					row.Success, row.Outcome = false, "readback_mismatch"
				case original.Success:
					if !present || result.AppliedSlot < original.Slot {
						row.Success, row.Outcome = false, "readback_mismatch"
					} else {
						verifiedACKs++
					}
				case original.Unknown:
					if present {
						unknownPresent++
						row.Outcome = "unknown_present_not_ack"
					} else {
						unknownAbsent++
						row.Outcome = "unknown_absent_unresolved"
					}
				default:
					if present {
						row.Success, row.Outcome = false, "rejected_write_present"
					} else {
						row.Outcome = "rejected_absent"
					}
				}
				if !row.Success {
					mismatches++
					batchMismatch = true
				}
			}
			if err := json.NewEncoder(readbacks).Encode(map[string]any{"batch_id": op.ID, "original": original, "readback": row, "present": valid && present, "verified": valid}); err != nil {
				return err
			}
		}
		if batchMismatch {
			op.Success, op.Outcome = false, "batch_readback_mismatch"
		}
		s.add(op)
		if batchFailed {
			break
		}
	}
	if err := readbacks.Close(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	elapsed := time.Since(start)
	if err := writeJSON(filepath.Join(c.Output, "summary.json"), map[string]any{"config": c, "ack_ids": len(acks), "verified_ack_ids": verifiedACKs, "submitted_ids": len(submitted), "verified_submitted_ids": checked, "unverified_submitted_ids": len(submitted) - checked, "batch_size_limit": 64, "original_outcomes": originalOutcomes, "unknown_present_not_ack": unknownPresent, "unknown_absent_unresolved": unknownAbsent, "mismatches": mismatches, "elapsed_seconds": elapsed.Seconds(), "verify": aggregate(s.records, "verify", elapsed)}); err != nil {
		return err
	}
	if mismatches != 0 || batchFailed || checked != len(submitted) {
		return fmt.Errorf("ACK verification failed: ids=%d mismatches=%d unverified=%d", len(acks), mismatches, len(submitted)-checked)
	}
	return nil
}

func execute(ctx context.Context, c config, transport http.RoundTripper) error {
	client, err := newClient(c, transport)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.Output), 0700); err != nil {
		return err
	}
	if err := os.Mkdir(c.Output, 0700); err != nil {
		return err
	}
	ops, err := os.OpenFile(filepath.Join(c.Output, "operations.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer ops.Close()
	acks, err := os.OpenFile(filepath.Join(c.Output, "acks.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer acks.Close()
	s := &sink{ops: ops, acks: acks}
	switch c.Mode {
	case "init":
		op, _ := call(ctx, client, "init", c.RunID+"-schema", "", "CREATE TABLE IF NOT EXISTS "+table+" (id TEXT PRIMARY KEY, run_id TEXT NOT NULL, payload TEXT NOT NULL)", nil)
		s.add(op)
		if !op.Success {
			err = fmt.Errorf("schema write failed: %s %s", op.Outcome, op.Error)
		} else {
			sentinelID, sentinelPayload := sentinel(c)
			seed, _ := call(ctx, client, "write", sentinelID, sentinelPayload, "INSERT INTO "+table+" (id,run_id,payload) VALUES (?,?,?)", []any{sentinelID, c.RunID, sentinelPayload})
			s.add(seed)
			if !seed.Success {
				err = fmt.Errorf("sentinel seed failed: %s", seed.Outcome)
			} else {
				err = writeJSON(filepath.Join(c.Output, "summary.json"), map[string]any{"config": c, "init": op, "sentinel": seed})
			}
		}
	case "run":
		err = runLoad(ctx, c, client, s)
	case "verify":
		err = verify(ctx, c, client, s)
	default:
		err = errors.New("expected init, run or verify")
	}
	if err == nil {
		err = s.err
	}
	if closeErr := ops.Close(); err == nil {
		err = closeErr
	}
	if closeErr := acks.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return writeJSON(filepath.Join(c.Output, "finished.json"), map[string]any{"finished_at": time.Now().UTC(), "mode": c.Mode, "phase": c.Phase})
}

func parse(args []string) (config, error) {
	c := config{}
	if len(args) == 0 {
		return c, errors.New("expected init, run or verify")
	}
	c.Mode = args[0]
	fs := flag.NewFlagSet("ha-managed-load "+c.Mode, flag.ContinueOnError)
	fs.StringVar(&c.TokenFile, "token-file", "", "required private mounted admin-token file; never pass the token itself")
	fs.StringVar(&c.URLs, "urls", "", "comma-separated same-cluster service endpoints")
	fs.StringVar(&c.RunID, "run-id", "", "unique run scope, 1-20 letters/digits/underscore/hyphen")
	fs.StringVar(&c.Phase, "phase", "", "unique phase, 1-20 letters/digits/underscore/hyphen")
	fs.StringVar(&c.Output, "output", "", "new output directory")
	fs.StringVar(&c.StartFile, "start-file", "", "optional start barrier; one minute deadline")
	fs.StringVar(&c.ACKFiles, "acks", "", "comma-separated ACK ledger paths")
	fs.StringVar(&c.OperationFiles, "operations", "", "optional comma-separated full operation ledgers for all submitted writes")
	fs.DurationVar(&c.Duration, "duration", 180*time.Second, "admission duration, excluding drain")
	fs.IntVar(&c.RatePerSecond, "rate-per-second", 64, "shared admission ceiling across all workers; not maximum service capacity")
	fs.DurationVar(&c.Timeout, "timeout", 5*time.Second, "per HTTP attempt timeout")
	fs.IntVar(&c.Concurrency, "concurrency", 4, "concurrent workers")
	fs.Int64Var(&c.Seed, "seed", 42, "fixed workload seed")
	fs.IntVar(&c.WritePercent, "write-percent", 50, "deterministic write percentage")
	if err := fs.Parse(args[1:]); err != nil {
		return c, err
	}
	if c.TokenFile == "" {
		return c, errors.New("private bearer token file required")
	}
	name := regexp.MustCompile("^[a-zA-Z0-9_-]{1,20}$")
	if fs.NArg() != 0 || c.Output == "" || c.URLs == "" || c.Timeout <= 0 || c.Concurrency < 1 || c.Concurrency > 256 || c.Duration <= 0 || c.Duration > 10*time.Minute || c.WritePercent < 0 || c.WritePercent > 100 || c.RatePerSecond < 1 || c.RatePerSecond > 10000 {
		return c, errors.New("invalid endpoints, output, timeout or load bounds")
	}
	if c.Mode != "init" && c.Mode != "run" && c.Mode != "verify" {
		return c, errors.New("expected init, run or verify")
	}
	if c.Mode != "verify" && !name.MatchString(c.RunID) || c.Mode == "run" && !name.MatchString(c.Phase) || c.Mode == "verify" && c.ACKFiles == "" {
		return c, errors.New("invalid run-id, phase or ACK paths")
	}
	if c.StartFile != "" {
		if _, err := os.Stat(c.StartFile); !errors.Is(err, os.ErrNotExist) {
			return c, errors.New("start-file must not already exist")
		}
	}
	return c, nil
}

func main() {
	c, err := parse(os.Args[1:])
	if err == nil && os.Getenv("GITHUB_ACTIONS") != "true" {
		err = errors.New("actual network execution is CI-only; use unit tests locally")
	}
	if err == nil {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = execute(ctx, c, nil)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
