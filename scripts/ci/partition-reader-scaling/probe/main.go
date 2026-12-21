package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type metrics struct {
	Mode               string  `json:"mode"`
	Partition          string  `json:"partition,omitempty"`
	Table              string  `json:"table,omitempty"`
	Kind               string  `json:"kind,omitempty"`
	RequestsTotal      uint64  `json:"requests_total,omitempty"`
	BytesSentTotal     uint64  `json:"bytes_sent_total,omitempty"`
	SyncsTotal         uint64  `json:"syncs_total,omitempty"`
	SyncErrorsTotal    uint64  `json:"sync_errors_total,omitempty"`
	BytesReceivedTotal uint64  `json:"bytes_received_total,omitempty"`
	RSSBytes           uint64  `json:"rss_bytes"`
	CPUSeconds         float64 `json:"cpu_seconds"`
}

func readRSSBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}
	return 0
}

func readCPUSeconds() float64 {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	// Fields after closing ')' of comm: state(0) ppid(1) ... utime(11) stime(12)
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 || end+2 >= len(data) {
		return 0
	}
	fields := strings.Fields(string(data[end+2:]))
	if len(fields) < 13 {
		return 0
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return 0
	}
	// Linux default USER_HZ is 100.
	return float64(utime+stime) / 100.0
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func runSource(ctx context.Context, addr string) error {
	token := os.Getenv("SOURCE_PARTITION_TOKEN")
	if token == "" {
		return errors.New("SOURCE_PARTITION_TOKEN is required")
	}
	payloadSize := 64 * 1024
	if raw := os.Getenv("SOURCE_PAYLOAD_BYTES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 4*1024*1024 {
			payloadSize = n
		}
	}
	payloadObj := map[string]any{
		"partition": "A",
		"table":     "read_items",
		"rows":      1,
		"data":      strings.Repeat("r", payloadSize),
	}
	payload, err := json.Marshal(payloadObj)
	if err != nil {
		return err
	}

	var reqTotal atomic.Uint64
	var bytesSent atomic.Uint64

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /partition", func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		want := "Bearer " + token
		if len(got) != len(want) || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		reqTotal.Add(1)
		bytesSent.Add(uint64(len(payload)))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, metrics{
			Mode:           "source",
			RequestsTotal:  reqTotal.Load(),
			BytesSentTotal: bytesSent.Load(),
			RSSBytes:       readRSSBytes(),
			CPUSeconds:     readCPUSeconds(),
		})
	})

	return serveHTTP(ctx, addr, mux)
}

func runReader(ctx context.Context, addr string) error {
	partition := os.Getenv("RHIZA_PARTITION")
	table := os.Getenv("RHIZA_PARTITION_TABLE")
	kind := os.Getenv("RHIZA_PARTITION_KIND")
	srcSvc := os.Getenv("RHIZA_PARTITION_SOURCE_SERVICE")
	token := os.Getenv("RHIZA_PARTITION_TOKEN")
	if partition == "" || srcSvc == "" || token == "" {
		return errors.New("RHIZA_PARTITION, RHIZA_PARTITION_SOURCE_SERVICE, and RHIZA_PARTITION_TOKEN are required")
	}
	refresh := 1 * time.Second
	if raw := os.Getenv("RHIZA_PARTITION_REFRESH_SECONDS"); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			refresh = time.Duration(sec) * time.Second
		}
	}
	port := "8080"
	if raw := os.Getenv("SOURCE_PORT"); raw != "" {
		port = raw
	}
	targetURL := fmt.Sprintf("http://%s:%s/partition", srcSvc, port)

	var syncs atomic.Uint64
	var syncErrs atomic.Uint64
	var bytesRecv atomic.Uint64
	var ready atomic.Bool

	client := &http.Client{Timeout: 5 * time.Second}
	doSync := func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			syncErrs.Add(1)
			return
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			syncErrs.Add(1)
			return
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		n, err := io.Copy(&buf, io.LimitReader(resp.Body, 8*1024*1024))
		if err != nil || resp.StatusCode != http.StatusOK {
			syncErrs.Add(1)
			return
		}
		bytesRecv.Add(uint64(n))
		syncs.Add(1)
		ready.Store(true)
	}

	go func() {
		doSync()
		ticker := time.NewTicker(refresh)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				doSync()
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "not synced", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, metrics{
			Mode:               "reader",
			Partition:          partition,
			Table:              table,
			Kind:               kind,
			SyncsTotal:         syncs.Load(),
			SyncErrorsTotal:    syncErrs.Load(),
			BytesReceivedTotal: bytesRecv.Load(),
			RSSBytes:           readRSSBytes(),
			CPUSeconds:         readCPUSeconds(),
		})
	})

	return serveHTTP(ctx, addr, mux)
}

func serveHTTP(ctx context.Context, addr string, handler http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	addr := ":8080"
	var err error
	if os.Getenv("PROBE_MODE") == "source" {
		err = runSource(ctx, addr)
	} else {
		err = runReader(ctx, addr)
	}
	if err != nil {
		log.Fatal(err)
	}
}
