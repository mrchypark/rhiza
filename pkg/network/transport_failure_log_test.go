package network

import (
	"bytes"
	"log"
	"strings"
	"testing"
	"time"
)

func TestShouldLogConnectionFailureRateLimit(t *testing.T) {
	tr := &Transport{}
	base := time.Date(2026, 12, 21, 4, 0, 0, 0, time.UTC)

	if !tr.shouldLogConnectionFailure(base) {
		t.Fatal("expected first transport failure to be logged")
	}
	if tr.shouldLogConnectionFailure(base.Add(time.Second)) {
		t.Fatal("expected repeat failure within interval to be suppressed")
	}
	if tr.shouldLogConnectionFailure(base.Add(peerPoolFailureLogInterval - time.Nanosecond)) {
		t.Fatal("expected repeat failure just before interval to be suppressed")
	}
	if !tr.shouldLogConnectionFailure(base.Add(peerPoolFailureLogInterval)) {
		t.Fatal("expected failure after interval to be logged")
	}
}

func TestLogConnectionCountsWithDetailIncludesOpAndPhase(t *testing.T) {
	prev := log.Writer()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(prev)

	tr := &Transport{configID: 1}
	tr.logConnectionCountsWithDetail("rpc_failure", "op=ReadIndex phase=stream-open")
	line := buf.String()
	if !strings.Contains(line, "PEER_POOL_CONNECTIONS event=rpc_failure") || !strings.Contains(line, "op=ReadIndex phase=stream-open") {
		t.Fatalf("unexpected diagnostic log line: %q", line)
	}
}
