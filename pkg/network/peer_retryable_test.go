package network

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

func TestFetchDecisionsPreservesRetryablePeerResponse(t *testing.T) {
	for _, tc := range []struct {
		name          string
		code          uint16
		message       string
		wantRetryable bool
	}{
		{name: "not-ready", code: peerErrorRetryable, message: ErrNotReady.Error(), wantRetryable: true},
		{name: "overloaded", code: peerErrorRetryable, message: ErrOverloaded.Error(), wantRetryable: true},
		{name: "generic-rejection", code: 0, message: "peer profile mismatch", wantRetryable: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member := testMember("cluster", "b", "b-token")
			certificate, err := peerCertificate("cluster", "b", "b-token")
			if err != nil {
				t.Fatal(err)
			}
			listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
				Certificates: []tls.Certificate{certificate}, NextProtos: []string{peerALPN},
				MinVersion: tls.VersionTLS13, ClientAuth: tls.RequestClientCert,
			}, newPeerQUICConfig(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			done := make(chan error, 1)
			go func() {
				conn, err := listener.Accept(ctx)
				if err != nil {
					done <- err
					return
				}
				defer conn.CloseWithError(0, "cleanup")
				stream, err := conn.AcceptStream(ctx)
				if err != nil {
					done <- err
					return
				}
				if _, err := readPeerFrame(stream); err != nil {
					done <- err
					return
				}
				response := encodePeerResponseFrame(&peerfb.ResponseT{
					Magic: peerWireMagic, ErrorCode: tc.code, Error: tc.message,
				})
				if err := writeFramedPeerMessage(stream, response); err != nil {
					done <- err
					return
				}
				if err := stream.Close(); err != nil {
					done <- err
					return
				}
				<-ctx.Done()
				done <- nil
			}()
			t.Cleanup(func() {
				cancel()
				_ = listener.Close()
				select {
				case err := <-done:
					if err != nil && ctx.Err() == nil {
						t.Errorf("peer response server: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Error("peer response server did not finish")
				}
			})
			member.PeerURL = "quic://" + listener.Addr().String()
			transport := NewTransport("cluster", "a", &quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{member}}, "a-token")
			defer transport.Close()

			_, err = transport.FetchDecisions(ctx, member.ID, 1, 1)
			if err == nil {
				t.Fatal("peer error response succeeded")
			}
			if got := errors.Is(err, ErrPeerRetryable); got != tc.wantRetryable {
				t.Fatalf("retryable classification=%t, want %t: %v", got, tc.wantRetryable, err)
			}
			if tc.wantRetryable && !strings.Contains(err.Error(), "peer rejected request: "+tc.message) {
				t.Fatalf("peer diagnostic text lost: %v", err)
			}
		})
	}
}
