package partitionclient

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestPinnedFeedCertificateRenewal(t *testing.T) {
	pin, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := FeedServerTLS(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(renewed.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	leaf.NotBefore, leaf.NotAfter = time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pin, key)
	if err != nil {
		t.Fatal(err)
	}
	var active atomic.Pointer[tls.Config]
	active.Store(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	var requests atomic.Int32
	srv := httptest.NewUnstartedServer(FeedHandler(func(*http.Request) (ResolvedSource, error) {
		requests.Add(1)
		return ResolvedSource{Scope: Scope{SourceID: "src", Partition: "A", Table: "items"}, Key: "tok", Source: func(context.Context) (Snapshot, error) {
			return Snapshot{SourceID: "src", Partition: "A", Table: "items", Slot: 1, Columns: []string{"partition_id"}}, nil
		}}, nil
	}, nil))
	srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return active.Load(), nil
	}}
	srv.StartTLS()
	defer srv.Close()
	source, err := PinnedRemoteFeedSource(srv.URL, "tok", 0, pin)
	if err != nil {
		t.Fatal(err)
	}
	var invalid x509.CertificateInvalidError
	if _, err := source(t.Context()); !errors.As(err, &invalid) || invalid.Reason != x509.Expired || requests.Load() != 0 {
		t.Fatalf("expired certificate: requests=%d err=%v", requests.Load(), err)
	}
	active.Store(renewed)
	if got, err := source(t.Context()); err != nil || got.Slot != 1 || requests.Load() != 1 {
		t.Fatalf("same-key renewal: requests=%d slot=%d err=%v", requests.Load(), got.Slot, err)
	}
}
