package partitionclient

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"time"
)

// FeedServerTLS creates a TLS 1.3 configuration for an http.Server serving
// FeedHandler. Use a dedicated, persistent Ed25519 key. The self-signed leaf
// is valid for one year; renew it with the same key before it expires.
// FeedHandler's resolver must still authenticate and authorize each request.
func FeedServerTLS(key ed25519.PrivateKey) (*tls.Config, error) {
	if len(key) != ed25519.PrivateKeySize || !key.Equal(ed25519.NewKeyFromSeed(key.Seed())) {
		return nil, errors.New("invalid partition feed private key")
	}
	key = bytes.Clone(key)
	now := time.Now()
	leaf := &x509.Certificate{
		NotBefore: now.Add(-5 * time.Minute), NotAfter: now.AddDate(1, 0, 0),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, key.Public(), key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}, nil
}

// PinnedRemoteFeedSource is RemoteFeedSource over TLS 1.3 with the server's
// exact Ed25519 public key as its identity instead of a CA and DNS name.
// It never follows redirects or falls back to HTTP.
func PinnedRemoteFeedSource(endpoint, token string, wait time.Duration, pin ed25519.PublicKey) (Source, error) {
	if len(pin) != ed25519.PublicKeySize || bytes.Equal(pin, make([]byte, ed25519.PublicKeySize)) {
		return nil, errors.New("invalid partition feed public key")
	}
	pin = bytes.Clone(pin)
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // VerifyConnection authenticates the exact pinned key instead of DNS/CA.
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) != 1 || !pin.Equal(state.PeerCertificates[0].PublicKey) {
				return errors.New("partition feed public key mismatch")
			}
			leaf := state.PeerCertificates[0]
			roots := x509.NewCertPool()
			roots.AddCert(leaf)
			_, err := leaf.Verify(x509.VerifyOptions{Roots: roots})
			return err
		},
	}
	// net/http can continue dialing after request cancellation. Bound both
	// connection phases independently of the long-poll wait.
	return remoteFeedSource(endpoint, token, wait, &http.Transport{
		DialContext:         (&net.Dialer{Timeout: defaultSourceTimeout}).DialContext,
		TLSClientConfig:     cfg,
		TLSHandshakeTimeout: defaultSourceTimeout,
		IdleConnTimeout:     90 * time.Second,
	})
}
