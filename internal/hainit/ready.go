package hainit

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"os"
	"time"
)

// ManagedTLSPaths locates optional TLS certificate, key, and CA files.
type ManagedTLSPaths struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string
}

// Enabled reports whether any TLS path is configured.
func (p ManagedTLSPaths) Enabled() bool {
	return p.CertFile != "" || p.KeyFile != "" || p.ClientCAFile != ""
}

// ManagedReadyClient builds an HTTP client for readiness probes.
func ManagedReadyClient(paths ManagedTLSPaths, caFile, serverName string) (*http.Client, error) {
	client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if caFile == "" && !paths.Enabled() {
		return client, nil
	}
	if caFile == "" {
		return nil, errors.New("managed TLS readiness requires a CA file")
	}
	if (paths.CertFile == "") != (paths.KeyFile == "") {
		return nil, errors.New("managed TLS client requires both certificate and key files")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if paths.CertFile != "" {
		certificate, err := tls.LoadX509KeyPair(paths.CertFile, paths.KeyFile)
		if err != nil {
			return nil, errors.New("invalid managed TLS client certificate")
		}
		config.Certificates = []tls.Certificate{certificate}
	}
	data, err := os.ReadFile(caFile)
	if err != nil {
		return nil, errors.New("managed TLS readiness CA unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("managed TLS readiness CA contains no certificate")
	}
	config.RootCAs = roots
	client.Transport = &http.Transport{TLSClientConfig: config}
	return client, nil
}

// CheckReady verifies the managed host readiness endpoint returns 204.
func CheckReady(ctx context.Context, client *http.Client, endpoint, token string) error {
	if token == "" {
		return errors.New("private API authentication token required")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("invalid readiness endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("managed host not ready")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("managed host not ready")
	}
	return nil
}
