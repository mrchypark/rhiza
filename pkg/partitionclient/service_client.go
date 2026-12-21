package partitionclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
)

const (
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	maxServiceResp    = 1 << 20
)

type inClusterServiceClient struct {
	baseURL   string
	tokenFile string
	client    *http.Client
}

// NewInClusterServiceClient constructs a minimal read-only Kubernetes API
// client from the mounted service account without importing pkg/operator or
// object-storage SDKs. It returns the client and its namespace.
func NewInClusterServiceClient(namespace string) (ServiceGetter, string, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	if host == "" {
		return nil, "", fmt.Errorf("KUBERNETES_SERVICE_HOST is required")
	}
	port := os.Getenv("KUBERNETES_SERVICE_PORT_HTTPS")
	if port == "" {
		port = "443"
	}
	if namespace == "" {
		data, err := os.ReadFile(path.Join(serviceAccountDir, "namespace"))
		if err != nil {
			return nil, "", fmt.Errorf("read service account namespace: %w", err)
		}
		namespace = strings.TrimSpace(string(data))
		if namespace == "" {
			return nil, "", fmt.Errorf("service account namespace is empty")
		}
	}
	caData, err := os.ReadFile(path.Join(serviceAccountDir, "ca.crt"))
	if err != nil {
		return nil, "", fmt.Errorf("read service account CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caData) {
		return nil, "", fmt.Errorf("service account CA contains no certificate")
	}
	return &inClusterServiceClient{
		baseURL:   "https://" + net.JoinHostPort(host, port),
		tokenFile: path.Join(serviceAccountDir, "token"),
		client: &http.Client{
			Timeout:   15 * time.Second,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}},
		},
	}, namespace, nil
}

func (c *inClusterServiceClient) Get(ctx context.Context, apiPath string, out any) error {
	if !strings.HasPrefix(apiPath, "/") {
		return fmt.Errorf("invalid API path %q", apiPath)
	}
	tokenBytes, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return fmt.Errorf("read service account token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+apiPath, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+string(bytes.TrimSpace(tokenBytes)))
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("kubernetes API returned HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, maxServiceResp)).Decode(out)
}
