package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/mrchypark/rhiza/internal/hainit"
)

type managedTLSPaths = hainit.ManagedTLSPaths

func validateManagedTLSPaths(p managedTLSPaths) error {
	if p.CertFile == "" && p.KeyFile == "" && p.ClientCAFile == "" {
		return nil
	}
	if p.CertFile == "" || p.KeyFile == "" {
		return errors.New("managed TLS requires both certificate and key files")
	}
	return nil
}

func newManagedServerTLSConfig(paths managedTLSPaths) (*tls.Config, error) {
	if err := validateManagedTLSPaths(paths); err != nil {
		return nil, err
	}
	if _, _, err := loadManagedServerTLS(paths); err != nil {
		return nil, err
	}
	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			certificate, roots, err := loadManagedServerTLS(paths)
			if err != nil {
				return nil, err
			}
			config := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}
			if roots != nil {
				config.ClientCAs = roots
				config.ClientAuth = tls.RequireAndVerifyClientCert
			} else {
				config.ClientAuth = tls.NoClientCert
			}
			return config, nil
		},
	}
	return config, nil
}

func loadManagedServerTLS(paths managedTLSPaths) (tls.Certificate, *x509.CertPool, error) {
	certificate, err := tls.LoadX509KeyPair(paths.CertFile, paths.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("load managed TLS certificate: %w", err)
	}
	if paths.ClientCAFile == "" {
		return certificate, nil, nil
	}
	data, err := os.ReadFile(paths.ClientCAFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("load managed TLS client CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return tls.Certificate{}, nil, errors.New("managed TLS client CA contains no certificate")
	}
	return certificate, roots, nil
}

func managedReadyClient(paths managedTLSPaths, caFile, serverName string) (*http.Client, error) {
	return hainit.ManagedReadyClient(paths, caFile, serverName)
}
