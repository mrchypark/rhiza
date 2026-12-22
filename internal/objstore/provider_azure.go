//go:build azure

package objstore

import (
	"net/http"
	"strings"

	kitlog "github.com/go-kit/log"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/azure"
)

const azureEnabled = true

func newAzureBucket(cfg Config, metrics *bucketMetrics, supervised bool) (objstore.Bucket, error) {
	providerConfig := azure.DefaultConfig
	// SAS and endpoint query parameters are not eligible for the
	// current-blob GET probe. Decide before issuing any request.
	metrics.azureVersioned = !strings.Contains(cfg.AzureConnectionString, "SharedAccessSignature=") &&
		!strings.Contains(cfg.AzureConnectionString, "?") && !strings.Contains(cfg.Endpoint, "?")
	if supervised {
		providerConfig.StorageCreateContainer = false
	}
	providerConfig.AzTenantID, providerConfig.ClientID, providerConfig.ClientSecret = cfg.AzureTenantID, cfg.AzureClientID, cfg.AzureClientSecret
	providerConfig.StorageAccountName, providerConfig.StorageAccountKey = cfg.AzureStorageAccount, cfg.AzureStorageAccountKey
	providerConfig.StorageConnectionString, providerConfig.ContainerName = cfg.AzureConnectionString, cfg.Bucket
	providerConfig.UserAssignedID, providerConfig.MaxRetries = cfg.AzureUserAssignedID, cfg.MaxRetries
	if cfg.Endpoint != "" {
		providerConfig.Endpoint = cfg.Endpoint
	}
	return azure.NewBucketWithConfig(kitlog.NewNopLogger(), providerConfig,
		"rhiza", func(next http.RoundTripper) http.RoundTripper { return metrics.transport(next) })
}

func isAzureBucket(raw objstore.Bucket) bool {
	_, ok := raw.(*azure.Bucket)
	return ok
}
