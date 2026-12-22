package objstore

import (
	"context"
	"fmt"
	"os"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"
)

// Provider is the object storage provider type.
type Provider string

const (
	ProviderS3         Provider = "s3"
	ProviderGCS        Provider = "gcs"
	ProviderAzure      Provider = "azure"
	ProviderFilesystem Provider = "filesystem"
)

// Config holds object storage configuration.
type Config struct {
	Provider Provider `json:"provider"`

	// Filesystem configuration
	FilesystemDir          string `json:"filesystem_dir,omitempty"`
	Endpoint               string `json:"endpoint,omitempty"`
	Bucket                 string `json:"bucket,omitempty"`
	Region                 string `json:"region,omitempty"`
	Insecure               bool   `json:"insecure,omitempty"`
	MaxRetries             int    `json:"max_retries,omitempty"`
	AccessKey              string `json:"access_key,omitempty"`
	SecretKey              string `json:"secret_key,omitempty"`
	SessionToken           string `json:"session_token,omitempty"`
	ServiceAccount         string `json:"service_account,omitempty"`
	AzureTenantID          string `json:"azure_tenant_id,omitempty"`
	AzureClientID          string `json:"azure_client_id,omitempty"`
	AzureClientSecret      string `json:"azure_client_secret,omitempty"`
	AzureStorageAccount    string `json:"azure_storage_account,omitempty"`
	AzureStorageAccountKey string `json:"azure_storage_account_key,omitempty"`
	AzureConnectionString  string `json:"azure_connection_string,omitempty"`
	AzureUserAssignedID    string `json:"azure_user_assigned_id,omitempty"`

	// Prefix for all objects
	Prefix string `json:"prefix,omitempty"`
}

type replayObservationContextKey struct{}

// WithReplayObservation opts in to same-identity RoundTrip grouping when the
// context is passed to NewBucketWithContext. The context is only an observer
// selector; its cancellation and deadline are not used to construct the
// provider bucket.
func WithReplayObservation(ctx context.Context) context.Context {
	return context.WithValue(ctx, replayObservationContextKey{}, true)
}

// NewBucket creates a metered bucket with supplemental replay grouping
// disabled. S3 HTTP request and retry-metadata counters are unchanged.
func NewBucket(cfg Config) (*MeteredBucket, error) {
	return newBucket(cfg, false, false)
}

// NewBucketWithContext uses ctx only to select explicitly requested
// measurement observers. It does not pass ctx to the underlying provider.
func NewBucketWithContext(ctx context.Context, cfg Config) (*MeteredBucket, error) {
	return newBucketWithContext(ctx, cfg, false)
}

// NewBucketForSupervisedStartup forbids remote provisioning before WAL admission.
// Azure containers must already exist; ordinary startup retains auto-creation.
func NewBucketForSupervisedStartup(ctx context.Context, cfg Config) (*MeteredBucket, error) {
	return NewBucketWithoutProvisioning(ctx, cfg)
}

// NewBucketWithoutProvisioning disables Azure container auto-creation and does
// not check existence. The returned writable bucket can mutate storage later.
func NewBucketWithoutProvisioning(ctx context.Context, cfg Config) (*MeteredBucket, error) {
	return newBucketWithContext(ctx, cfg, true)
}

func newBucketWithContext(ctx context.Context, cfg Config, supervised bool) (*MeteredBucket, error) {
	var observeReplay bool
	if ctx != nil {
		observeReplay, _ = ctx.Value(replayObservationContextKey{}).(bool)
	}
	return newBucket(cfg, observeReplay && cfg.Provider != ProviderFilesystem, supervised)
}

func newBucket(cfg Config, observeReplay, supervised bool) (*MeteredBucket, error) {
	if err := ValidateConfig(cfg); err != nil {
		return nil, err
	}
	metrics := &bucketMetrics{replayGroupingEnabled: observeReplay}
	var bucket objstore.Bucket
	var err error
	switch cfg.Provider {
	case ProviderFilesystem:
		bucket, err = newFilesystemBucket(cfg)
	case ProviderS3:
		bucket, err = newS3Bucket(cfg, metrics)
	case ProviderGCS:
		bucket, err = newGCSBucket(cfg, metrics)
	case ProviderAzure:
		bucket, err = newAzureBucket(cfg, metrics, supervised)
	default:
		return nil, fmt.Errorf("unsupported provider: %s", cfg.Provider)
	}
	if err != nil {
		return nil, err
	}
	return newMeteredBucket(bucket, metrics), nil
}

// ValidateConfig rejects invalid or silently ignored provider options before
// callers create durable local state.
func ValidateConfig(cfg Config) error {
	switch cfg.Provider {
	case ProviderFilesystem:
		return nil
	case ProviderS3:
		if !s3Enabled {
			return fmt.Errorf("s3 provider is disabled in this build (rebuild with -tags s3)")
		}
		if cfg.Bucket == "" {
			return fmt.Errorf("S3 bucket is required")
		}
	case ProviderGCS:
		if !gcsEnabled {
			return fmt.Errorf("gcs provider is disabled in this build (rebuild with -tags gcs)")
		}
		if cfg.Bucket == "" {
			return fmt.Errorf("GCS bucket is required")
		}
		if cfg.Endpoint != "" || cfg.Insecure {
			return fmt.Errorf("GCS endpoint and insecure overrides are unsupported")
		}
	case ProviderAzure:
		if !azureEnabled {
			return fmt.Errorf("azure provider is disabled in this build (rebuild with -tags azure)")
		}
		if cfg.Bucket == "" || (cfg.AzureStorageAccount == "" && cfg.AzureConnectionString == "") {
			return fmt.Errorf("Azure container and storage account are required")
		}
		if cfg.Insecure {
			return fmt.Errorf("Azure insecure transport is unsupported")
		}
	default:
		return fmt.Errorf("unsupported provider: %s", cfg.Provider)
	}
	return nil
}

func newFilesystemBucket(cfg Config) (objstore.Bucket, error) {
	if cfg.FilesystemDir == "" {
		cfg.FilesystemDir = "./objstore"
	}

	return filesystem.NewBucket(cfg.FilesystemDir)
}

// LoadConfig loads object storage configuration from environment.
func LoadConfig() Config {
	provider := Provider(os.Getenv("RHIZA_OBJSTORE_PROVIDER"))
	if provider == "" {
		provider = ProviderFilesystem
	}

	cfg := Config{
		Provider:       provider,
		Prefix:         os.Getenv("RHIZA_OBJSTORE_PREFIX"),
		Endpoint:       os.Getenv("RHIZA_OBJSTORE_ENDPOINT"),
		Bucket:         os.Getenv("RHIZA_OBJSTORE_BUCKET"),
		Region:         os.Getenv("AWS_REGION"),
		ServiceAccount: os.Getenv("RHIZA_OBJSTORE_SERVICE_ACCOUNT"),
		AzureTenantID:  os.Getenv("RHIZA_OBJSTORE_AZURE_TENANT_ID"), AzureClientID: os.Getenv("RHIZA_OBJSTORE_AZURE_CLIENT_ID"),
		AzureClientSecret: os.Getenv("RHIZA_OBJSTORE_AZURE_CLIENT_SECRET"), AzureStorageAccount: os.Getenv("RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT"),
		AzureStorageAccountKey: os.Getenv("RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT_KEY"), AzureConnectionString: os.Getenv("RHIZA_OBJSTORE_AZURE_CONNECTION_STRING"),
		AzureUserAssignedID: os.Getenv("RHIZA_OBJSTORE_AZURE_USER_ASSIGNED_ID"),
	}

	switch provider {
	case ProviderFilesystem:
		cfg.FilesystemDir = os.Getenv("RHIZA_FILESYSTEM_DIR")
		if cfg.FilesystemDir == "" {
			cfg.FilesystemDir = "./objstore"
		}
	case ProviderS3:
		cfg.Insecure = os.Getenv("RHIZA_OBJSTORE_INSECURE") == "true"
	}

	return cfg
}
