//go:build no_s3 || no_gcs || no_azure

package objstore

import (
	"strings"
	"testing"
)

func TestDisabledProvidersReturnExplicitErrors(t *testing.T) {
	if _, err := newS3Bucket(Config{Provider: ProviderS3, Bucket: "b", Endpoint: "127.0.0.1:9000", Region: "us-east-1", Insecure: true}, &bucketMetrics{}); err != nil && !strings.Contains(err.Error(), "no_s3") {
		t.Fatalf("unexpected s3 error: %v", err)
	}
	if _, err := newGCSBucket(Config{Provider: ProviderGCS, Bucket: "b"}, &bucketMetrics{}); err != nil && !strings.Contains(err.Error(), "no_gcs") {
		t.Fatalf("unexpected gcs error: %v", err)
	}
	if _, err := newAzureBucket(Config{Provider: ProviderAzure, Bucket: "b", AzureStorageAccount: "acct", AzureStorageAccountKey: "key"}, &bucketMetrics{}, false); err != nil && !strings.Contains(err.Error(), "no_azure") {
		t.Fatalf("unexpected azure error: %v", err)
	}
}
