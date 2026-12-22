//go:build !s3 || !gcs || !azure

package objstore

import (
	"strings"
	"testing"
)

func TestDisabledProvidersReturnExplicitErrors(t *testing.T) {
	if _, err := newS3Bucket(Config{Provider: ProviderS3, Bucket: "b", Endpoint: "127.0.0.1:9000", Region: "us-east-1", Insecure: true}, &bucketMetrics{}); err != nil && !strings.Contains(err.Error(), "-tags s3") {
		t.Fatalf("unexpected s3 error: %v", err)
	}
	if _, err := newGCSBucket(Config{Provider: ProviderGCS, Bucket: "b"}, &bucketMetrics{}); err != nil && !strings.Contains(err.Error(), "-tags gcs") {
		t.Fatalf("unexpected gcs error: %v", err)
	}
	if _, err := newAzureBucket(Config{Provider: ProviderAzure, Bucket: "b", AzureStorageAccount: "acct", AzureStorageAccountKey: "key"}, &bucketMetrics{}, false); err != nil && !strings.Contains(err.Error(), "-tags azure") {
		t.Fatalf("unexpected azure error: %v", err)
	}
}
