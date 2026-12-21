//go:build no_azure

package objstore

import (
	"fmt"

	"github.com/thanos-io/objstore"
)

func newAzureBucket(Config, *bucketMetrics, bool) (objstore.Bucket, error) {
	return nil, fmt.Errorf("azure provider is disabled in this build (no_azure)")
}

func isAzureBucket(objstore.Bucket) bool { return false }
