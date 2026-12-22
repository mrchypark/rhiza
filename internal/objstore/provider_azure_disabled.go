//go:build !azure

package objstore

import (
	"fmt"

	"github.com/thanos-io/objstore"
)

const azureEnabled = false

func newAzureBucket(Config, *bucketMetrics, bool) (objstore.Bucket, error) {
	return nil, fmt.Errorf("azure provider is disabled in this build (rebuild with -tags azure)")
}

func isAzureBucket(objstore.Bucket) bool { return false }
