//go:build no_gcs

package objstore

import (
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
)

func newGCSBucket(Config, *bucketMetrics) (objstore.Bucket, error) {
	return nil, fmt.Errorf("gcs provider is disabled in this build (no_gcs)")
}

func isGCSBucket(objstore.Bucket) bool { return false }

func gcsObjectVersion(io.ReadCloser) (*objstore.ObjectVersion, bool) { return nil, false }
