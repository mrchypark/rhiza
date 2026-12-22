//go:build !gcs

package objstore

import (
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
)

const gcsEnabled = false

func newGCSBucket(Config, *bucketMetrics) (objstore.Bucket, error) {
	return nil, fmt.Errorf("gcs provider is disabled in this build (rebuild with -tags gcs)")
}

func isGCSBucket(objstore.Bucket) bool { return false }

func gcsObjectVersion(io.ReadCloser) (*objstore.ObjectVersion, bool) { return nil, false }
