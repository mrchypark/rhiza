//go:build no_s3

package objstore

import (
	"context"
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
)

func newS3Bucket(Config, *bucketMetrics) (objstore.Bucket, error) {
	return nil, fmt.Errorf("s3 provider is disabled in this build (no_s3)")
}

func isS3Bucket(objstore.Bucket) bool { return false }

func conditionalS3Conflict(context.Context, error) bool { return false }

func s3ObjectVersion(io.ReadCloser) (*objstore.ObjectVersion, bool, error) { return nil, false, nil }
