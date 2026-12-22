//go:build !s3

package objstore

import (
	"context"
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
)

const s3Enabled = false

func newS3Bucket(Config, *bucketMetrics) (objstore.Bucket, error) {
	return nil, fmt.Errorf("s3 provider is disabled in this build (rebuild with -tags s3)")
}

func isS3Bucket(objstore.Bucket) bool { return false }

func conditionalS3Conflict(context.Context, error) bool { return false }

func s3ObjectVersion(io.ReadCloser) (*objstore.ObjectVersion, bool, error) { return nil, false, nil }
