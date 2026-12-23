//go:build s3

package objstore

import (
	"context"
	"errors"
	"io"
	"net/http"

	kitlog "github.com/go-kit/log"
	minio "github.com/minio/minio-go/v7"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/s3"
)

const s3Enabled = true

func newS3Bucket(cfg Config, metrics *bucketMetrics) (objstore.Bucket, error) {
	metrics.s3UploadETag = true
	return s3.NewBucketWithConfig(kitlog.NewNopLogger(), s3.Config{
		Bucket: cfg.Bucket, Endpoint: cfg.Endpoint, Region: cfg.Region, Insecure: cfg.Insecure,
		AWSSDKAuth: cfg.AccessKey == "", AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey,
		SessionToken: cfg.SessionToken, MaxRetries: cfg.MaxRetries,
	}, "rhiza", func(next http.RoundTripper) http.RoundTripper {
		return metrics.transport(wrapTestObserver(cfg.Endpoint, next))
	})
}

func isS3Bucket(raw objstore.Bucket) bool {
	_, ok := raw.(*s3.Bucket)
	return ok
}

func conditionalS3Conflict(ctx context.Context, err error) bool {
	if !expectsCondition(ctx) {
		return false
	}
	var response minio.ErrorResponse
	return errors.As(err, &response) && response.StatusCode == http.StatusConflict && response.Code == "ConditionalRequestConflict"
}

func s3ObjectVersion(stream io.ReadCloser) (*objstore.ObjectVersion, bool, error) {
	obj, ok := stream.(*minio.Object)
	if !ok {
		return nil, false, nil
	}
	// The pinned Thanos S3 Get calls Read(nil) before returning. Stat
	// therefore returns the cached GET ObjectInfo, not a new HEAD.
	info, err := obj.Stat()
	if err != nil {
		return nil, true, err
	}
	if info.ETag == "" {
		return nil, true, nil
	}
	return &objstore.ObjectVersion{Type: objstore.ETag, Value: info.ETag}, true, nil
}
