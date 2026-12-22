//go:build gcs

package objstore

import (
	"context"
	"io"
	"net/http"
	"strconv"

	"cloud.google.com/go/storage"
	kitlog "github.com/go-kit/log"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/gcs"
)

const gcsEnabled = true

func newGCSBucket(cfg Config, metrics *bucketMetrics) (objstore.Bucket, error) {
	providerConfig := gcs.DefaultConfig
	providerConfig.Bucket, providerConfig.ServiceAccount, providerConfig.MaxRetries = cfg.Bucket, cfg.ServiceAccount, cfg.MaxRetries
	return gcs.NewBucketWithConfig(context.Background(), kitlog.NewNopLogger(), providerConfig,
		"rhiza", func(next http.RoundTripper) http.RoundTripper { return metrics.transport(next) })
}

func isGCSBucket(raw objstore.Bucket) bool {
	_, ok := raw.(*gcs.Bucket)
	return ok
}

func gcsObjectVersion(stream io.ReadCloser) (*objstore.ObjectVersion, bool) {
	reader, ok := stream.(*storage.Reader)
	if !ok {
		return nil, false
	}
	if reader.Attrs.Generation > 0 {
		return &objstore.ObjectVersion{Type: objstore.Generation, Value: strconv.FormatInt(reader.Attrs.Generation, 10)}, true
	}
	return nil, true
}
