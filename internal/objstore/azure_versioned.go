package objstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/thanos-io/objstore"
)

type azureGetKey struct{}

// A DownloadStream may retry both before returning and during Read.
// Only a single complete response can supply the version to OpenVersioned.
type azureGet struct {
	mu       sync.Mutex
	path     string
	attempts int
	size     int64
	etag     string
}

const azureBufferLimit = 9 << 20

func (g *azureGet) observe(req *http.Request, res *http.Response, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.attempts++
	if g.attempts != 1 || err != nil || res == nil || res.StatusCode != http.StatusOK ||
		req.URL.RawQuery != "" || !strings.HasSuffix(req.URL.Path, g.path) ||
		res.Header.Get("Content-Range") != "" || res.Uncompressed || res.Header.Get("Content-Encoding") != "" ||
		res.ContentLength <= 0 || res.ContentLength > azureBufferLimit {
		return
	}
	// The generated Azure SDK sets x-ms-range directly, without canonicalizing.
	for key := range req.Header {
		if strings.EqualFold(key, "Range") || strings.EqualFold(key, "x-ms-range") {
			return
		}
	}
	if lengths := res.Header.Values("Content-Length"); len(lengths) != 1 || lengths[0] != strconv.FormatInt(res.ContentLength, 10) {
		return
	}
	tags := res.Header.Values("ETag")
	if len(tags) != 1 {
		return
	}
	tag := tags[0]
	if !validAzureETag(tag) {
		return
	}
	// Attributes and If-Match use the exact wire value, including any quotes.
	g.etag, g.size = tag, res.ContentLength
}

// Floci Azure 0.15.0 returns unquoted lowercase UUIDs.
var azureBareUUID = regexp.MustCompile("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")

func validAzureETag(tag string) bool {
	if len(tag) < 3 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return len(tag) == 36 && azureBareUUID.MatchString(tag)
	}
	for _, c := range tag[1 : len(tag)-1] {
		if c < 0x21 || c > 0x7e || c == '"' {
			return false
		}
	}
	return true
}

func (g *azureGet) version() (string, int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.attempts != 1 {
		return "", 0
	}
	return g.etag, g.size
}

func (b *MeteredBucket) openAzureVersioned(ctx context.Context, name string) (io.ReadCloser, *objstore.ObjectVersion, error) {
	if !b.metrics.azureVersioned || (!strings.HasSuffix(name, "/archive/head.bin") && name != "archive/head.bin") {
		return nil, nil, nil
	}
	g := &azureGet{path: "/" + b.Name() + "/" + name}
	r, err := b.Get(context.WithValue(ctx, azureGetKey{}, g), name)
	if err != nil {
		return nil, nil, err
	}
	tag, size := g.version()
	if tag == "" {
		return nil, nil, r.Close()
	}
	// RetryReader may resume the body after returning the original headers.
	// Read through EOF before exposing its version. Leave room for Buffer's
	// final read so it never grows a second proof-sized allocation.
	buf := bytes.NewBuffer(make([]byte, 0, size+1+bytes.MinRead))
	n, err := buf.ReadFrom(io.LimitReader(r, size+1))
	if err = errors.Join(err, r.Close()); err != nil {
		return nil, nil, err
	}
	if final, _ := g.version(); final != tag {
		return nil, nil, nil
	}
	if n != size {
		return nil, nil, io.ErrUnexpectedEOF
	}
	return &bufferedObject{buf}, &objstore.ObjectVersion{Type: objstore.ETag, Value: tag}, nil
}

type bufferedObject struct{ buf *bytes.Buffer }

func (b *bufferedObject) Read(p []byte) (int, error) { return b.buf.Read(p) }
func (*bufferedObject) Close() error                 { return nil }

// TakeBufferedObject consumes the remaining verified bytes without copying.
// The caller still enforces its own format limit and closes the reader.
func TakeBufferedObject(r io.Reader) ([]byte, bool) {
	b, ok := r.(*bufferedObject)
	if !ok {
		return nil, false
	}
	return b.buf.Next(b.buf.Len()), true
}
