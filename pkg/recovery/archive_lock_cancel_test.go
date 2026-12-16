package recovery

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/thanos-io/objstore"
)

type cancelAfterLockPutBucket struct {
	objstore.Bucket
	cancel       context.CancelFunc
	afterPut     func()
	putErr       error
	failRead     bool
	puts         int
	canceledRead bool
}

func (b *cancelAfterLockPutBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.puts++
	if err := b.Bucket.Upload(ctx, key, r, opts...); err != nil {
		return err
	}
	if b.puts == 1 {
		b.cancel()
		if b.afterPut != nil {
			b.afterPut()
		}
		return b.putErr
	}
	return nil
}

func (b *cancelAfterLockPutBucket) Attributes(ctx context.Context, key string) (objstore.ObjectAttributes, error) {
	if err := ctx.Err(); err != nil {
		b.canceledRead = true
		return objstore.ObjectAttributes{}, err
	}
	if b.failRead && b.puts > 0 {
		return objstore.ObjectAttributes{}, errors.New("unavailable lease evidence")
	}
	return b.Bucket.Attributes(ctx, key)
}

func TestArchiveLockCanceledAfterConditionalPut(t *testing.T) {
	for _, mode := range []string{"publication", "gc", "other owner", "successor", "changed expiry", "unreadable", "ambiguous PUT"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			b := &cancelAfterLockPutBucket{Bucket: objstore.NewInMemBucket(), cancel: cancel}
			defer b.Close()
			m := NewManager(b, "cluster", 1)
			defer m.Close()
			reader := NewManager(b.Bucket, "cluster", 1)
			defer reader.Close()
			key := m.publicationLockKey()
			wantErr := context.Canceled
			switch mode {
			case "gc":
				key = m.gcLockKey()
			case "ambiguous PUT":
				b.putErr = errors.New("lost conditional PUT acknowledgement")
				wantErr = b.putErr
			case "unreadable":
				b.failRead = true
			case "other owner", "successor", "changed expiry":
				b.afterPut = func() {
					current, err := reader.readArchiveLock(t.Context(), key)
					if err != nil {
						t.Fatal(err)
					}
					switch mode {
					case "other owner":
						current.OwnerID = "peer"
					case "successor":
						current.Generation++
					case "changed expiry":
						current.LeaseUntilMS++
					}
					if err := reader.writeArchiveLock(t.Context(), key, *current, objstore.WithIfMatch(current.version)); err != nil {
						t.Fatal(err)
					}
				}
			}
			lock, err := m.acquireArchiveLock(ctx, key, "archive-trim", archivePinLease)
			if lock != nil || !errors.Is(err, wantErr) || b.canceledRead != (b.putErr == nil) {
				t.Fatalf("lock=%v err=%v canceled read=%v", lock, err, b.canceledRead)
			}
			got, err := reader.readArchiveLock(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			released := mode == "publication" || mode == "gc"
			if released {
				if b.puts != 2 || got.LeaseUntilMS > time.Now().UnixMilli() {
					t.Fatalf("own lock left live: puts=%d lease=%+v", b.puts, got)
				}
			} else if b.puts != 1 || got.LeaseUntilMS <= time.Now().UnixMilli() {
				t.Fatalf("unverified lease touched: puts=%d lease=%+v", b.puts, got)
			}
		})
	}
}
