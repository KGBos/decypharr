package vfs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// contextBackend hands the context of each opened stream to the test.
type contextBackend struct {
	persistedNZBBackend
	opened chan context.Context
}

func (b *contextBackend) OpenStreamUntrackedForCache(ctx context.Context, _ *storage.Entry, _ string, _ int64) (manager.StreamReader, error) {
	select {
	case b.opened <- ctx:
	default:
	}
	return blockedStream{ctx}, nil
}

// blockedStream never delivers a byte, like a link waiting for the budget.
type blockedStream struct{ ctx context.Context }

func (s blockedStream) Read([]byte) (int, error) {
	<-s.ctx.Done()
	return 0, errors.New("closed")
}
func (blockedStream) Seek(offset int64, _ int) (int64, error) { return offset, nil }
func (blockedStream) Size() int64                             { return 64 << 20 }
func (blockedStream) Close() error                            { return nil }
func (blockedStream) Prime() error                            { return nil }

// The cache downloads on its own context, so the reader's background mark has
// to be carried over explicitly or a library scan counts as playback.
func TestProbeReadStaysBackgroundUntilViewerJoins(t *testing.T) {
	item, dls := newBenchItem(t, 64<<20)
	defer closeTestDownloaders(dls)
	backend := &contextBackend{opened: make(chan context.Context, 1)}
	dls.manager = backend

	read := func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, _ = item.ReadAtContext(ctx, make([]byte, 4096), 0)
	}

	read(request.WithBackground(context.Background(), nil))
	var download context.Context
	select {
	case download = <-backend.opened:
	case <-time.After(5 * time.Second):
		t.Fatal("read opened no stream")
	}
	if !request.IsBackground(download) {
		t.Fatal("a probe's download was not background work")
	}

	read(context.Background())
	if request.IsBackground(download) {
		t.Fatal("a viewer joining the file did not promote its download")
	}
}
