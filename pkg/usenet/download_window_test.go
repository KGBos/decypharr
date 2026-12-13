package usenet

import (
	"bytes"
	"context"
	"errors"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

type shortDownloadWriter struct{}

func (shortDownloadWriter) Write([]byte) (int, error) { return 0, nil }
func TestDownloadWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var count atomic.Int32
		gate := make(chan struct{})
		fetch := func(ctx context.Context, id string) ([]byte, error) {
			count.Add(1)
			if id == "a" {
				<-gate
			}
			return []byte("_" + id), nil
		}
		segments := []storage.NZBSegment{{MessageID: "a", Bytes: 1, SegmentDataStart: 1}, {MessageID: "b", Bytes: 1, SegmentDataStart: 1}, {MessageID: "c", Bytes: 1, SegmentDataStart: 1}}
		var buf bytes.Buffer
		done := make(chan error, 1)
		go func() { done <- downloadSegments(t.Context(), segments, 2, &buf, fetch) }()
		synctest.Wait()
		if count.Load() != 2 {
			t.Errorf("fetch window %d", count.Load())
		}
		close(gate)
		if err := <-done; err != nil || buf.String() != "abc" {
			t.Fatal(err, buf.String())
		}
		if err := downloadSegments(t.Context(), segments, 2, shortDownloadWriter{}, fetch); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(err)
		}
		segments[0].Bytes = 2
		if err := downloadSegments(t.Context(), segments, 2, io.Discard, fetch); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	})
}
