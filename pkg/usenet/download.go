package usenet

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// segmentResult holds a fetched segment and its index for ordered writing
type segmentResult struct {
	data []byte
	err  error
}

// ProgressCallback is called periodically during download with progress info
// downloaded: total bytes written so far, speed: bytes per second (estimated)
type ProgressCallback func(downloaded int64, speed int64)

// Download downloads a file by fetching segments in parallel and streaming to writer in order.
// Bytes flow to the writer progressively as in-order segments complete - no waiting for all segments.
// If progressCallback is provided, it will be called after each segment write with current progress.
func (u *Usenet) Download(ctx context.Context, nzoID, filename string, writer io.Writer, progressCallback ProgressCallback) error {
	// get file metadata
	file, err := u.getFile(nzoID, filename)
	if err != nil {
		return fmt.Errorf("failed to get file: %w", err)
	}

	if len(file.Segments) == 0 {
		return fmt.Errorf("file has no segments: %s", file.Name)
	}

	if file.Size <= 0 {
		return fmt.Errorf("invalid file size %d", file.Size)
	}
	out := &downloadWriter{dst: writer, progress: progressCallback, start: time.Now(), size: file.Size}
	if file.IsEncrypted || len(file.EncryptionKey) > 0 {
		// Use the same block alignment and decryption as playback.
		err = u.Stream(ctx, nzoID, filename, 0, file.Size-1, out)
	} else {
		err = downloadSegments(ctx, file.Segments, u.processingMaxConnections, out, func(ctx context.Context, id string) (data []byte, err error) {
			err = u.nntp.ExecuteWithFailover(ctx, nntp.WorkloadDownload, func(conn *nntp.Connection) error {
				var e error
				data, e = conn.GetDecodedBody(id)
				return e
			})
			return data, err
		})
	}
	if err != nil {
		return err
	}
	if out.written != file.Size {
		return fmt.Errorf("downloaded %d of %d: %w", out.written, file.Size, io.ErrUnexpectedEOF)
	}
	return ctx.Err()
}

type downloadWriter struct {
	dst           io.Writer
	progress      ProgressCallback
	start         time.Time
	written, size int64
}

func (w *downloadWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.size-w.written {
		return 0, fmt.Errorf("download exceeds declared size %d", w.size)
	}
	n, err := w.dst.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err == nil {
		w.written += int64(n)
		if w.progress != nil {
			w.progress(w.written, int64(float64(w.written)/max(time.Since(w.start).Seconds(), 0.001)))
		}
	}
	return n, err
}

// Advance the fetch window only after the oldest segment reaches the writer.
// Each slot holds at most one result, even if the first article stalls.
func downloadSegments(ctx context.Context, segments []storage.NZBSegment, parallel int, out io.Writer, fetch func(context.Context, string) ([]byte, error)) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	slots := make([]chan segmentResult, min(len(segments), max(1, parallel)))
	launch := func(i int) {
		ch := slots[i%len(slots)]
		wg.Go(func() {
			data, err := fetch(ctx, segments[i].MessageID)
			ch <- segmentResult{data: data, err: err}
		})
	}
	for i := range slots {
		slots[i] = make(chan segmentResult, 1)
		launch(i)
	}
	for i, seg := range segments {
		result := <-slots[i%len(slots)]
		if err := ctx.Err(); err != nil {
			return err
		}
		if result.err != nil {
			return fmt.Errorf("segment %d: %w", i, result.err)
		}
		off := seg.SegmentDataStart
		if off < 0 || seg.Bytes <= 0 || off > int64(len(result.data))-seg.Bytes {
			return fmt.Errorf("invalid or short segment %d: %w", i, io.ErrUnexpectedEOF)
		}
		n, err := out.Write(result.data[off : off+seg.Bytes])
		if err != nil {
			return fmt.Errorf("write segment %d: %w", i, err)
		}
		if int64(n) != seg.Bytes {
			return io.ErrShortWrite
		}
		if next := i + len(slots); next < len(segments) {
			launch(next)
		}
	}
	return ctx.Err()
}
