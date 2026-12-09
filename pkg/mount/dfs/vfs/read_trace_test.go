package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	appconfig "github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	dfsconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type traceFixtureBackend struct {
	persistedNZBBackend
	data []byte
}

func (b *traceFixtureBackend) OpenStreamUntrackedForCache(_ context.Context, _ *storage.Entry, _ string, offset int64) (manager.StreamReader, error) {
	b.opens.Add(1)
	stream := &traceFixtureStream{bytes.NewReader(b.data)}
	_, err := stream.Seek(offset, io.SeekStart)
	return stream, err
}

type traceFixtureStream struct{ *bytes.Reader }

func (*traceFixtureStream) Close() error { return nil }
func (*traceFixtureStream) Prime() error { return nil }

type readAtCloser interface {
	io.ReaderAt
	io.Closer
}

type readTraceRecords chan []byte

func (r readTraceRecords) Write(p []byte) (int, error) {
	r <- bytes.Clone(p)
	return len(p), nil
}

func TestDFSReadTrace(t *testing.T) {
	const (
		fileSize = 5 << 20
		fileID   = "fixture-file-id"
		filename = "private-file.mkv"
		entry    = "private-entry"
	)
	data := bytes.Repeat([]byte{0x7c}, fileSize)
	local := filepath.Join(t.TempDir(), filename)
	if err := os.WriteFile(local, data, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, level := range []zerolog.Level{zerolog.InfoLevel, zerolog.TraceLevel} {
		t.Run(level.String(), func(t *testing.T) {
			origin := &traceFixtureBackend{data: data}
			origin.entry = &storage.Entry{
				Name: entry, Protocol: appconfig.ProtocolTorrent,
				Files: map[string]*storage.File{filename: {ID: fileID, Name: filename, Size: fileSize}},
			}
			cfg := dfsconfig.DefaultFuseConfig()
			cfg.CacheDir = t.TempDir()
			cfg.CacheCleanupInterval = time.Hour
			cache, err := NewCache(t.Context(), origin, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cache.Close() })
			records := make(readTraceRecords, 100)
			cache.logger = zerolog.New(records).Level(level)
			openDFS := func() (readAtCloser, error) {
				item, err := cache.GetItem(entry, filename, fileSize)
				if err != nil {
					return nil, err
				}
				file := NewStreamingFile(item)
				if file == nil {
					t.Fatal("DFS refused fixture open")
				}
				return file, nil
			}
			openLocal := func() (readAtCloser, error) { return os.Open(local) }

			for _, tc := range []struct {
				name string
				open func() (readAtCloser, error)
				want string
			}{{"cold DFS", openDFS, "miss"}, {"warm DFS", openDFS, "hit"}, {"local read bypassing DFS", openLocal, ""}} {
				start := time.Now()
				file, err := tc.open()
				if err != nil {
					t.Fatal(err)
				}
				opened := time.Now()
				reader := io.NewSectionReader(file, 0, fileSize)
				got := make([]byte, fileSize)
				_, firstErr := io.ReadFull(reader, got[:1])
				firstByte := time.Now()
				_, restErr := io.ReadFull(reader, got[1:])
				completed := time.Now()
				if closeErr := file.Close(); firstErr != nil || restErr != nil || closeErr != nil || !bytes.Equal(data, got) {
					t.Fatalf("%s: first=%v rest=%v close=%v bytes match=%t", tc.name, firstErr, restErr, closeErr, bytes.Equal(data, got))
				}

				var decisions []string
				for len(records) > 0 {
					raw := <-records
					var record struct {
						Message, Cache, Outcome string
						FileIDHash              string `json:"file_id_hash"`
						Offset, Size            int64
						Started                 int64 `json:"started_unix_us"`
						Elapsed                 int64 `json:"elapsed_us"`
						BytesRead               int64 `json:"bytes_read"`
					}
					if err := json.Unmarshal(raw, &record); err != nil {
						t.Fatal(err)
					}
					if record.Message != "DFS read" {
						continue
					}
					if record.FileIDHash != fmt.Sprintf("%x", sha256.Sum256([]byte(fileID))) ||
						record.Outcome != "ok" || record.Offset < 0 || record.Offset+record.Size > fileSize ||
						record.BytesRead != record.Size || record.Started < opened.UnixMicro() ||
						record.Started+record.Elapsed > completed.UnixMicro() ||
						bytes.Contains(raw, []byte(fileID)) || bytes.Contains(raw, []byte(filename)) || bytes.Contains(raw, []byte(entry)) {
						t.Fatalf("unexpected DFS read evidence: %s", raw)
					}
					decisions = append(decisions, record.Cache)
					t.Logf("%s: %s", tc.name, raw)
				}
				if level != zerolog.TraceLevel || tc.want == "" {
					if len(decisions) != 0 {
						t.Fatalf("%s: unexpected DFS decisions %v", tc.name, decisions)
					}
				} else if len(decisions) != 2 || decisions[0] != tc.want {
					t.Fatalf("%s: DFS decisions = %v, want first read %s and both ranges traced", tc.name, decisions, tc.want)
				}
				t.Logf("%s: opened in %s, first byte in %s, %d bytes in %s, DFS decisions %v",
					tc.name, opened.Sub(start), firstByte.Sub(start), len(got), completed.Sub(start), decisions)
			}
			if origin.opens.Load() == 0 || cache.cacheHits.Load() == 0 || cache.cacheMisses.Load() == 0 {
				t.Fatal("fixture did not exercise both DFS cache paths")
			}
		})
	}
}
