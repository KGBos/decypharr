package manager

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestNoActionCompletionPreservesExistingFolder(t *testing.T) {
	queue, entry, dir := newQueueDeleteTest(t)
	entry.Action = config.DownloadActionNone
	m := &Manager{
		queue: queue, arr: arr.New(),
		Notifications: notifications.New(&config.Notifications{}, zerolog.Nop()),
	}
	if err := NewDownloadManager(m).process(t.Context(), entry, ""); err != nil {
		t.Fatal(err)
	}
	if !entry.IsComplete {
		t.Fatal("no-action import did not complete")
	}
	if rows, err := queue.storage.FilterQueued(nil); err != nil || len(rows) != 0 {
		t.Fatalf("queue after completion = %v, %v", rows, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "video.mkv")); err != nil || string(data) != "test" {
		t.Fatalf("pre-existing file changed: %q, %v", data, err)
	}
}

func TestQueueCleanupOnlyRemovesStagedFileForNoActionNZB(t *testing.T) {
	queue, entry, dir := newQueueDeleteTest(t)
	entry.Action = config.DownloadActionNone
	entry.Protocol = config.ProtocolNZB
	entry.Magnet = filepath.Join(t.TempDir(), "upload.queued")
	if err := os.WriteFile(entry.Magnet, []byte("nzb"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := queue.Update(entry); err != nil {
		t.Fatal(err)
	}
	if err := queue.DeleteWhere("", config.ProtocolNZB, "", []string{entry.InfoHash}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(entry.Magnet); !os.IsNotExist(err) {
		t.Fatalf("expected staged file to be removed, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "video.mkv")); err != nil {
		t.Fatalf("no-action import removed local content: %v", err)
	}
}

func TestQueueCleanupRejectsCategoryRoot(t *testing.T) {
	for _, name := range []string{"", "."} {
		t.Run("name="+name, func(t *testing.T) {
			queue, entry, dir := newQueueDeleteTest(t)
			entry.Name = name
			entry.Action = config.DownloadActionDownload
			if err := queue.Update(entry); err != nil {
				t.Fatal(err)
			}
			if err := queue.Delete(entry.InfoHash, true, nil); err == nil {
				t.Error("expected invalid download folder to fail cleanup")
			}
			if _, err := queue.GetTorrent(entry.InfoHash); err != nil {
				t.Errorf("failed cleanup lost the queue row: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "video.mkv")); err != nil {
				t.Errorf("unrelated download removed: %v", err)
			}
		})
	}
}

func TestQueueDeleteKeepsFilesWhenNotRequested(t *testing.T) {
	queue, entry, downloadedPath := newQueueDeleteTest(t)

	if err := queue.Delete(entry.InfoHash, false, nil); err != nil {
		t.Fatalf("delete queued entry: %v", err)
	}
	if _, err := os.Stat(downloadedPath); err != nil {
		t.Fatalf("expected downloaded files to remain: %v", err)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected queued entry to be removed")
	}
}

func TestQueueDeleteRemovesFilesWhenRequested(t *testing.T) {
	queue, entry, downloadedPath := newQueueDeleteTest(t)

	if err := queue.Delete(entry.InfoHash, true, nil); err != nil {
		t.Fatalf("delete queued entry: %v", err)
	}
	if _, err := os.Stat(downloadedPath); !os.IsNotExist(err) {
		t.Fatalf("expected downloaded files to be removed, got %v", err)
	}
}

func TestQueueCleanupMissingCategoryIsAlreadyDone(t *testing.T) {
	queue, entry, _ := newQueueDeleteTest(t)
	entry.SavePath = filepath.Join(t.TempDir(), "missing")
	if err := queue.Update(entry); err != nil {
		t.Fatal(err)
	}
	if err := queue.Delete(entry.InfoHash, true, nil); err != nil {
		t.Fatal(err)
	}
}

func newQueueDeleteTest(t *testing.T) (*Queue, *storage.Entry, string) {
	t.Helper()

	oldPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(oldPath)
	})

	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})

	savePath := filepath.Join(t.TempDir(), "downloads")
	entry := &storage.Entry{
		InfoHash: "0123456789abcdef",
		Name:     "Example.mkv",
		SavePath: savePath,
	}
	downloadedPath := entry.DownloadPath()
	if err := os.MkdirAll(downloadedPath, 0o755); err != nil {
		t.Fatalf("create downloaded path: %v", err)
	}
	if err := os.WriteFile(filepath.Join(downloadedPath, "video.mkv"), []byte("test"), 0o644); err != nil {
		t.Fatalf("create downloaded file: %v", err)
	}

	queue := newQueue(store, "")
	if err := queue.Add(entry); err != nil {
		t.Fatalf("add queued entry: %v", err)
	}
	return queue, entry, downloadedPath
}

func TestQueueDeleteStalledRemovesStuckQueuedEntries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		removed bool
	}{
		{name: "stuck", pending: false, removed: true},
		{name: "waiting for a worker", pending: true, removed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue, entry, _ := newQueueDeleteTest(t)
			queue.removeStalledAfter = time.Hour
			entry.Status = debridTypes.TorrentStatusQueued
			entry.AddedOn = time.Now().Add(-2 * time.Hour)
			if err := queue.Update(entry); err != nil {
				t.Fatalf("update queued entry: %v", err)
			}

			if err := queue.DeleteStalled(func(string) bool { return tc.pending }); err != nil {
				t.Fatalf("delete stalled: %v", err)
			}
			_, err := queue.GetTorrent(entry.InfoHash)
			if removed := err != nil; removed != tc.removed {
				t.Fatalf("removed = %v, want %v", removed, tc.removed)
			}
		})
	}
}

func TestNZBPublicationPreservesExistingFile(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "media")
	if err := os.WriteFile(dest, []byte("original"), 0644); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"short", "cancel", "success"} {
		ctx, cancel := context.WithCancel(t.Context())
		err := publishNZBFile(ctx, dest, func(w io.Writer) error {
			if _, err := io.WriteString(w, "replacement"); err != nil {
				return err
			}
			if mode == "short" {
				return io.ErrUnexpectedEOF
			}
			if mode == "cancel" {
				cancel()
			}
			return nil
		})
		cancel()
		want := "original"
		if mode == "success" {
			want = "replacement"
			if err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, context.Canceled) {
			t.Fatal(mode, err)
		}
		if data, err := os.ReadFile(dest); err != nil || string(data) != want {
			t.Fatal(mode, string(data), err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
			t.Fatal(files, err)
		}
	}
}
