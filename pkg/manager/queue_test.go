package manager

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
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

// The stall sweep is local-only: it removes the queue entry and never
// calls a provider delete. No lock in the manager serializes a provider
// refresh/import fetch-to-commit against the sweep (the refresh
// singleflight only dedups refreshes, and downloadMu only guards download
// lifecycle), so deleting placements from the sweep could race a buffered
// library commit. Provider-slot freeing is deferred until a safe path
// exists; these fixtures pin the local-only behavior, including the
// split-season blank-status sibling, the completed-library stale queue
// copy, and already-absent non-TorBox placements that must not trap the
// entry.
type stalledLocalOnlyProvider struct {
	debrid.Client
	mu      sync.Mutex
	deleted []string
	err     error
}

func (p *stalledLocalOnlyProvider) DeleteTorrent(torrentID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleted = append(p.deleted, torrentID)
	return p.err
}

func (p *stalledLocalOnlyProvider) deletedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.deleted...)
}

func newStalledLocalOnlyTest(t *testing.T, provider *stalledLocalOnlyProvider, entries ...*storage.Entry) (*Queue, *Manager) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	queue := newQueue(store, "1h")
	for _, entry := range entries {
		if err := queue.Add(entry); err != nil {
			t.Fatalf("add queued entry: %v", err)
		}
	}
	m := &Manager{storage: store, clients: xsync.NewMap[string, debrid.Client]()}
	m.clients.Store("torbox", provider)
	return queue, m
}

func assertSweepRemovedLocally(t *testing.T, queue *Queue, m *Manager, hash string) {
	t.Helper()
	if err := queue.DeleteStalled(func(string) bool { return false }); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if _, err := queue.GetTorrent(hash); err == nil {
		t.Fatal("expected stalled queue entry to be removed locally")
	}
}

// A solely owned, unfinished TorBox placement on a stalled entry is not
// provider-deleted by the sweep. Even a provider that would fail the
// delete cannot trap the entry.
func TestDeleteStalledLocalOnlyMakesNoProviderDelete(t *testing.T) {
	provider := &stalledLocalOnlyProvider{err: errors.New("provider unavailable")}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Example.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledLocalOnlyTest(t, provider, entry)

	assertSweepRemovedLocally(t, queue, m, entry.InfoHash)
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none from a local-only sweep", got)
	}
}

// Split-season blank-status fixture: another library record references
// the same TorBox ID with a blank placement status. The sweep deletes
// nothing at the provider, so that library entry cannot be broken.
func TestDeleteStalledLocalOnlyBlankStatusLibrarySibling(t *testing.T) {
	provider := &stalledLocalOnlyProvider{}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Season 1.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledLocalOnlyTest(t, provider, entry)

	library := &storage.Entry{
		InfoHash:       "fedcba9876543210",
		Name:           "Season 2.mkv",
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: ""},
		},
	}
	if err := m.storage.AddOrUpdate(library); err != nil {
		t.Fatalf("add library entry: %v", err)
	}

	assertSweepRemovedLocally(t, queue, m, entry.InfoHash)
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none", got)
	}
	if _, err := m.storage.Get(library.InfoHash); err != nil {
		t.Fatalf("library sibling was disturbed: %v", err)
	}
}

// The stale-queue/completed-library fixture: the queue copy is errored
// and zero-progress with an unfinished placement while the library copy
// of the same placement is completed. The sweep is local-only, so the
// completed placement and library entry are untouched.
func TestDeleteStalledLocalOnlyCompletedLibraryUndisturbed(t *testing.T) {
	provider := &stalledLocalOnlyProvider{}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Season.mkv",
		State:          storage.EntryStateError,
		Status:         debridTypes.TorrentStatusError,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledLocalOnlyTest(t, provider, entry)

	downloadedAt := time.Now().Add(-time.Hour)
	library := &storage.Entry{
		InfoHash:       entry.InfoHash,
		Name:           entry.Name,
		Status:         debridTypes.TorrentStatusDownloaded,
		IsComplete:     true,
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusDownloaded, DownloadedAt: &downloadedAt},
		},
	}
	if err := m.storage.AddOrUpdate(library); err != nil {
		t.Fatalf("add library entry: %v", err)
	}

	assertSweepRemovedLocally(t, queue, m, entry.InfoHash)
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none", got)
	}
	if _, err := m.storage.Get(entry.InfoHash); err != nil {
		t.Fatalf("library entry was disturbed: %v", err)
	}
}

// An already-absent Real-Debrid placement cannot trap the entry: the
// sweep never calls the Real-Debrid client, so its 404-as-error delete
// behavior is unreachable here.
func TestDeleteStalledLocalOnlyRealDebridAbsentDoesNotTrap(t *testing.T) {
	provider := &stalledLocalOnlyProvider{}
	rd := &stalledLocalOnlyProvider{err: errors.New("torrent not found")}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Example.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "realdebrid",
		Providers: map[string]*storage.ProviderEntry{
			"realdebrid": {Provider: "realdebrid", ID: "RD1", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledLocalOnlyTest(t, provider, entry)
	m.clients.Store("realdebrid", rd)

	assertSweepRemovedLocally(t, queue, m, entry.InfoHash)
	if got := rd.deletedIDs(); len(got) != 0 {
		t.Fatalf("realdebrid deletions = %v, want none from a local-only sweep", got)
	}
}

// Mixed TorBox + Real-Debrid placements whose provider deletes would
// fail (absent, unavailable) cannot trap the entry across sweeps: the
// first sweep removes it locally with zero provider calls.
func TestDeleteStalledLocalOnlyMixedProvidersRemovedFirstSweep(t *testing.T) {
	provider := &stalledLocalOnlyProvider{err: errors.New("provider unavailable")}
	rd := &stalledLocalOnlyProvider{err: errors.New("torrent not found")}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Example.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox":     {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
			"realdebrid": {Provider: "realdebrid", ID: "RD1", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledLocalOnlyTest(t, provider, entry)
	m.clients.Store("realdebrid", rd)

	assertSweepRemovedLocally(t, queue, m, entry.InfoHash)
	if err := queue.DeleteStalled(func(string) bool { return false }); err != nil {
		t.Fatalf("second sweep: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("torbox deletions = %v, want none", got)
	}
	if got := rd.deletedIDs(); len(got) != 0 {
		t.Fatalf("realdebrid deletions = %v, want none", got)
	}
}
