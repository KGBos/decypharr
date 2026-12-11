package manager

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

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

func newQueueDeleteTest(t *testing.T) (*Queue, *storage.Entry, string) {
	t.Helper()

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

// stalledDeleteProvider records provider deletions instead of calling a
// real debrid service. gone models the post-fix TorBox client contract: a
// placement already deleted at the provider answers 404 there and counts
// as successfully cleaned up here.
type stalledDeleteProvider struct {
	debrid.Client
	mu       sync.Mutex
	deleted  []string
	err      error
	failOnce map[string]bool
	gone     map[string]bool
}

func (p *stalledDeleteProvider) DeleteTorrent(torrentID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleted = append(p.deleted, torrentID)
	if p.gone[torrentID] {
		return nil
	}
	if p.err != nil {
		return p.err
	}
	if p.failOnce[torrentID] {
		p.failOnce[torrentID] = false
		return errors.New("provider unavailable")
	}
	if p.gone == nil {
		p.gone = make(map[string]bool)
	}
	p.gone[torrentID] = true
	return nil
}

func (p *stalledDeleteProvider) deletedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.deleted...)
}

func newStalledCleanupTest(t *testing.T, provider *stalledDeleteProvider, entries ...*storage.Entry) (*Queue, *Manager) {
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

// A stalled entry's unfinished, solely owned provider placement is deleted
// before the entry is removed, so the dead torrent frees its provider slot
// immediately. If the provider deletion fails, the entry stays queued for
// the next sweep.
func TestDeleteStalledDeletesProviderPlacement(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteErr error
		removed   bool
	}{
		{name: "provider delete succeeds", removed: true},
		{name: "provider delete fails keeps entry for retry", deleteErr: errors.New("provider unavailable"), removed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &stalledDeleteProvider{err: tc.deleteErr}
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
			queue, m := newStalledCleanupTest(t, provider, entry)

			err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements)
			if tc.deleteErr == nil && err != nil {
				t.Fatalf("delete stalled: %v", err)
			}
			if tc.deleteErr != nil && err == nil {
				t.Fatal("DeleteStalled() error = nil, want provider deletion failure")
			}
			if got := provider.deletedIDs(); len(got) != 1 || got[0] != "1701" {
				t.Fatalf("provider deletions = %v, want [1701]", got)
			}
			_, getErr := queue.GetTorrent(entry.InfoHash)
			if removed := getErr != nil; removed != tc.removed {
				t.Fatalf("removed = %v, want %v (get err %v)", removed, tc.removed, getErr)
			}
		})
	}
}

// A failed local import can leave an entry aged, zero-progress, and errored
// while its provider placement is already completed and in use by the
// library. Stall cleanup removes the local entry but must never delete
// that completed placement from the provider.
func TestDeleteStalledPreservesCompletedPlacement(t *testing.T) {
	provider := &stalledDeleteProvider{}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Season.mkv",
		State:          storage.EntryStateError,
		Status:         debridTypes.TorrentStatusError,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusDownloaded},
		},
	}
	queue, m := newStalledCleanupTest(t, provider, entry)

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none for a completed placement", got)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected stalled entry to be removed locally")
	}
}

// Split-season siblings share one provider ID. While another live entry
// still references the placement, stall cleanup must not delete it from
// the provider, even though the stalled entry's own placement is
// unfinished.
func TestDeleteStalledPreservesSharedPlacement(t *testing.T) {
	provider := &stalledDeleteProvider{}
	stalled := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Season 1.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusDownloading},
		},
	}
	sibling := &storage.Entry{
		InfoHash:       "fedcba9876543210",
		Name:           "Season 2.mkv",
		Status:         debridTypes.TorrentStatusDownloaded,
		AddedOn:        time.Now(),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusDownloaded},
		},
	}
	queue, m := newStalledCleanupTest(t, provider, stalled, sibling)

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none while a sibling references the placement", got)
	}
	if _, err := queue.GetTorrent(stalled.InfoHash); err == nil {
		t.Fatal("expected stalled entry to be removed locally")
	}
	if _, err := queue.GetTorrent(sibling.InfoHash); err != nil {
		t.Fatalf("sibling entry was removed: %v", err)
	}
}

// Spotter's stale-queue fixture: a polling error leaves the queue entry
// aged, zero-progress, and errored with a stale unfinished placement,
// while TorBox has finished that same placement and the independent
// refresh has persisted it as completed in the main library store.
// Stall cleanup must not provider-delete a placement the library
// already backs, even though the queue copy alone looks unfinished and
// solely owned.
func TestDeleteStalledPreservesMainStoreCompletedPlacement(t *testing.T) {
	provider := &stalledDeleteProvider{}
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
	queue, m := newStalledCleanupTest(t, provider, entry)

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

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none for a placement completed in the library", got)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected stalled queue entry to be removed locally")
	}
	if _, err := m.storage.Get(entry.InfoHash); err != nil {
		t.Fatalf("library entry was disturbed: %v", err)
	}
}

// Same-hash variant: the library copy for the stalled entry's own hash
// is completed under the same provider on a different provider ID (the
// torrent was re-added at the provider). The queue placement is still
// preserved: the same torrent already backs the library under that
// provider.
func TestDeleteStalledPreservesSameHashCompletedInLibrary(t *testing.T) {
	provider := &stalledDeleteProvider{}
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
	queue, m := newStalledCleanupTest(t, provider, entry)

	downloadedAt := time.Now().Add(-time.Hour)
	library := &storage.Entry{
		InfoHash:       entry.InfoHash,
		Name:           entry.Name,
		Status:         debridTypes.TorrentStatusDownloaded,
		IsComplete:     true,
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "9999", Status: debridTypes.TorrentStatusDownloaded, DownloadedAt: &downloadedAt},
		},
	}
	if err := m.storage.AddOrUpdate(library); err != nil {
		t.Fatalf("add library entry: %v", err)
	}

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none when the same hash is completed in the library under torbox", got)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected stalled queue entry to be removed locally")
	}
}

// A completed library entry under a different hash referencing the same
// provider ID (a persisted split-season sibling) also preserves the
// remote placement.
func TestDeleteStalledPreservesMainStoreSharedPlacementOtherHash(t *testing.T) {
	provider := &stalledDeleteProvider{}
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
	queue, m := newStalledCleanupTest(t, provider, entry)

	downloadedAt := time.Now().Add(-time.Hour)
	library := &storage.Entry{
		InfoHash:       "fedcba9876543210",
		Name:           "Season 2.mkv",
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

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none while a library entry references the placement", got)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected stalled queue entry to be removed locally")
	}
}

// Ownership that cannot be proven preserves the remote placement and
// fails the cleanup, so the entry stays queued instead of deleting a
// placement that may back the library.
func TestDeleteStalledPlacementsFailsClosedWithoutStorage(t *testing.T) {
	provider := &stalledDeleteProvider{}
	m := &Manager{storage: nil, clients: xsync.NewMap[string, debrid.Client]()}
	m.clients.Store("torbox", provider)
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Example.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
		},
	}

	if err := m.deleteStalledPlacements(entry); err == nil {
		t.Fatal("deleteStalledPlacements() error = nil, want fail-closed ownership error")
	}
	if got := provider.deletedIDs(); len(got) != 0 {
		t.Fatalf("provider deletions = %v, want none when ownership cannot be proven", got)
	}
}

// A placement TorBox has already removed (expired, or deleted by an
// earlier sweep) counts as cleaned up, so the stalled entry is removed in
// the same sweep instead of being retained forever.
func TestDeleteStalledAlreadyAbsentPlacementAllowsRemoval(t *testing.T) {
	provider := &stalledDeleteProvider{gone: map[string]bool{"1701": true}}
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
	queue, m := newStalledCleanupTest(t, provider, entry)

	if err := queue.DeleteStalled(func(string) bool { return false }, m.deleteStalledPlacements); err != nil {
		t.Fatalf("delete stalled: %v", err)
	}
	if got := provider.deletedIDs(); len(got) != 1 || got[0] != "1701" {
		t.Fatalf("provider deletions = %v, want [1701]", got)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected stalled entry to be removed when its placement is already absent")
	}
}

// Partial success must not trap the entry: sweep one deletes the first
// placement at the provider but fails on the second, so the entry stays.
// Sweep two finds the first placement already gone at the provider (404
// counts as cleaned up) and the second now succeeding, and removes the
// entry.
func TestDeleteStalledSecondSweepAfterPartialSuccess(t *testing.T) {
	provider := &stalledDeleteProvider{failOnce: map[string]bool{"1702": true}}
	entry := &storage.Entry{
		InfoHash:       "0123456789abcdef",
		Name:           "Example.mkv",
		Status:         debridTypes.TorrentStatusQueued,
		AddedOn:        time.Now().Add(-2 * time.Hour),
		ActiveProvider: "torbox",
		Providers: map[string]*storage.ProviderEntry{
			"torbox":   {Provider: "torbox", ID: "1701", Status: debridTypes.TorrentStatusQueued},
			"torbox-2": {Provider: "torbox", ID: "1702", Status: debridTypes.TorrentStatusQueued},
		},
	}
	queue, m := newStalledCleanupTest(t, provider, entry)
	notPending := func(string) bool { return false }

	if err := queue.DeleteStalled(notPending, m.deleteStalledPlacements); err == nil {
		t.Fatal("first sweep error = nil, want the 1702 failure to retain the entry")
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err != nil {
		t.Fatalf("entry removed after partial sweep failure: %v", err)
	}

	if err := queue.DeleteStalled(notPending, m.deleteStalledPlacements); err != nil {
		t.Fatalf("second sweep: %v", err)
	}
	if _, err := queue.GetTorrent(entry.InfoHash); err == nil {
		t.Fatal("expected entry to be removed on the second sweep")
	}

	attempts := map[string]int{}
	for _, id := range provider.deletedIDs() {
		attempts[id]++
	}
	if attempts["1701"] != 2 || attempts["1702"] != 2 {
		t.Fatalf("provider deletion attempts = %v, want 1701 and 1702 attempted once per sweep", attempts)
	}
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
			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			queue, entry, _ := newQueueDeleteTest(t)
			queue.removeStalledAfter = time.Hour
			entry.Status = debridTypes.TorrentStatusQueued
			entry.AddedOn = time.Now().Add(-2 * time.Hour)
			if err := queue.Update(entry); err != nil {
				t.Fatalf("update queued entry: %v", err)
			}

			if err := queue.DeleteStalled(func(string) bool { return tc.pending }, nil); err != nil {
				t.Fatalf("delete stalled: %v", err)
			}
			_, err := queue.GetTorrent(entry.InfoHash)
			if removed := err != nil; removed != tc.removed {
				t.Fatalf("removed = %v, want %v", removed, tc.removed)
			}
		})
	}
}
