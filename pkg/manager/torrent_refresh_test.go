package manager

import (
	"context"
	"errors"
	"github.com/sirrobot01/appendstore"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type inventoryClient struct {
	debrid.Client
	limit  int
	err    error
	cancel context.CancelFunc
}

func (c inventoryClient) Config() config.Debrid {
	return config.Debrid{Name: "cloud", Provider: "realdebrid", Limit: c.limit}
}

func (c inventoryClient) GetTorrents() ([]*types.Torrent, error) {
	if c.cancel != nil {
		c.cancel()
	}
	return []*types.Torrent{{
		Id: "new-id", InfoHash: "new", Debrid: "cloud", Name: "new",
		Status: types.TorrentStatusDownloaded,
		Files:  map[string]types.File{"new.mkv": {Name: "new.mkv", Link: "ready", Size: 42}},
	}}, c.err
}

func TestRefreshOnlyPrunesOnCompleteInventory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		client inventoryClient
		keep   bool
	}{
		{"complete", inventoryClient{}, false},
		{"below cap", inventoryClient{limit: 2}, false},
		{"capped", inventoryClient{limit: 1}, true},
		{"partial", inventoryClient{err: errors.New("detail lookup failed")}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			store, err := storage.NewStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			m := &Manager{storage: store, clients: xsync.NewMap[string, debrid.Client](), logger: zerolog.Nop()}
			m.clients.Store("cloud", tc.client)
			old := &storage.Entry{
				InfoHash: "old", Name: "old", Protocol: config.ProtocolTorrent, ActiveProvider: "cloud",
				Providers: map[string]*storage.ProviderEntry{"cloud": {Provider: "cloud", ID: "old-id"}},
				Files:     map[string]*storage.File{"old.mkv": {Name: "old.mkv", InfoHash: "old", Size: 12}},
			}
			if err := store.AddOrUpdate(old); err != nil {
				t.Fatal(err)
			}
			multi := &storage.Entry{
				InfoHash: "multi", Name: "other", Protocol: config.ProtocolTorrent, ActiveProvider: "cloud",
				Providers: map[string]*storage.ProviderEntry{
					"cloud":  {Provider: "cloud", ID: "another-id", Status: types.TorrentStatusDownloaded},
					"backup": {Provider: "backup", ID: "backup-id", Status: types.TorrentStatusDownloaded},
				},
			}
			if err := store.AddOrUpdate(multi); err != nil {
				t.Fatal(err)
			}
			if err := m.refreshTorrents(t.Context(), "cloud", tc.client); !errors.Is(err, tc.client.err) {
				t.Fatalf("refresh error = %v, want %v", err, tc.client.err)
			}
			if exists, err := store.Exists("old"); err != nil || exists != tc.keep {
				t.Errorf("old entry exists = %v, %v, want %v", exists, err, tc.keep)
			}
			if _, err := store.GetEntryItem("old"); (err == nil) != tc.keep {
				t.Errorf("old folder lookup = %v, want present %v", err, tc.keep)
			}
			if _, err := store.Get("new"); err != nil {
				t.Errorf("valid new entry not applied: %v", err)
			}
			got, err := store.Get("multi")
			if err != nil || !got.HasProvider("backup") || got.HasProvider("cloud") != tc.keep || got.GetActiveProvider() == nil {
				t.Fatalf("unexpected retained placements: %v, %v", got, err)
			}
		})
	}
}

func TestRefreshDiscardsListingAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The manager may have already released storage by the time the listing returns.
	m := &Manager{}
	if err := m.refreshTorrents(ctx, "cloud", inventoryClient{cancel: cancel}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled refresh = %v", err)
	}
}

func TestRefreshReportsWorkerError(t *testing.T) {
	q, _, _ := newQueueDeleteTest(t)
	m := &Manager{storage: q.storage, clients: xsync.NewMap[string, debrid.Client](), logger: zerolog.Nop()}
	if err := m.refreshTorrents(t.Context(), "cloud", inventoryClient{}); err == nil {
		t.Fatal("missing provider worker reported success")
	}
}

type deletionRecorder struct {
	debrid.Client
	deleted chan string
}

func (c deletionRecorder) DeleteTorrent(id string) error { c.deleted <- id; return nil }

func TestLocalDeleteFailureKeepsProviderCopy(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	store, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	e := &storage.Entry{InfoHash: "hash", Protocol: config.ProtocolTorrent, Name: "movie", ActiveProvider: "cloud", Providers: map[string]*storage.ProviderEntry{"cloud": {Provider: "cloud", ID: "remote"}}}
	if err := store.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	index, err := appendstore.Open(filepath.Join(dir, "items.db"), appendstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := index.Put(e.GetFolder(), []byte{255}, nil); err != nil {
		t.Fatal(err)
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	synctest.Test(t, func(t *testing.T) {
		m := &Manager{storage: store, clients: xsync.NewMap[string, debrid.Client]()}
		calls := make(chan string, 1)
		m.clients.Store("cloud", deletionRecorder{deleted: calls})
		if err := m.DeleteEntry("hash", true); err == nil {
			t.Fatal("corrupt folder accepted")
		}
		synctest.Wait()
		if len(calls) != 0 {
			t.Fatal("remote deletion started despite failed local cleanup")
		}
	})
}
