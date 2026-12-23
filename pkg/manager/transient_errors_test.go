package manager

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// statusProvider answers every status check with a fixed error.
type statusProvider struct {
	debrid.Client
	checkErr  error
	deletions atomic.Int64
}

func (c *statusProvider) Config() config.Debrid {
	return config.Debrid{Name: "provider", Provider: "torbox"}
}
func (c *statusProvider) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	return torrent, c.checkErr
}
func (c *statusProvider) SubmitMagnet(torrent *types.Torrent) (*types.Torrent, error) {
	torrent.Id = "17"
	return torrent, nil
}
func (c *statusProvider) Logger() zerolog.Logger     { return zerolog.Nop() }
func (c *statusProvider) DeleteTorrent(string) error { c.deletions.Add(1); return nil }

func TestProcessQueuedTorrentDeletesOnlyUncached(t *testing.T) {
	for _, test := range []struct {
		name       string
		err        error
		wantState  storage.TorrentState
		wantDelete int64
	}{
		{"rate limit keeps torrent", errors.New("GET mylist giving up after 4 attempt(s)"), storage.EntryStateDownloading, 0},
		{"provider failure keeps torrent for inspection", fmt.Errorf("torrent x: %w", customerror.TorrentFailedError), storage.EntryStateError, 0},
		{"not cached deletes", fmt.Errorf("torrent x: %w", customerror.TorrentNotCachedError), storage.EntryStateError, 1},
		{"missing torrent errors without delete", customerror.TorrentNotFoundError, storage.EntryStateError, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config.Reset()
				config.SetConfigPath(t.TempDir())
				t.Cleanup(config.Reset)
				store, err := storage.NewStorage(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })

				client := &statusProvider{checkErr: test.err}
				m := &Manager{
					storage:           store,
					clients:           xsync.NewMap[string, debrid.Client](),
					queue:             &Queue{storage: store},
					logger:            zerolog.Nop(),
					processingEntries: xsync.NewMap[string, struct{}](),
				}
				m.clients.Store("provider", client)

				entry := &storage.Entry{
					InfoHash: "0123456789012345678901234567890123456789", Name: "release",
					Protocol: config.ProtocolTorrent, ActiveProvider: "provider",
					State:     storage.EntryStateDownloading,
					Status:    types.TorrentStatusDownloading,
					Providers: map[string]*storage.ProviderEntry{"provider": {Provider: "provider", ID: "17"}},
				}
				m.processQueuedTorrent(entry)
				synctest.Wait()

				if entry.State != test.wantState {
					t.Fatalf("state = %v, want %v", entry.State, test.wantState)
				}
				if got := client.deletions.Load(); got != test.wantDelete {
					t.Fatalf("deletions = %d, want %d", got, test.wantDelete)
				}
			})
		})
	}
}

func TestFailedChecksStayNonTerminal(t *testing.T) {
	for _, err := range []error{errors.New("connection reset"), customerror.TorrentNotFoundError, customerror.TooManyActiveDownloadsError} {
		if customerror.IsTerminalTorrentError(err) {
			t.Errorf("IsTerminalTorrentError(%v) = true", err)
		}
	}
}

// goodProvider has the torrent ready.
type goodProvider struct{ statusProvider }

func (c *goodProvider) Config() config.Debrid {
	return config.Debrid{Name: "good", Provider: "realdebrid"}
}
func (c *goodProvider) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	torrent.Debrid = "good"
	torrent.Status = types.TorrentStatusDownloaded
	return torrent, nil
}

func TestSendToDebridAfterFailedStatusCheck(t *testing.T) {
	send := func(t *testing.T, clients map[string]debrid.Client) (*types.Torrent, error) {
		m := &Manager{clients: xsync.NewMap[string, debrid.Client](), logger: zerolog.Nop()}
		for name, client := range clients {
			m.clients.Store(name, client)
		}
		return m.SendToDebrid(t.Context(), &ImportRequest{
			Magnet: &utils.Magnet{InfoHash: "0123456789012345678901234567890123456789", Name: "release"},
		})
	}

	t.Run("connection error keeps the torrent pending", func(t *testing.T) {
		client := &statusProvider{checkErr: errors.New("connection reset")}
		torrent, err := send(t, map[string]debrid.Client{"provider": client})
		if err != nil || torrent.Id != "17" || torrent.Status != types.TorrentStatusDownloading {
			t.Fatalf("SendToDebrid() = %+v, %v; want torrent 17 pending", torrent, err)
		}
	})
	t.Run("confirmed missing is an error without delete", func(t *testing.T) {
		client := &statusProvider{checkErr: customerror.TorrentNotFoundError}
		if _, err := send(t, map[string]debrid.Client{"provider": client}); !errors.Is(err, customerror.TorrentNotFoundError) {
			t.Fatalf("SendToDebrid() error = %v, want TorrentNotFoundError", err)
		}
		if got := client.deletions.Load(); got != 0 {
			t.Fatalf("deletions = %d, want 0", got)
		}
	})
	t.Run("confirmed missing falls back to the next provider", func(t *testing.T) {
		torrent, err := send(t, map[string]debrid.Client{
			"provider": &statusProvider{checkErr: customerror.TorrentNotFoundError},
			"good":     &goodProvider{},
		})
		if err != nil || torrent.Debrid != "good" {
			t.Fatalf("SendToDebrid() = %+v, %v; want the good provider's torrent", torrent, err)
		}
	})
}
