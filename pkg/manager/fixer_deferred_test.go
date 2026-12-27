package manager

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// flakyProvider fails submissions and status checks on demand.
type flakyProvider struct {
	replacementProvider
	submitErr, statusErr error
	attempts, checks     int
}

func (c *flakyProvider) SubmitMagnet(torrent *types.Torrent) (*types.Torrent, error) {
	c.attempts++
	if c.submitErr != nil {
		return nil, c.submitErr
	}
	return c.replacementProvider.SubmitMagnet(torrent)
}

func (c *flakyProvider) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	c.checks++
	return torrent, c.statusErr
}

func runFixerTest(t *testing.T, run func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry)) {
	synctest.Test(t, func(t *testing.T) {
		config.Reset()
		config.SetConfigPath(t.TempDir())
		t.Cleanup(config.Reset)
		store, err := storage.NewStorage(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		client := &flakyProvider{}
		m := &Manager{storage: store, clients: xsync.NewMap[string, debrid.Client](), logger: zerolog.Nop()}
		m.entry = NewEntryCache(m)
		m.clients.Store("remaining", client)
		m.fixer = NewFixer(m)
		m.fixer.providerOrder = []string{"remaining"}
		run(t, m, client, &storage.Entry{
			InfoHash: "0123456789012345678901234567890123456789", Name: "release",
			Protocol: config.ProtocolTorrent, ActiveProvider: "remaining",
			Providers: map[string]*storage.ProviderEntry{
				"remaining": {Provider: "remaining", ID: "old", Status: types.TorrentStatusDownloaded},
			},
		})
	})
}

// A torrent the debrid accepted but does not list yet is looked up again, not
// created again, and the entry is not given up on.
func TestReinsertWaitsForAnAcceptedTorrent(t *testing.T) {
	runFixerTest(t, func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry) {
		client.statusErr = errors.New("not listed yet")
		for range 5 {
			if err := m.ReinsertEntry(t.Context(), entry); !errors.Is(err, errReaddDeferred) {
				t.Fatalf("ReinsertEntry() = %v, want a deferred re-insertion", err)
			}
		}
		if client.attempts != 1 || client.checks != 1 || entry.Bad {
			t.Fatalf("submissions = %d, checks = %d, bad = %v; want 1, 1, false", client.attempts, client.checks, entry.Bad)
		}
		if client.deletions.Load() != 0 {
			t.Fatal("the accepted torrent was deleted")
		}

		client.statusErr = nil
		time.Sleep(readdCheckWait)
		if err := m.ReinsertEntry(t.Context(), entry); err != nil {
			t.Fatalf("ReinsertEntry() once listed = %v", err)
		}
		if client.attempts != 1 || entry.GetActiveProvider().ID != "new" || entry.Bad {
			t.Fatalf("submissions = %d, id = %q, bad = %v; want the accepted torrent in use", client.attempts, entry.GetActiveProvider().ID, entry.Bad)
		}
		synctest.Wait()
	})
}

// When the debrid turns out not to have the accepted torrent, it is submitted
// again, but only after the wait.
func TestReinsertSubmitsAgainWhenTheAcceptedTorrentIsGone(t *testing.T) {
	runFixerTest(t, func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry) {
		client.statusErr = customerror.TorrentNotFoundError
		for range 3 {
			if err := m.ReinsertEntry(t.Context(), entry); !errors.Is(err, errReaddDeferred) {
				t.Fatalf("ReinsertEntry() = %v, want a deferred re-insertion", err)
			}
		}
		if client.attempts != 1 || entry.Bad {
			t.Fatalf("submissions = %d, bad = %v; want 1, false", client.attempts, entry.Bad)
		}
		client.statusErr = nil
		time.Sleep(readdWait)
		if err := m.ReinsertEntry(t.Context(), entry); err != nil || client.attempts != 2 {
			t.Fatalf("ReinsertEntry() after the wait = %v with %d submissions, want success with 2", err, client.attempts)
		}
		synctest.Wait()
	})
}

// A 5xx says nothing about the torrent. Reads that keep coming must not turn
// into a submission each, and the wait doubles.
func TestReinsertSpacesOutFailedSubmissions(t *testing.T) {
	runFixerTest(t, func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry) {
		client.submitErr = errors.New("torbox API error: Status: 500")
		start := time.Now()
		var at []time.Duration
		for time.Since(start) < 24*time.Hour {
			before := client.attempts
			if err := m.ReinsertEntry(t.Context(), entry); !errors.Is(err, errReaddDeferred) {
				t.Fatalf("ReinsertEntry() = %v, want a deferred re-insertion", err)
			}
			if client.attempts != before {
				at = append(at, time.Since(start).Round(time.Minute))
			}
			time.Sleep(time.Minute)
		}
		if entry.Bad {
			t.Fatal("entry was marked bad")
		}
		if len(at) < 4 || len(at) > 10 || at[1] != 5*time.Minute || at[2] != 15*time.Minute || at[3] != 35*time.Minute {
			t.Fatalf("submissions at %v, want 0s, 5m, 15m, 35m and at most 10 a day", at)
		}
	})
}

// Two successful re-insertions in a row are spaced out as well: a link that
// stays dead must not be answered with one submission per read.
func TestReinsertSpacesOutSuccessfulSubmissions(t *testing.T) {
	runFixerTest(t, func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry) {
		if err := m.ReinsertEntry(t.Context(), entry); err != nil {
			t.Fatal(err)
		}
		if err := m.ReinsertEntry(t.Context(), entry); !errors.Is(err, errReaddDeferred) || client.attempts != 1 {
			t.Fatalf("second ReinsertEntry() = %v with %d submissions, want it deferred", err, client.attempts)
		}
		synctest.Wait()
	})
}

// A verdict from the debrid still fails the entry, and a later success clears
// the mark for that debrid.
func TestReinsertVerdictMarksEntryBadUntilReset(t *testing.T) {
	runFixerTest(t, func(t *testing.T, m *Manager, client *flakyProvider, entry *storage.Entry) {
		client.statusErr = customerror.TorrentNotCachedError
		if err := m.ReinsertEntry(t.Context(), entry); err == nil || errors.Is(err, errReaddDeferred) {
			t.Fatalf("ReinsertEntry() = %v, want a failure", err)
		}
		if !entry.Bad || !m.fixer.IsFailedToReinsert(entry.InfoHash, "remaining") || client.deletions.Load() != 1 {
			t.Fatalf("bad = %v, deletions = %d; want the entry failed and its copy deleted", entry.Bad, client.deletions.Load())
		}
		m.fixer.ResetFailureState(entry.InfoHash)
		if m.fixer.IsFailedToReinsert(entry.InfoHash, "remaining") {
			t.Fatal("ResetFailureState() kept the debrid's mark")
		}
	})
}
