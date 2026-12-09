package repair

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type removedProviderBackend struct {
	Backend
	reinsert func(*storage.Entry) error
}

func (b *removedProviderBackend) ProviderClient(string) debrid.Client { return nil }
func (b *removedProviderBackend) ReinsertEntry(_ context.Context, entry *storage.Entry) error {
	return b.reinsert(entry)
}

func TestProbeEntryWithRemovedProvider(t *testing.T) {
	for _, tc := range []struct {
		name        string
		autoRepair  bool
		replacement bool
		unrestrict  bool
	}{
		{name: "check only"},
		{name: "unrestrict", unrestrict: true},
		{name: "repair fails", autoRepair: true},
		{name: "activate replacement", autoRepair: true, replacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRepairTestStorage(t)
			entry := &storage.Entry{
				InfoHash: "0123456789012345678901234567890123456789", Name: "release",
				Protocol: config.ProtocolTorrent, ActiveProvider: "removed",
				Files: map[string]*storage.File{
					"video.mkv": {Name: "video.mkv", InfoHash: "0123456789012345678901234567890123456789"},
				},
				Providers: map[string]*storage.ProviderEntry{
					"removed":   {Provider: "removed", ID: "old", Status: types.TorrentStatusDownloaded},
					"remaining": {Provider: "remaining", ID: "new", Status: types.TorrentStatusDownloaded},
				},
			}
			if err := store.AddOrUpdate(entry); err != nil {
				t.Fatal(err)
			}
			calls := 0
			backend := &removedProviderBackend{reinsert: func(e *storage.Entry) error {
				calls++
				if !tc.replacement {
					return errors.New("no replacement available")
				}
				if err := e.ActivatePlacement("remaining"); err != nil {
					return err
				}
				return store.AddOrUpdate(e)
			}}
			service := New(Dependencies{Storage: store, Backend: backend})
			candidate := &candidate{name: entry.Name, item: &storage.EntryItem{Name: entry.Name, Files: entry.Files}}
			health := service.probeEntry(t.Context(), "run", candidate, newErrorCache(), nil, RunOptions{UnrestrictLink: tc.unrestrict}, tc.autoRepair)
			want := storage.HealthBroken
			if tc.replacement {
				want = storage.HealthHealthy
			}
			if health.Status != want {
				t.Fatalf("health = %s, want %s", health.Status, want)
			}
			if want == storage.HealthBroken && (health.FailureReason != "provider_client_not_found" || health.BrokenCount != 1) {
				t.Fatalf("broken health = %#v", health)
			}
			if tc.autoRepair && calls != 1 || !tc.autoRepair && calls != 0 {
				t.Fatalf("repair calls = %d", calls)
			}
			saved, err := store.GetEntryHealth(entry.Name)
			if err != nil || saved.Status != want {
				t.Fatalf("saved health = %#v, error = %v", saved, err)
			}
			loaded, err := store.Get(entry.InfoHash)
			if err != nil {
				t.Fatal(err)
			}
			if tc.replacement && loaded.ActiveProvider != "remaining" {
				t.Fatalf("active provider = %q", loaded.ActiveProvider)
			}
		})
	}
}

func TestDirectTorrentResubmitsPerSweep(t *testing.T) {
	store := newRepairTestStorage(t)
	var mu sync.Mutex
	attempts := make(map[string]int)
	backend := &removedProviderBackend{reinsert: func(entry *storage.Entry) error {
		mu.Lock()
		attempts[entry.InfoHash]++
		mu.Unlock()
		return errors.New("resubmit failed")
	}}
	service := New(Dependencies{Storage: store, Backend: backend})
	const torrents = 8
	files := make([]map[string]*storage.File, torrents)
	for i := range files {
		hash := fmt.Sprintf("%040x", i+1)
		files[i] = map[string]*storage.File{"video.mkv": {Name: "video.mkv", InfoHash: hash}}
		if err := store.AddOrUpdate(&storage.Entry{
			InfoHash: hash, Name: hash, Protocol: config.ProtocolTorrent,
			ActiveProvider: "removed", Files: files[i],
		}); err != nil {
			t.Fatal(err)
		}
	}

	for _, sweep := range []struct {
		name       string
		autoRepair bool
		want       int
	}{
		{name: "detect only"},
		{name: "repair", autoRepair: true, want: 5},
		{name: "next sweep", autoRepair: true, want: 5},
	} {
		t.Run(sweep.name, func(t *testing.T) {
			clear(attempts)
			heal := newErrorCache()
			start := make(chan struct{})
			var workers sync.WaitGroup
			for i := range torrents * 2 {
				workers.Go(func() {
					<-start
					name := fmt.Sprintf("entry-%d", i)
					c := &candidate{name: name, item: &storage.EntryItem{Name: name, Files: files[i%torrents]}}
					h := service.probeEntry(t.Context(), "run", c, heal, nil, RunOptions{}, sweep.autoRepair)
					if h == nil || h.Status != storage.HealthBroken || h.BrokenCount != 1 {
						t.Errorf("entry %d should stay reported as broken: %#v", i, h)
					}
				})
			}
			close(start)
			workers.Wait()
			if len(attempts) != sweep.want {
				t.Fatalf("attempted %d distinct torrents, want %d", len(attempts), sweep.want)
			}
			for hash, count := range attempts {
				if count != 1 {
					t.Errorf("torrent %s was attempted %d times", hash, count)
				}
			}
		})
	}
}

type repairProbeClient struct {
	debrid.Client
	provider string
	check    func(context.Context, string) error
}

func (c repairProbeClient) Config() config.Debrid { return config.Debrid{Provider: c.provider} }
func (c repairProbeClient) SupportsCheck() bool   { return true }
func (c repairProbeClient) CheckFile(ctx context.Context, _, link string) error {
	return c.check(ctx, link)
}

type repairProbeBackend struct {
	Backend
	client debrid.Client
}

func (b repairProbeBackend) ProviderClient(string) debrid.Client { return b.client }

func TestTorrentProbeDefersTransientErrorsAndUsesTorBoxPresence(t *testing.T) {
	entry := &storage.Entry{
		ActiveProvider: "my-torbox",
		Providers: map[string]*storage.ProviderEntry{
			"my-torbox": {ID: "42", Files: map[string]*storage.ProviderFile{
				"video.mkv": {Id: "7"},
			}},
		},
	}
	file := &storage.File{Name: "video.mkv"}
	for _, tc := range []struct {
		name     string
		provider string
		err      error
		want     storage.HealthStatus
		link     string
	}{
		{"transient provider failure", "realdebrid", context.DeadlineExceeded, storage.HealthUnknown, "7"},
		{"TorBox torrent removed", "torbox", customerror.HosterUnavailableError, storage.HealthBroken, "42"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := repairProbeClient{provider: tc.provider, check: func(_ context.Context, link string) error {
				if link != tc.link {
					t.Fatalf("check link = %q, want %q", link, tc.link)
				}
				return tc.err
			}}
			r := &Service{backend: repairProbeBackend{client: client}}
			result := r.probeTorrentFile(t.Context(), entry, file, file.Name, fileResult{}, RunOptions{UnrestrictLink: tc.provider == "torbox"})
			if got := rollupStatus([]fileResult{{healthy: true}, result}); got != tc.want {
				t.Fatalf("health = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCancelledTorrentProbeKeepsLastHealth(t *testing.T) {
	store := newRepairTestStorage(t)
	entry := &storage.Entry{
		InfoHash: "0123456789012345678901234567890123456789", Name: "release",
		Protocol: config.ProtocolTorrent, ActiveProvider: "realdebrid",
		Files: map[string]*storage.File{
			"video.mkv": {Name: "video.mkv", InfoHash: "0123456789012345678901234567890123456789"},
		},
		Providers: map[string]*storage.ProviderEntry{
			"realdebrid": {ID: "example", Status: types.TorrentStatusDownloaded, Files: map[string]*storage.ProviderFile{
				"video.mkv": {Id: "file", Link: "link"},
			}},
		},
	}
	if err := store.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	checked := time.Now().Truncate(time.Second).Add(-time.Hour)
	due := checked.Add(24 * time.Hour)
	if err := store.SaveEntryHealth(&storage.EntryHealth{
		EntryName: entry.Name, Status: storage.HealthHealthy, LastCheckedAt: checked, NextCheckDueAt: due,
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := repairProbeClient{provider: "realdebrid", check: func(ctx context.Context, _ string) error {
		cancel()
		return ctx.Err()
	}}
	r := New(Dependencies{Storage: store, Backend: repairProbeBackend{client: client}})
	c := &candidate{name: entry.Name, item: &storage.EntryItem{Name: entry.Name, Files: entry.Files}}
	if got := r.probeEntry(ctx, "run", c, newErrorCache(), nil, RunOptions{}, false); got != nil {
		t.Fatalf("cancelled probe returned a new result: %#v", got)
	}
	saved, err := store.GetEntryHealth(entry.Name)
	if err != nil || saved.Status != storage.HealthHealthy || saved.ActiveRunID != "" ||
		!saved.LastCheckedAt.Equal(checked) || !saved.NextCheckDueAt.Equal(due) {
		t.Fatalf("cancelled probe changed saved health: %#v, error %v", saved, err)
	}
}
