package manager

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func newNZBTestManager(t *testing.T) *Manager {
	t.Helper()
	oldPath := config.GetMainPath()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() { config.SetConfigPath(oldPath) })

	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers: []config.UsenetProvider{{
			Host:           "127.0.0.1",
			Port:           1,
			MaxConnections: 1,
		}},
		MaxConnections:           1,
		ProcessingMaxConnections: 1,
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })

	usenetClient, err := usenet.New()
	if err != nil {
		t.Fatalf("create usenet client: %v", err)
	}
	t.Cleanup(func() {
		if err := usenetClient.Close(); err != nil {
			t.Errorf("close usenet client: %v", err)
		}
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

	return &Manager{
		usenet: usenetClient,
		queue:  newQueue(store, ""),
		logger: zerolog.Nop(),
	}
}

func TestRestoredDownloadWaitsForUsenet(t *testing.T) {
	m := newNZBTestManager(t)
	m.ctx = t.Context()
	m.processingEntries = xsync.NewMap[string, struct{}]()
	client := m.usenet
	m.usenet = nil
	entry := &storage.Entry{
		InfoHash: "interrupted", Name: "release", Protocol: config.ProtocolNZB,
		State: storage.EntryStateDownloading, Status: debridTypes.TorrentStatusDownloading,
		IsDownloading: true, Progress: 0.5,
	}
	if err := m.queue.Add(entry); err != nil {
		t.Fatal(err)
	}
	m.restoreActiveDownloadJobs()
	m.processQueuedEntries()
	m.downloadTasks.Wait()
	saved, err := m.queue.GetTorrent(entry.InfoHash)
	if err != nil || saved.IsDownloading || saved.State != storage.EntryStateDownloading || saved.Progress != 0.5 {
		t.Fatalf("interrupted NZB changed while Usenet was unavailable: %#v, %v", saved, err)
	}

	// A later poll must observe the provider's result after reconfiguration.
	m.usenet = client
	if err := client.NZBStorage().AddNZB(&storage.NZB{ID: entry.InfoHash, Status: usenet.NZBStatusFailed}); err != nil {
		t.Fatal(err)
	}
	m.processQueuedEntries()
	m.downloadTasks.Wait()
	saved, err = m.queue.GetTorrent(entry.InfoHash)
	if err != nil || saved.State != storage.EntryStateError || saved.LastError != "nzb processing failed" {
		t.Fatalf("NZB did not resume polling: %#v, %v", saved, err)
	}
}

func TestAddNewNZBQueuesBeforeNetworkParsing(t *testing.T) {
	m := newNZBTestManager(t)
	received := make(chan *Job, 1)
	release := make(chan *Job, 1)
	processed := make(chan struct{}, 1)
	m.jobQueue = NewJobQueue(t.Context(), 1, func(ctx context.Context, job *Job) {
		received <- job
		if queued := <-release; queued != nil {
			m.processJob(ctx, queued)
		}
		processed <- struct{}{}
	})
	t.Cleanup(m.jobQueue.Close)
	t.Cleanup(func() {
		select {
		case release <- nil:
		default:
		}
	})

	req := NewNZBRequest(
		"release.nzb",
		t.TempDir(),
		[]byte("network parsing must happen in the worker"),
		arr.Arr{Name: "sonarr"},
		config.DownloadActionSymlink,
		"",
		ImportTypeSABnzbd,
		false,
	)

	id, err := m.AddNewNZB(t.Context(), req)
	if err != nil {
		t.Fatalf("AddNewNZB() error = %v", err)
	}
	if id != req.Id {
		t.Fatalf("AddNewNZB() id = %q, want %q", id, req.Id)
	}
	if len(req.NZBContent) != 0 {
		t.Fatal("queued request retained NZB content in memory")
	}

	entry, err := m.queue.GetTorrent(id)
	if err != nil {
		t.Fatalf("get queued NZB: %v", err)
	}
	if entry.Status != debridTypes.TorrentStatusQueued || entry.Magnet == "" {
		t.Fatalf("queued NZB status/path = %q/%q", entry.Status, entry.Magnet)
	}
	if _, err := os.Stat(entry.Magnet); err != nil {
		t.Fatalf("staged NZB source: %v", err)
	}

	select {
	case job := <-received:
		if job.Entry == nil || job.Entry.InfoHash != entry.InfoHash || len(job.Request.NZBContent) != 0 {
			t.Fatalf("queued job parsed synchronously: %#v", job)
		}
	case <-time.After(time.Second):
		t.Fatal("NZB job was not submitted")
	}

	restored, err := m.rebuildQueuedNZBJob(entry)
	if err != nil || restored.Request != nil || restored.Entry.Magnet != entry.Magnet {
		t.Fatalf("restored job must carry only its saved entry and source path: %v, %v", restored, err)
	}

	release <- restored
	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("queued NZB was not processed")
	}
	failed, err := m.queue.GetTorrent(id)
	if err != nil {
		t.Fatalf("get failed NZB: %v", err)
	}
	if failed.State != storage.EntryStateError {
		t.Fatalf("invalid NZB state = %q, want error", failed.State)
	}
}
func TestReportNZBAvailabilityIsSafeWhenHearsayDisabled(t *testing.T) {
	m := &Manager{}
	m.reportNZBAvailability("subject", true)
}

func TestRestoredNZBWithoutSourceFailsClearly(t *testing.T) {
	m := newNZBTestManager(t)
	// A restored entry persisted after its parse: the staged .queued copy is
	// gone and no stored .nzb remains, so there is nothing to parse.
	entry := &storage.Entry{
		InfoHash: "0123456789012345678901234567890123456789",
		Name:     "release.nzb",
		Protocol: config.ProtocolNZB,
		Status:   debridTypes.TorrentStatusQueued,
		State:    storage.EntryStateDownloading,
	}
	if err := m.queue.Add(entry); err != nil {
		t.Fatal(err)
	}
	err := m.processNZBJob(t.Context(), &Job{ID: entry.InfoHash, Type: JobTypeNZB, Entry: entry})
	if err == nil || !strings.Contains(err.Error(), "no staged or stored source") {
		t.Fatalf("restored NZB with no source = %v, want a clear missing-source error", err)
	}
}
