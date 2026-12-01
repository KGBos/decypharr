package torbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
)

// fakeListing serves /api/torrents/mylist from a listing the test can change
// between calls, and counts the requests that reach it.
type fakeListing struct {
	mu       sync.Mutex
	present  map[int]bool
	status   int
	requests int
}

func (f *fakeListing) set(present map[int]bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.present = present
}

func (f *fakeListing) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *fakeListing) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Count listing loads: each one starts at offset 0 and pages until an
	// empty page.
	if r.URL.Query().Get("offset") == "0" {
		f.requests++
	}
	if f.status != 0 {
		w.WriteHeader(f.status)
		return
	}
	data := []map[string]any{}
	// One page: every torrent at offset 0, nothing after it.
	if r.URL.Query().Get("offset") == "0" {
		for id, present := range f.present {
			data = append(data, map[string]any{"id": id, "download_present": present})
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
}

func newListingProvider(t *testing.T, listing *fakeListing) *Torbox {
	t.Helper()
	server := httptest.NewServer(listing)
	t.Cleanup(server.Close)
	return &Torbox{Host: server.URL, client: request.New(request.WithMaxRetries(0))}
}

// age pretends the last successful load happened d ago.
func (tb *Torbox) age(d time.Duration) {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	tb.downloadPresentLoadedAt = tb.downloadPresentLoadedAt.Add(-d)
	tb.downloadPresentAttemptAt = tb.downloadPresentAttemptAt.Add(-d)
}

func TestCheckFileFindsTorrentAddedAfterFirstLoad(t *testing.T) {
	listing := &fakeListing{present: map[int]bool{1: true}}
	tb := newListingProvider(t, listing)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("existing torrent: %v", err)
	}
	// Torrent 2 is added to the account after the first load.
	listing.set(map[int]bool{1: true, 2: true})
	tb.age(2 * downloadPresentRetryWait)

	if err := tb.CheckFile(ctx, "", "torbox://2/0"); err != nil {
		t.Fatalf("torrent added after the first load reported %v, want healthy", err)
	}
	if got := listing.count(); got != 2 {
		t.Fatalf("listing loads = %d, want 2 (initial load + one reload on the miss)", got)
	}
}

func TestCheckFileSeesTorrentLostAfterFirstLoad(t *testing.T) {
	listing := &fakeListing{present: map[int]bool{1: true}}
	tb := newListingProvider(t, listing)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("initial check: %v", err)
	}
	// TorBox later marks the torrent missing (download_present=false).
	listing.set(map[int]bool{1: false})
	tb.age(downloadPresentTTL)

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("lost torrent reported %v, want HosterUnavailableError", err)
	}
}

func TestCheckFileMissOnFreshListingDoesNotReload(t *testing.T) {
	listing := &fakeListing{present: map[int]bool{1: true}}
	tb := newListingProvider(t, listing)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("initial check: %v", err)
	}
	for range 50 {
		if err := tb.CheckFile(ctx, "", "torbox://99/0"); !errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("absent torrent reported %v, want HosterUnavailableError", err)
		}
	}
	if got := listing.count(); got != 1 {
		t.Fatalf("listing loads = %d, want 1: misses against a fresh listing must not reload", got)
	}
}

func TestCheckFileSpacesReloadsAfterFailure(t *testing.T) {
	listing := &fakeListing{status: http.StatusInternalServerError}
	tb := newListingProvider(t, listing)
	ctx := context.Background()

	for range 20 {
		if err := tb.CheckFile(ctx, "", "torbox://1/0"); err == nil {
			t.Fatal("CheckFile succeeded against a failing listing")
		} else if errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("a failed listing must not mark files unavailable: %v", err)
		}
	}
	if got := listing.count(); got != 1 {
		t.Fatalf("listing loads = %d, want 1 within the retry wait", got)
	}

	listing.mu.Lock()
	listing.status = 0
	listing.present = map[int]bool{1: true}
	listing.mu.Unlock()
	tb.age(downloadPresentRetryWait)
	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("after the retry wait: %v", err)
	}
}
