package torbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
)

// fakeTorbox serves /api/torrents/mylist from an account the test can change
// between calls. Listing requests get one torrent per page; requests with an
// id get that torrent or 404 ITEM_NOT_FOUND. It refuses any request without
// bypass_cache=true, since TorBox would answer those from a stale cache.
type fakeTorbox struct {
	mu            sync.Mutex
	present       map[int]bool
	listingStatus int    // non-zero: every listing page fails with this status
	lookupStatus  int    // non-zero: every id lookup fails with this status
	lookupBody    string // non-empty: every id lookup returns this 200 body
	failLaterPage bool   // pages after the first return success:false with an empty page
	loads         int    // listing loads (requests at offset 0)
	lookups       int    // id lookups
}

func (f *fakeTorbox) set(present map[int]bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.present = present
}

func (f *fakeTorbox) counts() (loads, lookups int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads, f.lookups
}

func (f *fakeTorbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	if q.Get("bypass_cache") != "true" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if idParam := q.Get("id"); idParam != "" {
		f.lookups++
		if f.lookupStatus != 0 {
			w.WriteHeader(f.lookupStatus)
			return
		}
		if f.lookupBody != "" {
			_, _ = w.Write([]byte(f.lookupBody))
			return
		}
		id, _ := strconv.Atoi(idParam)
		present, ok := f.present[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "error": "ITEM_NOT_FOUND", "data": nil})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"id": id, "download_present": present}})
		return
	}
	offset, _ := strconv.Atoi(q.Get("offset"))
	if offset == 0 {
		f.loads++
	}
	if f.listingStatus != 0 {
		w.WriteHeader(f.listingStatus)
		return
	}
	if offset > 0 && f.failLaterPage {
		_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "error": "DATABASE_ERROR", "data": []any{}})
		return
	}
	ids := make([]int, 0, len(f.present))
	for id := range f.present {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	data := []map[string]any{}
	if offset < len(ids) {
		data = append(data, map[string]any{"id": ids[offset], "download_present": f.present[ids[offset]]})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
}

func newFakeProvider(t *testing.T, fake *fakeTorbox) *Torbox {
	t.Helper()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return &Torbox{Host: server.URL, client: request.New(request.WithMaxRetries(0))}
}

// age pretends the last listing load, and any failed load, happened d ago.
func (tb *Torbox) age(d time.Duration) {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	tb.downloadPresentLoadedAt = tb.downloadPresentLoadedAt.Add(-d)
	tb.downloadPresentFailedAt = tb.downloadPresentFailedAt.Add(-d)
	for id, at := range tb.downloadMissing {
		tb.downloadMissing[id] = at.Add(-d)
	}
}

func wantUnavailable(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("%s reported %v, want HosterUnavailableError", what, err)
	}
}

func wantDeferred(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s succeeded, want a probe error", what)
	}
	if errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("%s reported the file unavailable, want a probe error: %v", what, err)
	}
}

func TestCheckFileConfirmsTorrentAddedAfterLoad(t *testing.T) {
	fake := &fakeTorbox{present: map[int]bool{1: true}}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("existing torrent: %v", err)
	}
	// Torrent 2 is added straight after the load, well inside every
	// listing cache window.
	fake.set(map[int]bool{1: true, 2: true})
	if err := tb.CheckFile(ctx, "", "torbox://2/0"); err != nil {
		t.Fatalf("torrent added after the load reported %v, want healthy", err)
	}
	if err := tb.CheckFile(ctx, "", "torbox://2/1"); err != nil {
		t.Fatalf("second file of the added torrent: %v", err)
	}
	if loads, lookups := fake.counts(); loads != 1 || lookups != 1 {
		t.Fatalf("loads, lookups = %d, %d; want 1, 1 (confirmed once, then remembered)", loads, lookups)
	}
}

func TestCheckFileReportsConfirmedLoss(t *testing.T) {
	fake := &fakeTorbox{present: map[int]bool{1: true, 2: false}}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	wantUnavailable(t, tb.CheckFile(ctx, "", "torbox://2/0"), "torrent with download_present=false")
	wantUnavailable(t, tb.CheckFile(ctx, "", "torbox://99/0"), "torrent TorBox no longer has")

	// Torrent 1 is lost after the first load; the next load sees it.
	fake.set(map[int]bool{1: false})
	tb.age(downloadPresentTTL)
	wantUnavailable(t, tb.CheckFile(ctx, "", "torbox://1/0"), "torrent lost after the first load")
	if loads, _ := fake.counts(); loads != 2 {
		t.Fatalf("listing loads = %d, want 2", loads)
	}
}

func TestCheckFileDefersWhenLookupFails(t *testing.T) {
	fake := &fakeTorbox{present: map[int]bool{1: true}}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("initial check: %v", err)
	}
	fake.mu.Lock()
	fake.lookupStatus = http.StatusInternalServerError
	fake.mu.Unlock()
	wantDeferred(t, tb.CheckFile(ctx, "", "torbox://2/0"), "torrent absent from the listing with a failing lookup")
}

func TestCheckFileKeepsSnapshotWhenLaterPageFails(t *testing.T) {
	fake := &fakeTorbox{present: map[int]bool{1: true, 2: true}}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	if err := tb.CheckFile(ctx, "", "torbox://2/0"); err != nil {
		t.Fatalf("initial check: %v", err)
	}
	fake.mu.Lock()
	fake.failLaterPage = true
	fake.mu.Unlock()
	tb.age(downloadPresentTTL)

	wantDeferred(t, tb.CheckFile(ctx, "", "torbox://2/0"), "probe during a failed reload")
	tb.downloadPresentMu.Lock()
	kept := len(tb.downloadPresent) == 2 && tb.downloadPresent["1"] && tb.downloadPresent["2"]
	tb.downloadPresentMu.Unlock()
	if !kept {
		t.Fatal("a failed reload replaced the last good listing")
	}
}

func TestCheckFileSpacesReloadsAfterFailure(t *testing.T) {
	fake := &fakeTorbox{listingStatus: http.StatusInternalServerError}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	for range 20 {
		wantDeferred(t, tb.CheckFile(ctx, "", "torbox://1/0"), "probe against a failing listing")
	}
	if loads, _ := fake.counts(); loads != 1 {
		t.Fatalf("listing loads = %d, want 1 within the retry wait", loads)
	}

	fake.mu.Lock()
	fake.listingStatus = 0
	fake.present = map[int]bool{1: true}
	fake.mu.Unlock()
	tb.age(downloadPresentRetryWait)
	if err := tb.CheckFile(ctx, "", "torbox://1/0"); err != nil {
		t.Fatalf("after the retry wait: %v", err)
	}
}

func TestCheckFileRequiresExplicitFlagForRequestedTorrent(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"flag omitted", `{"success":true,"data":{"id":7}}`},
		{"flag null", `{"success":true,"data":{"id":7,"download_present":null}}`},
		{"id omitted", `{"success":true,"data":{"download_present":false}}`},
		{"different torrent", `{"success":true,"data":{"id":8,"download_present":false}}`},
		{"different torrent in array", `{"success":true,"data":[{"id":8,"download_present":false}]}`},
		{"success false", `{"success":false,"error":"DATABASE_ERROR","data":{"id":7,"download_present":false}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeTorbox{present: map[int]bool{1: true}, lookupBody: tc.body}
			tb := newFakeProvider(t, fake)
			wantDeferred(t, tb.CheckFile(context.Background(), "", "torbox://7/0"), "lookup with "+tc.name)
		})
	}

	fake := &fakeTorbox{present: map[int]bool{1: true}, lookupBody: `{"success":true,"data":[{"id":7,"download_present":false}]}`}
	tb := newFakeProvider(t, fake)
	wantUnavailable(t, tb.CheckFile(context.Background(), "", "torbox://7/0"), "explicit false for the requested torrent in array form")
}

func TestCheckFileRemembersConfirmedLossPerTorrent(t *testing.T) {
	fake := &fakeTorbox{present: map[int]bool{1: true, 2: false}}
	tb := newFakeProvider(t, fake)
	ctx := context.Background()

	// A season pack: several files on one missing torrent, and one that
	// TorBox no longer lists at all.
	for _, link := range []string{"torbox://2/0", "torbox://2/1", "torbox://2/2", "torbox://9/0", "torbox://9/1"} {
		wantUnavailable(t, tb.CheckFile(ctx, "", link), link)
	}
	if _, lookups := fake.counts(); lookups != 2 {
		t.Fatalf("lookups = %d, want 2 (one per missing torrent)", lookups)
	}

	// TorBox recovers torrent 2. The listing is still fresh and still says
	// false, so only the expiring confirmation lets the probe see it.
	fake.set(map[int]bool{1: true, 2: true})
	tb.downloadPresentMu.Lock()
	for id, at := range tb.downloadMissing {
		tb.downloadMissing[id] = at.Add(-downloadMissingTTL)
	}
	tb.downloadPresentMu.Unlock()
	if err := tb.CheckFile(ctx, "", "torbox://2/0"); err != nil {
		t.Fatalf("recovered torrent after the confirmation expired: %v", err)
	}
	if loads, lookups := fake.counts(); loads != 1 || lookups != 3 {
		t.Fatalf("loads, lookups = %d, %d; want 1, 3", loads, lookups)
	}
}
