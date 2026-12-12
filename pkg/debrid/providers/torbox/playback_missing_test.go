package torbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime/pprof"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// presenceServer serves the TorBox mylist presence lookup (id form and
// listing form) plus the requestdl CDN resolution, counting each. It lets
// playback tests prove whether a resolution spent a requestdl call.
type presenceServer struct {
	mu            sync.Mutex
	present       map[int]bool
	lookupStatus  int
	listingBody   string
	requestdl     atomic.Int64
	lookups       atomic.Int64
	requestdlCode int
}

func (s *presenceServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/torrents/mylist":
		q := r.URL.Query()
		s.mu.Lock()
		defer s.mu.Unlock()
		if idParam := q.Get("id"); idParam != "" {
			s.lookups.Add(1)
			if s.lookupStatus != 0 {
				w.WriteHeader(s.lookupStatus)
				return
			}
			id, _ := strconv.Atoi(idParam)
			present, ok := s.present[id]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "error": "ITEM_NOT_FOUND", "data": nil})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"id": id, "download_present": present}})
			return
		}
		if s.listingBody != "" {
			// The listing load pages until an empty page; serve the
			// fixture body on the first page only.
			if q.Get("offset") != "" && q.Get("offset") != "0" {
				_, _ = w.Write([]byte(`{"success":true,"data":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"data":` + s.listingBody + `}`))
			return
		}
		ids := make([]int, 0, len(s.present))
		for id := range s.present {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		offset, _ := strconv.Atoi(q.Get("offset"))
		data := []map[string]any{}
		if offset < len(ids) {
			for _, id := range ids[offset:] {
				data = append(data, map[string]any{"id": id, "download_present": s.present[id]})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	case requestdlPath:
		s.requestdl.Add(1)
		if s.requestdlCode != 0 {
			w.WriteHeader(s.requestdlCode)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "error": "DATABASE_ERROR"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": "https://cdn.example.test/movie"})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func newPresenceTorbox(t *testing.T, srv *presenceServer) *Torbox {
	t.Helper()
	server := httptest.NewServer(srv)
	t.Cleanup(server.Close)
	return playbackTorbox(t, server.URL, time.Hour)
}

// seedLoadedCache pretends a repair listing load just happened carrying
// entries, so playback confirms through the direct lookup when the cache
// has no fresh verdict for a torrent.
func seedLoadedCache(tb *Torbox, entries map[string]bool) {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	tb.downloadPresent = entries
	tb.downloadPresentLoadedAt = time.Now()
}

// A torrent TorBox no longer holds (reported missing / expired) must fail
// playback fast from presence knowledge, spending no requestdl call.
func TestPlaybackShortCircuitsConfirmedMissingTorrent(t *testing.T) {
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	t.Run("remembered confirmed loss", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: false}}
		tb := newPresenceTorbox(t, srv)
		tb.downloadPresentMu.Lock()
		tb.downloadMissing = map[string]time.Time{"1": time.Now()}
		tb.downloadPresentMu.Unlock()

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) || !dl.Empty() {
			t.Fatalf("link=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
		}
		if got := srv.requestdl.Load(); got != 0 {
			t.Fatalf("requestdl calls=%d, want 0", got)
		}
	})

	t.Run("fresh listing says absent", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: false}}
		tb := newPresenceTorbox(t, srv)
		tb.downloadPresentMu.Lock()
		tb.downloadPresent = map[string]bool{"1": false}
		tb.downloadPresentLoadedAt = time.Now()
		tb.downloadPresentMu.Unlock()

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) || !dl.Empty() {
			t.Fatalf("link=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
		}
		if got := srv.requestdl.Load(); got != 0 {
			t.Fatalf("requestdl calls=%d, want 0", got)
		}
	})

	t.Run("confirmed on lookup", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: false}}
		tb := newPresenceTorbox(t, srv)
		seedLoadedCache(tb, map[string]bool{})

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) || !dl.Empty() {
			t.Fatalf("link=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
		}
		if got := srv.requestdl.Load(); got != 0 {
			t.Fatalf("requestdl calls=%d, want 0", got)
		}
		if got := srv.lookups.Load(); got != 1 {
			t.Fatalf("presence lookups=%d, want 1", got)
		}
	})
}

// A presence lookup that errors must not block playback: resolution falls
// through to requestdl exactly as before the short-circuit existed.
func TestPlaybackFailsOpenWhenPresenceLookupErrors(t *testing.T) {
	srv := &presenceServer{present: map[int]bool{1: true}, lookupStatus: http.StatusInternalServerError}
	tb := newPresenceTorbox(t, srv)
	seedLoadedCache(tb, map[string]bool{})
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
	if err != nil {
		t.Fatalf("playback failed open: %v", err)
	}
	if dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("link=%q", dl.DownloadLink)
	}
	if got := srv.requestdl.Load(); got != 1 {
		t.Fatalf("requestdl calls=%d, want 1 (fail-open resolution)", got)
	}
}

// loadListingIntoCache runs the real listing load against the fake server
// and installs the result as a listing loaded at loadedAt.
func loadListingIntoCache(t *testing.T, tb *Torbox, loadedAt time.Time) {
	t.Helper()
	present, err := tb.loadDownloadPresent(context.Background())
	if err != nil {
		t.Fatalf("load listing: %v", err)
	}
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	tb.downloadPresent = present
	tb.downloadPresentLoadedAt = loadedAt
}

// An omitted or null download_present flag in the listing is unknown, not
// missing: playback must send the torrent through direct confirmation and
// fail open, never block a healthy torrent on an absent flag.
func TestPlaybackFailsOpenWhenListingFlagUnknown(t *testing.T) {
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}
	for name, listingBody := range map[string]string{
		"flag omitted": `[{"id":1}]`,
		"flag null":    `[{"id":1,"download_present":null}]`,
	} {
		t.Run(name, func(t *testing.T) {
			srv := &presenceServer{present: map[int]bool{1: true}, listingBody: listingBody}
			tb := newPresenceTorbox(t, srv)
			loadListingIntoCache(t, tb, time.Now())

			dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
			if err != nil {
				t.Fatalf("unknown listing flag blocked playback: %v", err)
			}
			if dl.DownloadLink != "https://cdn.example.test/movie" {
				t.Fatalf("link=%q", dl.DownloadLink)
			}
			if got := srv.lookups.Load(); got != 1 {
				t.Fatalf("presence lookups=%d, want 1 (direct confirmation)", got)
			}
			if got := srv.requestdl.Load(); got != 1 {
				t.Fatalf("requestdl calls=%d, want 1", got)
			}
		})
	}
}

// The newest presence verdict decides: a positive listing loaded after a
// confirmed loss clears the older missing record, and a confirmed loss
// recorded after a positive listing still blocks.
func TestPlaybackNewestPresenceVerdictDecides(t *testing.T) {
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}
	now := time.Now()

	t.Run("newer positive listing beats older missing record", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: true}}
		tb := newPresenceTorbox(t, srv)
		loadListingIntoCache(t, tb, now)
		tb.downloadPresentMu.Lock()
		tb.downloadMissing = map[string]time.Time{"1": now.Add(-time.Minute)}
		tb.downloadPresentMu.Unlock()

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if err != nil {
			t.Fatalf("newer positive listing lost to older missing record: %v", err)
		}
		if dl.DownloadLink != "https://cdn.example.test/movie" {
			t.Fatalf("link=%q", dl.DownloadLink)
		}
		if got := srv.requestdl.Load(); got != 1 {
			t.Fatalf("requestdl calls=%d, want 1", got)
		}
	})

	t.Run("newer missing record beats older positive listing", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: true}}
		tb := newPresenceTorbox(t, srv)
		loadListingIntoCache(t, tb, now.Add(-time.Minute))
		tb.downloadPresentMu.Lock()
		tb.downloadMissing = map[string]time.Time{"1": now}
		tb.downloadPresentMu.Unlock()

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) || !dl.Empty() {
			t.Fatalf("link=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
		}
		if got := srv.requestdl.Load(); got != 0 {
			t.Fatalf("requestdl calls=%d, want 0", got)
		}
	})
}

// Playback confirmation is a single HTTP attempt: a 502 must not turn into
// retrying requests before playback fails open to normal resolution. The
// repair probe keeps its retrying confirmation.
func TestPlaybackPresenceConfirmIsSingleAttemptOn502(t *testing.T) {
	srv := &presenceServer{present: map[int]bool{1: true}, lookupStatus: http.StatusBadGateway}
	tb := newPresenceTorbox(t, srv)
	seedLoadedCache(tb, map[string]bool{})
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
	if err != nil {
		t.Fatalf("502 confirm blocked playback instead of failing open: %v", err)
	}
	if dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("link=%q", dl.DownloadLink)
	}
	if got := srv.lookups.Load(); got != 1 {
		t.Fatalf("presence lookups=%d, want exactly 1 attempt total", got)
	}
	if got := srv.requestdl.Load(); got != 1 {
		t.Fatalf("requestdl calls=%d, want 1 (fail-open resolution)", got)
	}
}

// The unavailable result must carry the requested filename: the link
// service repairs the torrent and retries with dl.Filename (service.go
// handleBadLink), so an empty filename fails the original read with
// file_not_found even after a successful repair.
func TestPlaybackUnavailablePreservesFilename(t *testing.T) {
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	t.Run("remembered confirmed loss", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: false}}
		tb := newPresenceTorbox(t, srv)
		tb.downloadPresentMu.Lock()
		tb.downloadMissing = map[string]time.Time{"1": time.Now()}
		tb.downloadPresentMu.Unlock()

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("err=%v, want HosterUnavailableError", err)
		}
		if !dl.Empty() {
			t.Fatalf("unavailable result unexpectedly carries a URL: %q", dl.DownloadLink)
		}
		if dl.Filename != file.Name {
			t.Fatalf("Filename=%q, want %q (repair retry keys off it)", dl.Filename, file.Name)
		}
	})

	t.Run("confirmed on lookup", func(t *testing.T) {
		srv := &presenceServer{present: map[int]bool{1: false}}
		tb := newPresenceTorbox(t, srv)
		seedLoadedCache(tb, map[string]bool{})

		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
		if !errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("err=%v, want HosterUnavailableError", err)
		}
		if dl.Filename != file.Name {
			t.Fatalf("Filename=%q, want %q (repair retry keys off it)", dl.Filename, file.Name)
		}
	})
}

// Playback must not stall behind a repair probe's in-progress listing load:
// the presence mutex guards cache state only, never HTTP I/O, so an
// unrelated healthy torrent resolves within its deadline while CheckFile
// is still waiting on a slow listing page.
func TestPlaybackDoesNotStallBehindSlowRepairListing(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	released := false
	unblock := func() {
		if !released {
			released = true
			close(release)
		}
	}
	defer unblock()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/torrents/mylist":
			q := r.URL.Query()
			if q.Get("id") != "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"id": 1, "download_present": true}})
				return
			}
			if q.Get("offset") == "0" || q.Get("offset") == "" {
				select {
				case entered <- struct{}{}:
				default:
				}
				// Headers (and the first bytes) go out, then the body
				// stalls: the repair load is mid-read, past the request
				// throttle's wire admission, exactly the in-progress
				// repair state Spotter reproduced.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"success":true,"data":[{"id":1,"download_present":true},`))
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
				<-release
				_, _ = w.Write([]byte(`{"id":2,"download_present":true}]}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{}})
		case requestdlPath:
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": "https://cdn.example.test/movie"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	tb := playbackTorbox(t, server.URL, time.Hour)

	checkDone := make(chan error, 1)
	go func() {
		checkDone <- tb.CheckFile(context.Background(), "", "torbox://1/0")
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("repair listing load never reached the server")
	}

	// Playback for an unrelated healthy torrent, deadline 700 ms, while the
	// repair listing page is still in flight.
	type playResult struct {
		dl  types.DownloadLink
		err error
	}
	playDone := make(chan playResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		defer cancel()
		dl, err := tb.GetDownloadLinkForPlayback(ctx, "2", &types.File{Id: "3", Link: "torbox://2/3", Name: "movie2"})
		playDone <- playResult{dl, err}
	}()

	var result playResult
	stalled := false
	select {
	case result = <-playDone:
	case <-time.After(700 * time.Millisecond):
		stalled = true
		_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 1)
	}

	unblock()
	select {
	case <-checkDone:
	case <-time.After(10 * time.Second):
		t.Fatal("repair CheckFile never finished after the listing was released")
	}
	if stalled {
		t.Fatal("playback stalled behind the in-progress repair listing past its 700 ms deadline")
	}
	if result.err != nil {
		t.Fatalf("playback during slow repair listing: %v", result.err)
	}
	if result.dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("link=%q", result.dl.DownloadLink)
	}
}

// A listing reload that captured a torrent as missing, then stalled, must
// not overwrite a successful playback confirmation recorded during the
// reload when it installs its snapshot: opening a second file of that
// torrent must still resolve instead of reporting HosterUnavailableError.
func TestReloadPreservesPlaybackConfirmationRecordedDuringLoad(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }

	var requestdlCount atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/torrents/mylist":
			q := r.URL.Query()
			if q.Get("id") != "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"id": 1, "download_present": true}})
				return
			}
			switch q.Get("offset") {
			case "0", "":
				// Captured while torrent 1 was missing.
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{{"id": 1, "download_present": false}}})
			case "1":
				select {
				case entered <- struct{}{}:
				default:
				}
				// Flush headers before pausing so the request throttle
				// releases the wire for the other request.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"success":true,"data":[{"id":2,`))
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
				<-release
				_, _ = w.Write([]byte(`"download_present":true}]}`))
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{}})
			}
		case requestdlPath:
			requestdlCount.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": "https://cdn.example.test/movie"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	defer unblock() // release before Close (LIFO) so a failure path cannot wedge the server
	tb := playbackTorbox(t, server.URL, time.Hour)

	// Stale cache, so the repair check reloads, but with no fresh verdict
	// for torrent 1, so playback still confirms it directly.
	tb.downloadPresentMu.Lock()
	tb.downloadPresent = map[string]bool{"9": true}
	tb.downloadPresentLoadedAt = time.Now().Add(-downloadPresentTTL - time.Minute)
	tb.downloadPresentMu.Unlock()

	checkDone := make(chan error, 1)
	go func() {
		checkDone <- tb.CheckFile(context.Background(), "", "torbox://2/0")
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("repair listing load never reached the server")
	}

	// Playback confirms torrent 1 present while the reload is stalled.
	dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"})
	if err != nil {
		t.Fatalf("playback during reload: %v", err)
	}
	if dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("playback during reload: link=%q", dl.DownloadLink)
	}
	if got := requestdlCount.Load(); got != 1 {
		t.Fatalf("requestdl calls=%d, want 1", got)
	}

	unblock()
	select {
	case err := <-checkDone:
		if err != nil {
			t.Fatalf("repair check after release: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("repair CheckFile never finished after the listing was released")
	}

	// A second file of the same torrent must not be reported unavailable
	// by the snapshot the reload installed.
	dl, err = tb.GetDownloadLinkForPlayback(context.Background(), "1", &types.File{Id: "3", Link: "torbox://1/3", Name: "movie2"})
	if err != nil {
		t.Fatalf("second playback after reload: %v", err)
	}
	if dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("second playback after reload: link=%q", dl.DownloadLink)
	}
	if got := requestdlCount.Load(); got != 2 {
		t.Fatalf("requestdl calls=%d, want 2", got)
	}
}

// Inverse of TestReloadPreservesPlaybackConfirmationRecordedDuringLoad: a
// listing reload that captured a torrent as present, then stalled, must
// not overwrite a direct loss confirmed during the reload when it installs
// its snapshot. The snapshot is timestamped at capture, not install, and
// direct verdicts recorded during the reload are re-applied over it in
// both directions: opening a second file must still report unavailable
// with zero requestdl calls.
func TestReloadPreservesDirectLossRecordedDuringLoad(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }

	var requestdlCount atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/torrents/mylist":
			q := r.URL.Query()
			if q.Get("id") != "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"id": 1, "download_present": false}})
				return
			}
			switch q.Get("offset") {
			case "0", "":
				// Captured while torrent 1 was still present.
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{{"id": 1, "download_present": true}}})
			case "1":
				select {
				case entered <- struct{}{}:
				default:
				}
				// Flush headers before pausing so the request throttle
				// releases the wire for the other request.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"success":true,"data":[{"id":2,`))
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
				<-release
				_, _ = w.Write([]byte(`"download_present":true}]}`))
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{}})
			}
		case requestdlPath:
			requestdlCount.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": "https://cdn.example.test/movie"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	defer unblock() // release before Close (LIFO) so a failure path cannot wedge the server
	tb := playbackTorbox(t, server.URL, time.Hour)

	// Stale cache, so the repair check reloads, but with no fresh verdict
	// for torrent 1, so playback still confirms it directly.
	tb.downloadPresentMu.Lock()
	tb.downloadPresent = map[string]bool{"9": true}
	tb.downloadPresentLoadedAt = time.Now().Add(-downloadPresentTTL - time.Minute)
	tb.downloadPresentMu.Unlock()

	checkDone := make(chan error, 1)
	go func() {
		checkDone <- tb.CheckFile(context.Background(), "", "torbox://2/0")
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("repair listing load never reached the server")
	}

	// Playback directly confirms torrent 1 lost while the reload is stalled.
	dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"})
	if !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("playback during reload: dl=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
	}
	if dl.Filename != "movie" {
		t.Fatalf("playback during reload: Filename=%q, want movie", dl.Filename)
	}
	if got := requestdlCount.Load(); got != 0 {
		t.Fatalf("requestdl calls=%d, want 0", got)
	}

	unblock()
	select {
	case err := <-checkDone:
		if err != nil {
			t.Fatalf("repair check after release: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("repair CheckFile never finished after the listing was released")
	}

	// The installed snapshot captured torrent 1 as present, but the direct
	// loss recorded during the reload is newer: a second file must still
	// report unavailable without spending a requestdl call.
	dl, err = tb.GetDownloadLinkForPlayback(context.Background(), "1", &types.File{Id: "3", Link: "torbox://1/3", Name: "movie2"})
	if !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("second playback after reload: dl=%q err=%v, want HosterUnavailableError", dl.DownloadLink, err)
	}
	if dl.Filename != "movie2" {
		t.Fatalf("second playback after reload: Filename=%q, want movie2", dl.Filename)
	}
	if got := requestdlCount.Load(); got != 0 {
		t.Fatalf("requestdl calls=%d, want 0", got)
	}
}

// Spotter round-5 sequence: playback begins a direct lookup, a repair
// listing then installs an older present result, and playback's response
// confirms the torrent gone. Recording that loss must invalidate the older
// cached positive under the same lock, or the next CheckFile reads the
// cached positive first and reports the torrent healthy.
func TestDirectLossInvalidatesOlderCachedPositiveForRepair(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }

	var requestdlCount atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/torrents/mylist":
			q := r.URL.Query()
			if q.Get("id") != "" {
				// Direct lookup stalls after headers until released,
				// then confirms torrent 1 is gone.
				select {
				case entered <- struct{}{}:
				default:
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"success":true,"data":{"id":1,`))
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
				<-release
				_, _ = w.Write([]byte(`"download_present":false}}`))
				return
			}
			if q.Get("offset") == "2" {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []map[string]any{{"id": 1, "download_present": true}, {"id": 2, "download_present": true}}})
		case requestdlPath:
			requestdlCount.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": "https://cdn.example.test/movie"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer unblock()
	defer server.Close()
	tb := playbackTorbox(t, server.URL, time.Hour)

	// Stale cache: playback has no fresh verdict and confirms directly,
	// while the repair check below reloads the listing.
	tb.downloadPresentMu.Lock()
	tb.downloadPresent = map[string]bool{"9": true}
	tb.downloadPresentLoadedAt = time.Now().Add(-downloadPresentTTL - time.Minute)
	tb.downloadPresentMu.Unlock()

	type playResult struct {
		dl  types.DownloadLink
		err error
	}
	playDone := make(chan playResult, 1)
	go func() {
		dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"})
		playDone <- playResult{dl, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("playback direct lookup never reached the server")
	}

	// Repair listing installs the older present result while the direct
	// lookup is still in flight.
	if err := tb.CheckFile(context.Background(), "", "torbox://1/0"); err != nil {
		t.Fatalf("repair check during lookup: %v", err)
	}

	unblock()
	var result playResult
	select {
	case result = <-playDone:
	case <-time.After(10 * time.Second):
		t.Fatal("playback never finished after the lookup was released")
	}
	if !errors.Is(result.err, customerror.HosterUnavailableError) {
		t.Fatalf("playback: dl=%q err=%v, want HosterUnavailableError", result.dl.DownloadLink, result.err)
	}

	// The loss is the newest observation: the next repair check must not
	// report the torrent healthy from the older cached positive.
	if err := tb.CheckFile(context.Background(), "", "torbox://1/0"); !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("CheckFile after direct loss: err=%v, want HosterUnavailableError", err)
	}
	if got := requestdlCount.Load(); got != 0 {
		t.Fatalf("requestdl calls=%d, want 0", got)
	}
}

// A present torrent resolves through requestdl exactly once, unchanged.
func TestPlaybackResolvesPresentTorrent(t *testing.T) {
	srv := &presenceServer{present: map[int]bool{1: true}}
	tb := newPresenceTorbox(t, srv)
	seedLoadedCache(tb, map[string]bool{})
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	dl, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file)
	if err != nil {
		t.Fatalf("present torrent: %v", err)
	}
	if dl.DownloadLink != "https://cdn.example.test/movie" {
		t.Fatalf("link=%q", dl.DownloadLink)
	}
	if got := srv.requestdl.Load(); got != 1 {
		t.Fatalf("requestdl calls=%d, want 1", got)
	}
}
