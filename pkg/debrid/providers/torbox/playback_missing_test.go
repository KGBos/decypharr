package torbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
		data := []map[string]any{}
		for id, present := range s.present {
			data = append(data, map[string]any{"id": id, "download_present": present})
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
