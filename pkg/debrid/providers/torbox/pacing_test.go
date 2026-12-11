package torbox

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"golang.org/x/time/rate"
)

// Distinct uncached grabs are paced to stay under TorBox's 60/hour uncached
// quota; cached-only creates are checked first and never wait for that token.
func TestUncachedCreatesArePacedCachedCreatesAreNot(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var creates atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/torrents/checkcached":
			hash := r.URL.Query().Get("hash")
			if strings.HasPrefix(hash, "bb") {
				_, _ = fmt.Fprintf(w, `{"success":true,"data":{%q:{"hash":%q,"size":100}}}`, hash, hash)
			} else {
				_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
			}
		case "/api/torrents/createtorrent":
			creates.Add(1)
			hash := strings.TrimPrefix(r.FormValue("magnet"), "magnet:?xt=urn:btih:")
			_, _ = fmt.Fprintf(w, `{"success":true,"data":{"torrent_id":41,"hash":%q}}`, hash)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	tb := testTorbox(server.URL)
	tb.uncachedLimiter = rate.NewLimiter(rate.Limit(1.0/3600), 1)
	torrent := func(hash string, uncached bool) *types.Torrent {
		return &types.Torrent{InfoHash: hash, DownloadUncached: uncached, Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:" + hash}}
	}

	if _, err := tb.SubmitMagnet(torrent("aa01", true)); err != nil {
		t.Fatalf("first uncached create: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := tb.executeSubmission(ctx, torrent("aa02", true), "aa02"); err == nil {
		t.Fatal("second uncached create within the hour was not paced")
	}
	if creates.Load() != 1 {
		t.Fatalf("creates=%d after a paced uncached create, want 1", creates.Load())
	}
	for _, hash := range []string{"bb01", "bb02", "bb03"} {
		start := time.Now()
		if _, err := tb.SubmitMagnet(torrent(hash, false)); err != nil {
			t.Fatalf("cached create %s: %v", hash, err)
		}
		if waited := time.Since(start); waited > time.Second {
			t.Fatalf("cached create %s waited %s for the uncached quota", hash, waited)
		}
	}
	if creates.Load() != 4 {
		t.Fatalf("creates=%d, want 1 uncached + 3 cached", creates.Load())
	}
}

// Cache state decides the bucket, not the Arr flag: a cached hit on an
// uncached-allowed request creates through the cached class and does not
// spend the hourly uncached quota, a miss on such a request does, and a miss
// on a cached-only request rejects without a create. A negative-cache entry
// resolves as a miss without a wire check.
func TestSubmitClassificationByCacheStateNotArrFlag(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	var mu sync.Mutex
	checks := map[string]int{}
	creates := map[string]string{} // hash -> add_only_if_cached form value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/torrents/checkcached":
			hash := r.URL.Query().Get("hash")
			mu.Lock()
			checks[hash]++
			mu.Unlock()
			if hash == "hit01" {
				_, _ = fmt.Fprintf(w, `{"success":true,"data":{%q:{"hash":%q,"size":100}}}`, hash, hash)
			} else {
				_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
			}
		case "/api/torrents/createtorrent":
			hash := strings.TrimPrefix(r.FormValue("magnet"), "magnet:?xt=urn:btih:")
			mu.Lock()
			creates[hash] = r.FormValue("add_only_if_cached")
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"success":true,"data":{"torrent_id":41,"hash":%q}}`, hash)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	tb := testTorbox(server.URL)
	tb.uncachedLimiter = rate.NewLimiter(rate.Limit(1.0/3600), 1) // a single token for the hour
	torrent := func(hash string, uncached bool) *types.Torrent {
		return &types.Torrent{InfoHash: hash, DownloadUncached: uncached, Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:" + hash}}
	}
	call := func(hash string, uncached bool, timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := tb.executeSubmission(ctx, torrent(hash, uncached), hash)
		return err
	}

	// Cached hit, uncached allowed: cached class, quota token untouched.
	if err := call("hit01", true, 5*time.Second); err != nil {
		t.Fatalf("cached hit on uncached-allowed request: %v", err)
	}
	// Miss, uncached allowed: succeeds on the still-available token...
	if err := call("miss01", true, 5*time.Second); err != nil {
		t.Fatalf("cache miss on uncached-allowed request with token available: %v", err)
	}
	// ...so the next miss is paced and makes no create call.
	if err := call("miss02", true, 100*time.Millisecond); err == nil || !strings.Contains(err.Error(), "uncached create paced") {
		t.Fatalf("second cache miss error = %v, want uncached pacing", err)
	}
	// Miss, cached-only: rejected as not cached, no create.
	if err := call("miss03", false, 5*time.Second); err == nil || err.Error() != "DOWNLOAD_NOT_CACHED" {
		t.Fatalf("cache miss on cached-only request error = %v, want DOWNLOAD_NOT_CACHED", err)
	}
	// A negative-cache entry resolves as a miss with no wire check: with the
	// quota already spent, an uncached-allowed request is paced instead.
	tb.getNegativeCache().Put("neg01", "DOWNLOAD_NOT_CACHED", 0)
	if err := call("neg01", true, 100*time.Millisecond); err == nil || !strings.Contains(err.Error(), "uncached create paced") {
		t.Fatalf("negative-cached uncached-allowed request error = %v, want uncached pacing", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if got := creates["hit01"]; got != "true" {
		t.Fatalf("cached hit create add_only_if_cached = %q, want true", got)
	}
	if got, ok := creates["miss01"]; !ok || got != "" {
		t.Fatalf("uncached miss create add_only_if_cached = %q (present=%v), want absent", got, ok)
	}
	for _, hash := range []string{"miss02", "miss03", "neg01"} {
		if _, created := creates[hash]; created {
			t.Fatalf("%s created a torrent, want no create", hash)
		}
	}
	if checks["neg01"] != 0 {
		t.Fatalf("checkcached called %d times for negative-cached neg01, want 0", checks["neg01"])
	}
	if len(creates) != 2 {
		t.Fatalf("creates = %v, want exactly hit01 and miss01", creates)
	}
}

// If TorBox rejects a cached-only create as DOWNLOAD_NOT_CACHED even
// though the pre-check just reported a hit (availability changed between
// the two calls), an uncached-allowed submission retries once through the
// uncached quota without the cached-only flag. A cached-only submission
// gets no retry. TorBox documents this result as a non-2xx (404) error
// envelope, so the 404 variants prove the non-2xx form decoder feeds the
// same gating as the HTTP 200 envelope.
func TestCachedCreateRaceFallsBackToUncachedWhenAllowed(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	for _, tc := range []struct {
		name             string
		downloadUncached bool
		wantCreates      int
		wantErr          string
		cachedStatus     int
	}{
		{name: "uncached allowed retries once without the cached flag", downloadUncached: true, wantCreates: 2},
		{name: "uncached allowed retries once on documented 404 envelope", downloadUncached: true, wantCreates: 2, cachedStatus: http.StatusNotFound},
		{name: "cached only does not retry", downloadUncached: false, wantCreates: 1, wantErr: "DOWNLOAD_NOT_CACHED"},
		{name: "cached only does not retry on documented 404 envelope", downloadUncached: false, wantCreates: 1, wantErr: "DOWNLOAD_NOT_CACHED", cachedStatus: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var forms []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/torrents/checkcached":
					hash := r.URL.Query().Get("hash")
					if hash == "race01" {
						_, _ = fmt.Fprintf(w, `{"success":true,"data":{%q:{"hash":%q,"size":100}}}`, hash, hash)
					} else {
						_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
					}
				case "/api/torrents/createtorrent":
					mu.Lock()
					forms = append(forms, r.FormValue("add_only_if_cached"))
					mu.Unlock()
					if r.FormValue("add_only_if_cached") == "true" {
						if tc.cachedStatus != 0 {
							w.WriteHeader(tc.cachedStatus)
						}
						_, _ = fmt.Fprint(w, `{"success":false,"error":"DOWNLOAD_NOT_CACHED","data":null}`)
						return
					}
					_, _ = fmt.Fprint(w, `{"success":true,"data":{"torrent_id":41,"hash":"race01"}}`)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
			}))
			defer server.Close()

			tb := testTorbox(server.URL)
			tb.uncachedLimiter = rate.NewLimiter(rate.Limit(1.0/3600), 1)
			torrent := &types.Torrent{InfoHash: "race01", DownloadUncached: tc.downloadUncached, Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:race01"}}
			got, err := tb.SubmitMagnet(torrent)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("SubmitMagnet() error = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil || got == nil || got.Id != "41" {
				t.Fatalf("SubmitMagnet() = %#v, %v; want torrent 41 via the uncached fallback", got, err)
			}

			mu.Lock()
			if len(forms) != tc.wantCreates {
				t.Fatalf("create calls = %v, want %d calls", forms, tc.wantCreates)
			}
			if tc.downloadUncached && (forms[0] != "true" || forms[1] != "") {
				t.Fatalf("create flags = %v, want [true \"\"] (cached attempt, then uncached retry)", forms)
			}
			mu.Unlock()

			if tc.downloadUncached {
				// The fallback spent the single quota token: a following
				// true miss is paced and makes no create call.
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				miss := &types.Torrent{InfoHash: "race02", DownloadUncached: true, Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:race02"}}
				if _, err := tb.executeSubmission(ctx, miss, "race02"); err == nil || !strings.Contains(err.Error(), "uncached create paced") {
					t.Fatalf("miss after fallback error = %v, want uncached pacing", err)
				}
				if len(forms) != tc.wantCreates {
					t.Fatalf("paced miss created a torrent: flags = %v", forms)
				}
			}
		})
	}
}

func TestUncachedCreateRateConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  float64
	}{
		{"", DefaultUncachedCreatesPerHour},
		{"30/hour", 30},
		{"1/minute", 60},
		{"120/hour", 60},
		{"bogus", DefaultUncachedCreatesPerHour},
	} {
		if got := uncachedCreatesPerHour(config.Debrid{TorboxUncachedCreateRate: tc.value}, zerolog.Nop()); got != tc.want {
			t.Errorf("torbox_uncached_create_rate=%q: %v per hour, want %v", tc.value, got, tc.want)
		}
	}
}

// Repeated /requestdl 5xx (TorBox 500 DATABASE_ERROR) must not let every cold
// read call the endpoint again at the general client rate: successive
// resolutions wait out a growing pause, and a caller that cannot wait makes no
// wire call at all.
func TestRequestdlOutageBacksOffSuccessiveResolutions(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, `{"success":false,"error":"DATABASE_ERROR"}`)
	}))
	defer server.Close()
	tb := playbackTorbox(t, server.URL, time.Hour)
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}

	if _, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file); err == nil {
		t.Fatal("first resolution succeeded against a 500")
	}
	start := time.Now()
	if _, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", file); err == nil {
		t.Fatal("second resolution succeeded against a 500")
	}
	if waited := time.Since(start); waited < 400*time.Millisecond {
		t.Fatalf("second resolution waited only %s after a 500", waited)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := tb.GetDownloadLinkForPlayback(ctx, "1", file); err == nil {
		t.Fatal("impatient resolution succeeded during the pause")
	}
	if calls.Load() != 2 {
		t.Fatalf("requestdl wire calls=%d, want 2 (the paused call makes none)", calls.Load())
	}
}

// A dead torrent's repeated 500 DATABASE_ERROR must not delay /requestdl for a
// healthy torrent (KGBos/liteflix#1091: one dead torrent stalled every read).
func TestRequestdlDeadTorrentDoesNotDelayHealthyTorrent(t *testing.T) {
	var deadCalls, healthyCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("torrent_id") == "1" {
			deadCalls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = fmt.Fprint(w, `{"success":false,"error":"DATABASE_ERROR"}`)
			return
		}
		healthyCalls.Add(1)
		_, _ = fmt.Fprint(w, `{"success":true,"data":"https://cdn.example.test/healthy"}`)
	}))
	defer server.Close()
	tb := playbackTorbox(t, server.URL, time.Hour)
	dead := &types.File{Id: "2", Link: "torbox://1/2", Name: "dead"}
	healthy := &types.File{Id: "3", Link: "torbox://7/3", Name: "healthy"}

	for range 2 {
		if _, err := tb.GetDownloadLinkForPlayback(context.Background(), "1", dead); err == nil {
			t.Fatal("dead torrent resolved against a 500")
		}
	}
	start := time.Now()
	if _, err := tb.GetDownloadLinkForPlayback(context.Background(), "7", healthy); err != nil {
		t.Fatalf("healthy torrent: %v", err)
	}
	if waited := time.Since(start); waited > 200*time.Millisecond {
		t.Fatalf("healthy torrent waited %s behind a dead torrent", waited)
	}
	if deadCalls.Load() != 2 || healthyCalls.Load() != 1 {
		t.Fatalf("wire calls dead=%d healthy=%d, want 2 and 1", deadCalls.Load(), healthyCalls.Load())
	}
}

// A /requestdl failure names its torrent in the log, so an operator or the
// LiteFlix torbox-429-watchdog can tell one dead torrent failing repeatedly
// from many torrents failing at once. The token never appears.
func TestRequestdlFailureLogsTorrentID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, `{"success":false,"error":"DATABASE_ERROR"}`)
	}))
	defer server.Close()
	tb := playbackTorbox(t, server.URL, time.Hour)
	var buf bytes.Buffer
	tb.logger = zerolog.New(&buf)
	file := &types.File{Id: "2", Link: "torbox://41/2", Name: "dead"}

	if _, err := tb.GetDownloadLinkForPlayback(context.Background(), "41", file); err == nil {
		t.Fatal("dead torrent resolved against a 500")
	}
	got := buf.String()
	for _, want := range []string{`"message":"TorBox requestdl failed"`, `"http_status":500`, `"provider_error_code":"DATABASE_ERROR"`, `"torrent_id":"41"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("log %q missing %s", got, want)
		}
	}
	if strings.Contains(got, "token") {
		t.Fatalf("log %q mentions the token", got)
	}
}
