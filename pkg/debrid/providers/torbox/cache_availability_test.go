package torbox

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func TestFailedAvailabilityNeverCachesMissOrFallsBack(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	{
		for _, tc := range []struct {
			name   string
			status int
			body   string
		}{
			{"http failure", 502, `{"success":false,"error":"DOWNLOAD_NOT_CACHED","data":null}`},
			{"provider failure", 200, `{"success":false,"error":"DOWNLOAD_NOT_CACHED","data":{}}`},
			{"invalid response", 200, `not json`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.WriteHeader(tc.status)
					fmt.Fprint(w, tc.body)
				}))
				defer server.Close()
				tb := testTorbox(server.URL)
				for range 2 {
					result, err := tb.IsAvailable([]string{"AbC"})
					if err == nil {
						t.Fatal("failed check reported success")
					}
					if _, ok := result["AbC"]; ok {
						t.Fatal("failed check reported an unavailable verdict")
					}
					if _, ok := tb.getNegativeCache().Get("abc"); ok {
						t.Fatal("failed check populated negative cache")
					}
				}
				if got := calls.Load(); got != 2 {
					t.Fatalf("wire calls=%d; want two attempts without fallback", got)
				}
			})
		}
	}
}

// TorBox answers a real all-miss check with data:null. Treating that shape as a
// provider failure regressed the master behavior and suppressed the negative
// cache entry that makes the next attempt free.
func TestNullAvailabilityIsDefinitiveMiss(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"success":true,"data":null}`)
	}))
	defer server.Close()
	tb := testTorbox(server.URL)
	for range 2 {
		result, err := tb.IsAvailable([]string{"AbC"})
		if err != nil {
			t.Fatalf("null data must be a miss, got %v", err)
		}
		if result["AbC"] {
			t.Fatal("null data reported cached")
		}
	}
	if _, ok := tb.getNegativeCache().Get("abc"); !ok {
		t.Fatal("null miss did not populate the negative cache")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("wire calls=%d; want one after the negative cache entry", got)
	}
}

func TestFailedSubmissionPreflightNeverCachesMiss(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	for _, body := range []string{`{"success":false,"error":"DOWNLOAD_NOT_CACHED","data":null}`} {
		t.Run(body, func(t *testing.T) {
			var checks, creates atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/torrents/createtorrent" {
					creates.Add(1)
					t.Error("create after failed preflight")
				}
				checks.Add(1)
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			tb := testTorbox(server.URL)
			for range 2 {
				_, err := tb.SubmitMagnet(&types.Torrent{InfoHash: "AbC", Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:AbC"}})
				if err == nil || errors.Is(err, customerror.TorrentNotCachedError) {
					t.Fatalf("failure misclassified as miss: %v", err)
				}
				if _, ok := tb.getNegativeCache().Get("abc"); ok {
					t.Fatal("failed preflight populated negative cache")
				}
			}
			if checks.Load() != 2 || creates.Load() != 0 {
				t.Fatalf("checks/creates=%d/%d", checks.Load(), creates.Load())
			}
		})
	}
}
