package link

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// A 404 on a fresh link must not make a good file unreadable for hours: after
// notFoundMemoTTL one fresh link is tried. A file that stays 404 costs one
// provider link request per TTL, however often it is read.
func TestRemembered404IsRetriedOncePerTTL(t *testing.T) {
	for _, cooling := range []bool{false, true} {
		t.Run(fmt.Sprintf("host cooling %v", cooling), func(t *testing.T) { testRemembered404(t, cooling) })
	}
}

func testRemembered404(t *testing.T, cooling bool) {
	// The harness server is real network I/O, which would stall the bubble's clock.
	var missing atomic.Bool
	missing.Store(true)
	service, entry, client := newLinkTestHarness(t, func() int { return http.StatusOK })
	synctest.Test(t, func(t *testing.T) {
		service.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if missing.Load() {
				w.WriteHeader(http.StatusNotFound)
			}
			resp := w.Result()
			resp.Request = r
			return resp, nil
		})}
		read := func() error {
			_, err := service.GetLink(context.Background(), entry, "movie")
			return err
		}

		for round := 1; round <= 3; round++ {
			for range 10 {
				if lerr := GetLinkError(read()); lerr == nil || !lerr.IsPermanent() || lerr.Code != "404" {
					t.Fatalf("round %d: error = %v, want a permanent 404", round, lerr)
				}
			}
			if client.requestdls != round {
				t.Fatalf("round %d: requestdls = %d, want one per TTL", round, client.requestdls)
			}
			time.Sleep(notFoundMemoTTL)
			if cooling {
				service.NoteSlowHost(CDNHost(client.dl), 1)
			}
		}

		missing.Store(false)
		if err := read(); err != nil {
			t.Fatalf("file did not recover after the TTL: %v", err)
		}
		if client.requestdls != 4 {
			t.Fatalf("recovery took %d requests in total, want one more", client.requestdls)
		}
		if err := read(); err != nil || client.requestdls != 4 {
			t.Fatalf("after recovery: err = %v, requestdls = %d; want the good link reused", err, client.requestdls)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The one replacement can be rejected for another reason than 404. The read
// must stop there, even on a cooling host, where the usual refetch deals up to
// four links.
func TestRejectedReplacementFor404StopsAfterOneRequest(t *testing.T) {
	status := http.StatusNotFound
	service, entry, client := newLinkTestHarness(t, func() int { return http.StatusOK })
	synctest.Test(t, func(t *testing.T) {
		service.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.WriteHeader(status)
			resp := w.Result()
			resp.Request = r
			return resp, nil
		})}
		if _, err := service.GetLink(t.Context(), entry, "movie"); err == nil {
			t.Fatal("GetLink() succeeded on a 404")
		}
		time.Sleep(notFoundMemoTTL)
		service.NoteSlowHost(CDNHost(client.dl), 1)

		status = http.StatusBadRequest
		_, err := service.GetLink(t.Context(), entry, "movie")
		if lerr := GetLinkError(err); lerr == nil || lerr.Code != "400" {
			t.Fatalf("GetLink() error = %v, want the 400", err)
		}
		if client.requestdls != 2 {
			t.Fatalf("requestdls = %d, want the first link and one replacement", client.requestdls)
		}
	})
}
