package link

import (
	"context"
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
		}

		missing.Store(false)
		if err := read(); err != nil {
			t.Fatalf("file did not recover after the TTL: %v", err)
		}
		if err := read(); err != nil || client.requestdls != 4 {
			t.Fatalf("after recovery: err = %v, requestdls = %d; want the good link reused", err, client.requestdls)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
