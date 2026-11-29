package request

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// fakeClock lets the backoff tests observe each pause without sleeping.
type fakeClock struct {
	now    time.Time
	slept  []time.Duration
	cancel bool
}

func (c *fakeClock) install(b *Throttle) {
	b.now = func() time.Time { return c.now }
	b.sleep = func(ctx context.Context, d time.Duration) error {
		c.slept = append(c.slept, d)
		c.now = c.now.Add(d)
		return nil
	}
}

func TestFailureBackoffPausesOnlyMatchingEndpointAfter5xx(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	var fail atomic.Bool
	fail.Store(true)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if fail.Load() && strings.HasPrefix(r.URL.Path, "/requestdl") {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	b := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	clock := &fakeClock{now: time.Unix(1_000_000, 0)}
	clock.install(b)
	b.UseFailureBackoff(func(r *http.Request) bool { return r.URL.Path == "/requestdl" }, 4*time.Second)
	c := New(WithThrottle(b), WithMaxRetries(0))
	get := func(path string) int {
		t.Helper()
		// The client turns a 5xx into an error once retries are exhausted.
		resp, err := c.Get(server.URL + path)
		if err != nil {
			return http.StatusInternalServerError
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	// Successive failures: no pause before the first, then a pause whose
	// floor (half the ceiling) doubles per failure, capped at the maximum.
	floors := []time.Duration{0, 500 * time.Millisecond, time.Second, 2 * time.Second, 2 * time.Second}
	for i, floor := range floors {
		before := len(clock.slept)
		if got := get("/requestdl"); got != http.StatusInternalServerError {
			t.Fatalf("call %d status=%d", i, got)
		}
		var waited time.Duration
		for _, d := range clock.slept[before:] {
			waited += d
		}
		if waited < floor || waited > 2*floor {
			t.Fatalf("call %d waited %s, want between %s and %s", i, waited, floor, 2*floor)
		}
	}

	// Other endpoints and the 429 gate are untouched by the 5xx pause.
	before := len(clock.slept)
	if got := get("/api/torrents/mylist"); got != http.StatusOK || len(clock.slept) != before {
		t.Fatalf("unrelated call status=%d slept=%v", got, clock.slept[before:])
	}
	if b.Remaining() != 0 {
		t.Fatalf("5xx opened the 429 breaker: %s", b.Remaining())
	}

	// A success clears the pause and the failure count.
	fail.Store(false)
	get("/requestdl")
	before = len(clock.slept)
	if got := get("/requestdl"); got != http.StatusOK || len(clock.slept) != before {
		t.Fatalf("after success status=%d slept=%v", got, clock.slept[before:])
	}
	if calls.Load() != int64(len(floors))+3 {
		t.Fatalf("wire calls=%d", calls.Load())
	}
}

func TestFailureBackoffGivesUpWithCallerContext(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	b := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	b.UseFailureBackoff(func(*http.Request) bool { return true }, time.Minute)
	c := New(WithThrottle(b), WithMaxRetries(0))
	// Three failures push the pause well past the caller's deadline below.
	for range 3 {
		if resp, err := c.Get(server.URL); err == nil {
			resp.Body.Close()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	start := time.Now()
	resp, err := c.Do(req)
	if err == nil {
		resp.Body.Close()
		t.Fatal("paused request reached the provider")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("caller waited %s past its deadline", elapsed)
	}
	if calls.Load() != 3 {
		t.Fatalf("wire calls=%d, want the paused call to make none", calls.Load())
	}
}

// A request already queued for the wire when another request's 5xx starts the
// pause must still honor that pause instead of sending as soon as the lock is
// free (review on #30).
func TestFailureBackoffHoldsRequestQueuedWhen5xxArrives(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	b := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	clock := &fakeClock{now: time.Unix(1_000_000, 0)}
	clock.install(b)
	prechecked := make(chan struct{})
	var once sync.Once
	b.UseFailureBackoff(func(*http.Request) bool {
		once.Do(func() { close(prechecked) })
		return true
	}, time.Minute)
	c := New(WithThrottle(b), WithMaxRetries(0))

	// Stand in for request A on the wire: hold the wire lock, let B pass the
	// pre-lock backoff check (no pause yet), then record A's 500 and release.
	b.wireMu.Lock()
	done := make(chan error, 1)
	go func() {
		resp, err := c.Get(server.URL)
		if err == nil {
			resp.Body.Close()
		}
		done <- err
	}()
	<-prechecked
	b.observeFailure(httptest.NewRequest(http.MethodGet, server.URL, nil), &http.Response{StatusCode: http.StatusInternalServerError})
	b.wireMu.Unlock()

	if err := <-done; err != nil {
		t.Fatalf("queued request: %v", err)
	}
	var waited time.Duration
	for _, d := range clock.slept {
		waited += d
	}
	if waited < 500*time.Millisecond {
		t.Fatalf("queued request waited %s; it sent without honoring the pause", waited)
	}
	if calls.Load() != 1 {
		t.Fatalf("wire calls=%d, want 1", calls.Load())
	}
}
