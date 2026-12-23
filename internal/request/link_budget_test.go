package request

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func newLinkBudgetTest(status *int) (*Throttle, *fakeClock, func(context.Context, string) error) {
	b := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	clock := &fakeClock{now: time.Unix(1_000_000, 0)}
	clock.install(b)
	b.UseLinkBudget(func(r *http.Request) bool { return r.URL.Path == "/requestdl" }, 60)
	rt := &throttleTransport{throttle: b, next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: *status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	return b, clock, func(ctx context.Context, path string) error {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://torbox.test"+path, nil)
		_, err := rt.RoundTrip(req)
		return err
	}
}

func TestLinkBudgetCapsOnlyMatchingRequests(t *testing.T) {
	status := http.StatusOK
	_, clock, call := newLinkBudgetTest(&status)
	start := clock.now
	for range 100 {
		if err := call(context.Background(), "/mylist"); err != nil {
			t.Fatal(err)
		}
	}
	if waited := clock.now.Sub(start); waited != 0 {
		t.Fatalf("unmatched requests waited %s", waited)
	}
	for range 80 {
		if err := call(context.Background(), "/requestdl"); err != nil {
			t.Fatal(err)
		}
	}
	// 20 burst tokens, then one a second.
	if waited := clock.now.Sub(start); waited < 59*time.Second || waited > 62*time.Second {
		t.Fatalf("80 link requests took %s, want about 60s", waited)
	}
}

func TestLinkBudgetReservesTokensForViewers(t *testing.T) {
	status := http.StatusOK
	_, clock, call := newLinkBudgetTest(&status)
	background := WithBackground(context.Background(), nil)
	for range 40 {
		if err := call(background, "/requestdl"); err != nil {
			t.Fatal(err)
		}
	}
	before := clock.now
	for range 10 {
		if err := call(context.Background(), "/requestdl"); err != nil {
			t.Fatal(err)
		}
	}
	if waited := clock.now.Sub(before); waited != 0 {
		t.Fatalf("viewer waited %s behind a scan", waited)
	}
}

func TestBackgroundPauseGrowsDespiteSuccesses(t *testing.T) {
	status := http.StatusOK
	b, clock, call := newLinkBudgetTest(&status)
	background := WithBackground(context.Background(), nil)
	for i, want := range []time.Duration{2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 15 * time.Minute, 15 * time.Minute} {
		status = http.StatusTooManyRequests
		_ = call(background, "/requestdl")
		if got := b.BackgroundPause(); got != want {
			t.Fatalf("pause %d = %s, want %s", i, got, want)
		}
		status = http.StatusOK
		clock.now = clock.now.Add(want / 2)
		if BackpressureError(call(background, "/requestdl")) == nil {
			t.Fatal("background request admitted during its pause")
		}
		// The shared gate has cleared, so a viewer is served, and that success
		// must not shorten the background pause.
		if err := call(context.Background(), "/requestdl"); err != nil {
			t.Fatalf("viewer refused during background pause: %v", err)
		}
		if got := b.BackgroundPause(); got != want/2 {
			t.Fatalf("viewer success changed the pause to %s", got)
		}
		clock.now = clock.now.Add(want / 2)
	}
	clock.now = clock.now.Add(5 * time.Hour)
	status = http.StatusTooManyRequests
	_ = call(background, "/requestdl")
	if got := b.BackgroundPause(); got != 2*time.Minute {
		t.Fatalf("pause after quiet hours = %s, want 2m", got)
	}
}

func TestWaitingBackgroundCallIsPromoted(t *testing.T) {
	status := http.StatusOK
	b, _, call := newLinkBudgetTest(&status)
	b.links.tokens = 2 // enough for a viewer, inside the reserve
	background := true
	b.sleep = func(context.Context, time.Duration) error { background = false; return nil }
	ctx := WithBackground(context.Background(), func() bool { return background })
	if err := call(ctx, "/requestdl"); err != nil {
		t.Fatal(err)
	}
	if b.links.tokens != 1 || b.links.waiting != 0 {
		t.Fatalf("tokens=%v waiting=%d", b.links.tokens, b.links.waiting)
	}
}

// The default must stay under 100 calls in any five minutes, burst included.
func TestDefaultLinkBudgetStaysUnderMeasuredLimit(t *testing.T) {
	if most := linkBudgetBurst + 5*DefaultLinkBudgetPerMinute; most >= 100 {
		t.Fatalf("default allows %v calls in five minutes, want under 100", most)
	}
}
