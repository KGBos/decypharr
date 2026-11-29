package request

import (
	"context"
	"math/rand/v2"
	"net/http"
	"time"
)

// failureBackoff pauses one endpoint after consecutive 5xx responses. The 429
// breaker never opens on a 5xx, so without this a provider outage on that
// endpoint (for example TorBox /requestdl returning 500 DATABASE_ERROR) would
// be retried by every cold read at the general client rate. A success resets it.
type failureBackoff struct {
	match func(*http.Request) bool
	base  time.Duration
	max   time.Duration
	fails int
	until time.Time
}

// FailureBackoffBase is the first pause after one 5xx; it doubles per
// consecutive failure up to the configured maximum.
const FailureBackoffBase = time.Second

// UseFailureBackoff makes requests selected by match wait out a bounded,
// jittered exponential pause after consecutive 5xx responses. Set it once at
// provider construction before any request is served.
func (b *Throttle) UseFailureBackoff(match func(*http.Request) bool, maxPause time.Duration) {
	if maxPause < FailureBackoffBase {
		maxPause = FailureBackoffBase
	}
	b.mu.Lock()
	b.failure = &failureBackoff{match: match, base: FailureBackoffBase, max: maxPause}
	b.mu.Unlock()
}

// waitFailureBackoff blocks a matching request until the current pause ends,
// or returns the context error if the caller gives up first.
func (b *Throttle) waitFailureBackoff(ctx context.Context, req *http.Request) error {
	for {
		wait := b.failurePause(req)
		if wait <= 0 {
			return nil
		}
		if err := b.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// failurePause returns how long a matching request must still wait, or zero.
func (b *Throttle) failurePause(req *http.Request) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.failure
	if f == nil || !f.match(req) {
		return 0
	}
	return f.until.Sub(b.now())
}

// observeFailure records a matching response: 5xx extends the pause, 2xx/3xx
// clears it, anything else (4xx, transport errors) leaves it unchanged.
func (b *Throttle) observeFailure(req *http.Request, resp *http.Response) {
	if resp == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.failure
	if f == nil || !f.match(req) {
		return
	}
	switch {
	case resp.StatusCode >= 500:
		f.fails++
		ceiling := f.base
		for i := 1; i < f.fails && ceiling < f.max; i++ {
			ceiling *= 2
		}
		ceiling = min(ceiling, f.max)
		// Equal jitter: at least half the ceiling, so a pause is never zero,
		// and spread so waiting readers do not all retry at once.
		pause := ceiling/2 + time.Duration(rand.Int64N(int64(ceiling/2)+1))
		if until := b.now().Add(pause); until.After(f.until) {
			f.until = until
		}
		b.logger.Debug().Int("consecutive_5xx", f.fails).Dur("pause", pause).Msg("provider endpoint paused after 5xx")
	case resp.StatusCode >= 200 && resp.StatusCode < 400:
		f.fails = 0
		f.until = time.Time{}
	}
}
