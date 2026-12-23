package request

import (
	"context"
	"net/http"
	"time"
)

const (
	// DefaultLinkBudgetPerMinute is the default ceiling for a provider's
	// link-resolution endpoint (TorBox /requestdl), which tolerates far less
	// traffic than the rest of the API. zurg's published tests measured about
	// 100 calls per rolling five minutes before an account-wide 429
	// (https://notes.debridmediamanager.com/zurg/providers/torbox-limits/), and
	// linkBudgetBurst plus five minutes at this rate is 95.
	DefaultLinkBudgetPerMinute = 15.0
	// MaxLinkBudgetPerMinute keeps a typo from removing the ceiling.
	MaxLinkBudgetPerMinute = 300.0

	// linkBudgetBurst is how many calls may go out back to back after a quiet
	// spell. Background reads leave linkBudgetReserve of them untouched, so a
	// viewer pressing play never waits behind a library scan.
	linkBudgetBurst   = 20.0
	linkBudgetReserve = 10.0

	// linkBudgetPoll bounds each sleep of a waiting call, so a background read
	// that a viewer joins is promoted promptly.
	linkBudgetPoll = 250 * time.Millisecond

	// Every 429 pauses background calls for longer: 2m, 4m, 8m, then 15m. A
	// success does not reset the pause, unlike the shared breaker, which would
	// otherwise let a scan trip the same one-minute block all night. One step
	// is forgiven for each quiet hour.
	backgroundPauseBase  = 2 * time.Minute
	backgroundPauseMax   = 15 * time.Minute
	backgroundPauseDecay = time.Hour
)

type backgroundContextKey struct{}

// WithBackground marks ctx as background work: it yields to every unmarked
// call on the link budget. A nil still means always; otherwise still is asked
// on each check, so work can be promoted while it waits.
func WithBackground(ctx context.Context, still func() bool) context.Context {
	if still == nil {
		still = func() bool { return true }
	}
	return context.WithValue(ctx, backgroundContextKey{}, still)
}

// IsBackground reports whether ctx is currently background work. Unmarked
// contexts are not, so an unknown caller is never held back.
func IsBackground(ctx context.Context) bool {
	still, ok := ctx.Value(backgroundContextKey{}).(func() bool)
	return ok && still()
}

// linkBudget is guarded by Throttle.mu.
type linkBudget struct {
	match   func(*http.Request) bool
	perSec  float64
	tokens  float64
	last    time.Time
	waiting int // foreground calls waiting for a token

	strikes    int
	strikeAt   time.Time
	pauseUntil time.Time
}

// UseLinkBudget caps the requests selected by match at perMinute, serving
// background calls only from what viewers leave over. Calling it again, as a
// provider reload does, changes the rate and keeps the tokens and any pause.
func (b *Throttle) UseLinkBudget(match func(*http.Request) bool, perMinute float64) {
	if !(perMinute > 0) {
		perMinute = DefaultLinkBudgetPerMinute
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	perSec := min(perMinute, MaxLinkBudgetPerMinute) / 60
	if b.links != nil {
		b.links.refill(b.now())
		b.links.match, b.links.perSec = match, perSec
		return
	}
	b.links = &linkBudget{match: match, perSec: perSec, tokens: linkBudgetBurst, last: b.now()}
}

func (l *linkBudget) refill(now time.Time) {
	if elapsed := now.Sub(l.last); elapsed > 0 {
		l.tokens = min(linkBudgetBurst, l.tokens+elapsed.Seconds()*l.perSec)
		l.last = now
	}
}

// backgroundRefusal refuses a matching background request while background is
// paused. takeLinkToken checks it on admission, but a pause can start while the
// request waits for the wire, so the transport checks again before sending.
func (b *Throttle) backgroundRefusal(ctx context.Context, req *http.Request) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.links == nil || !b.links.match(req) || !IsBackground(ctx) {
		return nil
	}
	if pause := b.links.pauseUntil.Sub(b.now()); pause > 0 {
		return &ThrottleError{RetryAfter: pause}
	}
	return nil
}

// BackgroundPause returns how long background link calls stay paused, or zero.
func (b *Throttle) BackgroundPause() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.links == nil {
		return 0
	}
	return max(0, b.links.pauseUntil.Sub(b.now()))
}

// takeLinkToken blocks a matching request until the budget admits it. A
// background call fails fast with a ThrottleError while background is paused.
func (b *Throttle) takeLinkToken(ctx context.Context, req *http.Request) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	l := b.links
	if l == nil || !l.match(req) {
		return nil
	}
	queued := false
	defer func() {
		if queued {
			l.waiting--
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		background := IsBackground(ctx)
		now := b.now()
		if background {
			if pause := l.pauseUntil.Sub(now); pause > 0 {
				return &ThrottleError{RetryAfter: pause}
			}
		} else if !queued {
			queued = true
			l.waiting++
		}
		l.refill(now)
		need := 1.0
		if background {
			need += linkBudgetReserve
		}
		if l.tokens >= need && (!background || l.waiting == 0) {
			l.tokens--
			return nil
		}
		wait := linkBudgetPoll
		if missing := need - l.tokens; missing > 0 {
			refill := time.Duration(missing / l.perSec * float64(time.Second))
			wait = min(wait, max(refill, time.Millisecond))
		}
		b.mu.Unlock()
		err := b.sleep(ctx, wait)
		b.mu.Lock()
		if err != nil {
			return err
		}
	}
}

// observeLinkBudget lengthens the background pause after any 429 from the
// provider. Call it after Observe, so the shared deadline is already known.
func (b *Throttle) observeLinkBudget(resp *http.Response) {
	if resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	l := b.links
	if l == nil {
		return
	}
	now := b.now()
	if now.Before(l.pauseUntil) {
		// Same incident: background is already held back.
		if b.until.After(l.pauseUntil) {
			l.pauseUntil = b.until
		}
		return
	}
	if quiet := now.Sub(l.strikeAt); l.strikes > 0 && quiet >= backgroundPauseDecay {
		l.strikes = max(0, l.strikes-int(quiet/backgroundPauseDecay))
	}
	pause := backgroundPauseBase
	for i := 0; i < l.strikes && pause < backgroundPauseMax; i++ {
		pause *= 2
	}
	pause = min(pause, backgroundPauseMax)
	l.strikes = min(l.strikes+1, 4)
	l.pauseUntil = now.Add(pause)
	if b.until.After(l.pauseUntil) {
		l.pauseUntil = b.until
	}
	l.strikeAt = l.pauseUntil
	b.logger.Warn().Dur("pause", l.pauseUntil.Sub(now)).Int("strikes", l.strikes).Msg("TorBox background link requests paused")
}
