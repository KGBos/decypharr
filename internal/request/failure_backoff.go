package request

import (
	"context"
	"math/rand/v2"
	"net/http"
	"time"
)

// failureBackoff pauses one endpoint's requests after consecutive 5xx
// responses. The 429 breaker never opens on a 5xx, so without this a provider
// outage on that endpoint (for example TorBox /requestdl returning 500) would
// be retried by every cold read at the general client rate.
//
// The pause is keyed. A 5xx pauses only requests with the same key (for
// TorBox, the same torrent_id): a dead torrent answers 500 DATABASE_ERROR on
// every request, and that must not stall reads of healthy torrents. Only when
// FailureBackoffOutageKeys distinct keys have failed within
// FailureBackoffOutageWindow, with no success between them, does the whole
// endpoint pause, as a genuine outage. Older failures age out, so dead
// torrents met far apart never add up to an outage. A success clears its own
// key and the endpoint-wide state.
type failureBackoff struct {
	key  FailureKey
	base time.Duration
	max  time.Duration
	// perKey holds the pause for each key that has failed since its last
	// success.
	perKey map[string]*failureState
	// failedKeys holds the latest failure time of distinct keys that failed
	// within the outage window and since the last success on any key; it
	// decides whether the endpoint is in an outage.
	failedKeys map[string]time.Time
	// endpoint is the endpoint-wide pause, which grows only while an outage
	// is declared and resets once the outage evidence ages out.
	endpoint failureState
}

type failureState struct {
	fails int
	until time.Time
}

// FailureKey selects the requests a failure backoff applies to and returns the
// key that scopes their pause. ok=false leaves the request untouched.
type FailureKey func(*http.Request) (key string, ok bool)

// FailureBackoffBase is the first pause after one 5xx; it doubles per
// consecutive failure up to the configured maximum.
const FailureBackoffBase = time.Second

// FailureBackoffOutageKeys is how many distinct keys must fail within
// FailureBackoffOutageWindow, with no success between them, before the whole
// endpoint pauses.
const FailureBackoffOutageKeys = 4

// FailureBackoffOutageWindow is how long a key's failure counts as evidence of
// an endpoint outage. Readers in a real outage fail on many torrents at once;
// dead torrents met minutes apart are not an outage.
const FailureBackoffOutageWindow = time.Minute

// failureBackoffMaxKeys bounds per-key state; expired entries are pruned when
// it is exceeded.
const failureBackoffMaxKeys = 4096

// UseFailureBackoff makes requests selected by key wait out a bounded,
// jittered exponential pause after consecutive 5xx responses on the same key,
// and pauses every selected request during an outage across many keys. Set it
// once at provider construction before any request is served.
func (b *Throttle) UseFailureBackoff(key FailureKey, maxPause time.Duration) {
	if maxPause < FailureBackoffBase {
		maxPause = FailureBackoffBase
	}
	b.mu.Lock()
	b.failure = &failureBackoff{
		key:        key,
		base:       FailureBackoffBase,
		max:        maxPause,
		perKey:     map[string]*failureState{},
		failedKeys: map[string]time.Time{},
	}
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
	if f == nil {
		return 0
	}
	key, ok := f.key(req)
	if !ok {
		return 0
	}
	until := f.endpoint.until
	if s := f.perKey[key]; s != nil && s.until.After(until) {
		until = s.until
	}
	return until.Sub(b.now())
}

// observeFailure records a matching response: 5xx extends that key's pause
// (and the endpoint's during an outage), 2xx/3xx clears the key and the
// outage, anything else (4xx, transport errors) leaves the state unchanged.
func (b *Throttle) observeFailure(req *http.Request, resp *http.Response) {
	if resp == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.failure
	if f == nil {
		return
	}
	key, ok := f.key(req)
	if !ok {
		return
	}
	now := b.now()
	switch {
	case resp.StatusCode >= 500:
		s := f.perKey[key]
		if s == nil {
			if len(f.perKey) >= failureBackoffMaxKeys {
				f.prune(now)
			}
			s = &failureState{}
			f.perKey[key] = s
		}
		pause := f.extend(s, now)
		outage := f.recordOutageEvidence(key, now)
		ev := b.logger.Debug().Str("key", key).Int("consecutive_5xx", s.fails).Dur("pause", pause)
		if outage {
			endpointPause := f.extend(&f.endpoint, now)
			ev = ev.Int("failing_keys", len(f.failedKeys)).Dur("endpoint_pause", endpointPause)
		}
		ev.Msg("provider request paused after 5xx")
	case resp.StatusCode >= 200 && resp.StatusCode < 400:
		delete(f.perKey, key)
		clear(f.failedKeys)
		f.endpoint = failureState{}
	}
}

// recordOutageEvidence notes key's failure at now, drops evidence that has
// been idle for the outage window, and reports whether enough distinct keys
// failed recently to call it an outage. Evidence ages from its failure or from
// the end of the endpoint pause, whichever is later: a declared outage holds
// every request, so nothing can fail while it lasts. Once the evidence ages
// out the endpoint pause and its escalation reset, so a later lone failure
// cannot restart a long shared pause.
func (f *failureBackoff) recordOutageEvidence(key string, now time.Time) bool {
	for k, at := range f.failedKeys {
		if f.endpoint.until.After(at) {
			at = f.endpoint.until
		}
		if now.Sub(at) >= FailureBackoffOutageWindow {
			delete(f.failedKeys, k)
		}
	}
	if _, seen := f.failedKeys[key]; !seen && len(f.failedKeys) >= FailureBackoffOutageKeys {
		// Only the threshold matters, so keep the set small: replace the
		// oldest evidence.
		var oldest string
		var oldestAt time.Time
		for k, at := range f.failedKeys {
			if oldestAt.IsZero() || at.Before(oldestAt) {
				oldest, oldestAt = k, at
			}
		}
		delete(f.failedKeys, oldest)
	}
	f.failedKeys[key] = now
	if len(f.failedKeys) < FailureBackoffOutageKeys {
		f.endpoint = failureState{}
		return false
	}
	return true
}

// extend counts one more failure on s and pushes its pause out, returning the
// pause chosen.
func (f *failureBackoff) extend(s *failureState, now time.Time) time.Duration {
	s.fails++
	ceiling := f.base
	for i := 1; i < s.fails && ceiling < f.max; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, f.max)
	// Equal jitter: at least half the ceiling, so a pause is never zero, and
	// spread so waiting readers do not all retry at once.
	pause := ceiling/2 + time.Duration(rand.Int64N(int64(ceiling/2)+1))
	if until := now.Add(pause); until.After(s.until) {
		s.until = until
	}
	return pause
}

// prune drops per-key state whose pause has ended. A key that fails again
// starts from the first pause, which is the bounded cost of the cap.
func (f *failureBackoff) prune(now time.Time) {
	for k, s := range f.perKey {
		if !s.until.After(now) {
			delete(f.perKey, k)
		}
	}
}
