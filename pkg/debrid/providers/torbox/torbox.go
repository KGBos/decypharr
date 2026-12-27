package torbox

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	stdjson "encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	json "github.com/bytedance/sonic"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/version"
	"go.uber.org/ratelimit"
	"golang.org/x/time/rate"
)

var planSlots = map[string]int{
	"essential": 3,
	"standard":  5,
	"pro":       10,
}

// A manager reload may construct a second TorBox client while old workers are
// still alive. Keep their gate shared for the process
// lifetime so a new client cannot forget an active provider ban.
var sharedThrottle = struct {
	sync.Mutex
	byProvider map[throttleKey]*request.Throttle
}{byProvider: make(map[throttleKey]*request.Throttle)}

var sharedNegativeCache = struct {
	sync.Mutex
	byProvider map[throttleKey]*NegativeCache
}{byProvider: make(map[throttleKey]*NegativeCache)}

// TorBox allows 60 uncached torrent creates per hour per key, separately from
// its 300/minute API limit. Shared per key like the gate, so a reload or a
// second client cannot reset the pacing.
var sharedUncachedLimiter = struct {
	sync.Mutex
	byProvider map[throttleKey]*rate.Limiter
}{byProvider: make(map[throttleKey]*rate.Limiter)}

// DefaultUncachedCreatesPerHour stays under TorBox's 60/hour quota so a burst
// of distinct uncached grabs cannot trip the gate that also serves playback.
const DefaultUncachedCreatesPerHour = 45.0

type throttleKey struct {
	configPath string
	apiKeyHash [sha256.Size]byte
}

type Torbox struct {
	Host                  string `json:"host"`
	APIKey                string
	accountsManager       *account.Manager
	autoExpiresLinksAfter time.Duration
	client                *request.Client
	submitClient          *request.Client
	throttle              *request.Throttle
	negativeCache         *NegativeCache
	uncachedLimiter       *rate.Limiter
	logger                zerolog.Logger
	Profile               *types.Profile
	config                config.Debrid
	// downloadPresent is the repair probe's view of the account listing,
	// keyed by TorBox torrent ID. downloadPresentMu guards every field below
	// and is only ever held for in-memory state access, never across HTTP
	// I/O: playback reads the cache under it and must not stall behind a
	// repair probe's listing load or presence confirmation.
	// downloadPresentRefreshMu serializes listing reloads; playback never
	// takes it.
	downloadPresentMu        sync.Mutex
	downloadPresentRefreshMu sync.Mutex
	downloadPresent          map[string]bool
	downloadPresentLoadedAt  time.Time
	downloadPresentFailedAt  time.Time
	downloadPresentErr       error
	// downloadMissing records when a direct lookup confirmed a torrent gone,
	// so the other files of that torrent do not repeat the lookup.
	downloadMissing map[string]time.Time
	// downloadPresentConfirmed records when a direct lookup last confirmed
	// a torrent present, so a listing reload finishing afterwards does not
	// overwrite that newer verdict with its staler snapshot.
	downloadPresentConfirmed map[string]time.Time
	// recentCreates records when TorBox accepted each torrent, by TorBox ID.
	// Entries older than createSettleTime are dropped on the next create.
	recentCreatesMu sync.Mutex
	recentCreates   map[string]time.Time
}

const (
	// createSettleTime is how long after an accepted create a lookup may
	// still answer ITEM_NOT_FOUND for a torrent that exists.
	createSettleTime = 2 * time.Minute
	// downloadPresentTTL bounds how stale the repair probe's listing may be.
	// The listing used to load once per process, so every sweep after the
	// first judged newer torrents against a snapshot that predated them.
	downloadPresentTTL = 15 * time.Minute
	// downloadPresentRetryWait spaces listing reloads after a failed load,
	// measured from when that load finished, so a sweep over many files
	// cannot page through the whole account once per file while TorBox fails.
	downloadPresentRetryWait = time.Minute
	// downloadMissingTTL bounds how long a confirmed-missing torrent is
	// reported without a fresh lookup, so a recovered torrent is seen again.
	downloadMissingTTL = 15 * time.Minute
)

// presenceRecord is the part of a TorBox torrent record the repair probe
// trusts. Pointers tell an omitted or null field apart from a false one.
type presenceRecord struct {
	Id              *int  `json:"id"`
	DownloadPresent *bool `json:"download_present"`
}

// listingPresenceResponse is one account-listing page reduced to the fields
// the presence cache keeps. Decoding the flag through presenceRecord keeps
// omitted/null distinct from an explicit false.
type listingPresenceResponse struct {
	Success bool              `json:"success"`
	Error   any               `json:"error"`
	Data    *[]presenceRecord `json:"data"`
}

// decodePresence reads a /torrents/mylist?id= response. TorBox sometimes
// returns data as a one-element array instead of an object.
func decodePresence(body []byte) (success bool, providerError any, record *presenceRecord, err error) {
	var envelope struct {
		Success bool               `json:"success"`
		Error   any                `json:"error"`
		Data    stdjson.RawMessage `json:"data"`
	}
	if err := stdjson.Unmarshal(body, &envelope); err != nil {
		return false, nil, nil, err
	}
	raw := bytes.TrimSpace(envelope.Data)
	switch {
	case len(raw) == 0 || bytes.Equal(raw, []byte("null")):
	case raw[0] == '[':
		var items []presenceRecord
		if err := stdjson.Unmarshal(raw, &items); err != nil {
			return false, nil, nil, err
		}
		if len(items) == 1 {
			record = &items[0]
		}
	default:
		record = &presenceRecord{}
		if err := stdjson.Unmarshal(raw, record); err != nil {
			return false, nil, nil, err
		}
	}
	return envelope.Success, envelope.Error, record, nil
}

// requestdlPath is the TorBox endpoint that resolves a file into a
// short-lived CDN URL. It has a much tighter practical ceiling than the rest
// of the API, so every call to it shares one provider-wide budget.
const requestdlPath = "/api/torrents/requestdl"

func New(dc config.Debrid, ratelimits map[string]ratelimit.Limiter) (*Torbox, error) {
	cfg := config.Get()
	backoffMax, cooldown, readWait, threshold, err := throttleConfig(dc)
	if err != nil {
		return nil, err
	}
	negTTL, negMax, err := negativeCacheConfig(dc)
	if err != nil {
		return nil, err
	}
	key := throttleKey{config.GetMainPath(), sha256.Sum256([]byte(dc.APIKey))}
	sharedThrottle.Lock()
	defer sharedThrottle.Unlock()
	sharedNegativeCache.Lock()
	defer sharedNegativeCache.Unlock()
	sharedUncachedLimiter.Lock()
	defer sharedUncachedLimiter.Unlock()

	headers := map[string]string{
		"Authorization": fmt.Sprintf("Bearer %s", dc.APIKey),
	}
	if dc.UserAgent != "" {
		headers["User-Agent"] = dc.UserAgent
	} else {
		headers["User-Agent"] = fmt.Sprintf("Decypharr/%s (%s; %s)", version.GetInfo(), runtime.GOOS, runtime.GOARCH)
	}
	_log := logger.New(dc.Name)
	throttle, existing := sharedThrottle.byProvider[key]
	if !existing {
		throttle = request.NewThrottle(threshold, cooldown, backoffMax, _log).WithReadWait(readWait)
		if key.configPath == "" {
			return nil, fmt.Errorf("TorBox gate requires a persistent config path")
		}
		statePath := filepath.Join(key.configPath, "torbox-gate", fmt.Sprintf("%x.json", key.apiKeyHash))
		if err := throttle.WithPersistentState(statePath); err != nil {
			return nil, fmt.Errorf("TorBox gate state unavailable: %w", err)
		}
	}

	uncachedLimiter, ok := sharedUncachedLimiter.byProvider[key]
	if !ok {
		uncachedLimiter = rate.NewLimiter(rate.Limit(uncachedCreatesPerHour(dc, _log)/3600), 1)
		sharedUncachedLimiter.byProvider[key] = uncachedLimiter
	}

	negCache, negExisting := sharedNegativeCache.byProvider[key]
	if !negExisting {
		negCache = NewNegativeCache(negTTL, negMax)
		sharedNegativeCache.byProvider[key] = negCache
	}

	// TorBox enforces a hard cap of 300 req/min per API key, applied
	// synchronously across all servers since v8.4 (Feb 2026, GAP-002).
	// Default to that limit if the user has not configured one explicitly.
	mainRL := ratelimits["main"]
	if mainRL == nil {
		mainRL = ratelimit.New(300, ratelimit.Per(time.Minute), ratelimit.WithoutSlack)
	}
	// The cap counts per key, not per workload, so list traffic and submit
	// traffic authenticated with the same key have to share one bucket. Giving
	// each its own would let a refresh sweep and an import burst together emit
	// twice the configured limit against a single key and earn the 429s the
	// limiter exists to prevent.
	submitRL := mainRL
	if !onlyUsesKey(dc.DownloadAPIKeys, dc.APIKey) {
		submitRL = ratelimits["download"]
		if submitRL == nil {
			submitRL = ratelimit.New(300, ratelimit.Per(time.Minute), ratelimit.WithoutSlack)
		}
	}

	newClient := func(rateLimiter ratelimit.Limiter) *request.Client {
		opts := []request.ClientOption{
			request.WithHeaders(headers),
			request.WithRateLimiter(rateLimiter),
			request.WithMaxRetries(cfg.Retries),
			request.WithRetryableStatus(http.StatusTooManyRequests, http.StatusBadGateway),
			request.WithRetryWait(time.Second, backoffMax),
			request.WithThrottle(throttle),
			request.WithLogger(_log),
		}
		if dc.Proxy != "" {
			opts = append(opts, request.WithProxy(dc.Proxy))
		}
		return request.New(opts...)
	}

	autoExpiresLinksAfter, err := utils.ParseDuration(dc.AutoExpireLinksAfter)
	if autoExpiresLinksAfter == 0 || err != nil {
		autoExpiresLinksAfter = 48 * time.Hour
	}

	tb := &Torbox{
		Host:                  "https://api.torbox.app/v1",
		APIKey:                dc.APIKey,
		accountsManager:       account.NewManager(dc, submitRL, _log, request.WithThrottle(throttle), request.WithRetryWait(time.Second, backoffMax)),
		config:                dc,
		autoExpiresLinksAfter: autoExpiresLinksAfter,
		client:                newClient(mainRL),
		submitClient:          newClient(submitRL),
		throttle:              throttle,
		negativeCache:         negCache,
		uncachedLimiter:       uncachedLimiter,
		logger:                _log,
	}
	isRequestdl := requestdlMatcher(func() string { return tb.Host })
	// Also on a reload, so a changed requestdl_budget takes effect.
	throttle.UseLinkBudget(func(r *http.Request) bool {
		_, ok := isRequestdl(r)
		return ok
	}, requestdlPerMinute(dc, _log))
	if !existing {
		// Consecutive /requestdl 5xx responses pause that torrent's requests,
		// and an outage across many torrents pauses the endpoint (bounded by
		// torbox_backoff_max); the 429 breaker does not open on 5xx.
		throttle.UseFailureBackoff(isRequestdl, backoffMax)
		// One ticker per provider gate, including across manager reloads.
		throttle.StartCounterLogging(context.Background(), request.CounterLogInterval)
		sharedThrottle.byProvider[key] = throttle
	}

	return tb, nil
}

// requestdlPerMinute returns the configured /requestdl ceiling, falling back to
// the default when it is unset or invalid.
func requestdlPerMinute(dc config.Debrid, log zerolog.Logger) float64 {
	if dc.RequestdlBudget == "" {
		return request.DefaultLinkBudgetPerMinute
	}
	perMinute, ok := utils.ParseRateValue(dc.RequestdlBudget)
	if !ok {
		log.Warn().Str("requestdl_budget", dc.RequestdlBudget).Float64("per_minute", request.DefaultLinkBudgetPerMinute).Msg("Invalid requestdl_budget; using the default")
		return request.DefaultLinkBudgetPerMinute
	}
	return perMinute
}

// requestdlMatcher selects this provider's /requestdl calls (same scheme and
// host, exact path) and keys their 5xx pause on torrent_id: a dead torrent
// answers 500 DATABASE_ERROR on every request, and that must not delay
// requestdl for other torrents. Host is read through a getter because tests
// repoint it.
func requestdlMatcher(host func() string) request.FailureKey {
	return func(r *http.Request) (string, bool) {
		u, err := url.Parse(host())
		if err != nil || r.URL == nil {
			return "", false
		}
		if r.URL.Scheme != u.Scheme || r.URL.Host != u.Host || r.URL.Path != strings.TrimSuffix(u.Path, "/")+requestdlPath {
			return "", false
		}
		return r.URL.Query().Get("torrent_id"), true
	}
}

// uncachedCreatesPerHour reads torbox_uncached_create_rate (for example
// "45/hour"), falling back to the default for a missing or invalid value and
// capping at TorBox's 60/hour quota.
func uncachedCreatesPerHour(dc config.Debrid, log zerolog.Logger) float64 {
	perHour := DefaultUncachedCreatesPerHour
	if dc.TorboxUncachedCreateRate != "" {
		if perMinute, ok := utils.ParseRateValue(dc.TorboxUncachedCreateRate); ok && perMinute > 0 {
			perHour = perMinute * 60
		} else {
			log.Warn().Str("torbox_uncached_create_rate", dc.TorboxUncachedCreateRate).Msg("invalid torbox_uncached_create_rate; using the default")
		}
	}
	if perHour > 60 {
		log.Warn().Float64("per_hour", perHour).Msg("torbox_uncached_create_rate capped at TorBox's 60/hour")
		perHour = 60
	}
	return perHour
}

// onlyUsesKey reports whether the download keys are just the main key, in which
// case download traffic spends the same per-key budget as everything else.
func onlyUsesKey(downloadKeys []string, apiKey string) bool {
	for _, key := range downloadKeys {
		if key != "" && key != apiKey {
			return false
		}
	}
	return true
}

// RequestThrottle exposes the same provider gate to manager GET/HEAD reads.
func (tb *Torbox) RequestThrottle() *request.Throttle { return tb.throttle }

// maxThrottleDuration bounds even malformed server advice while allowing a
// genuine multi-hour TorBox ban (observed up to >24h) to be honored.
const maxThrottleDuration = 48 * time.Hour

// Durations may be configured up to 48h so a long ban can be honored rather
// than truncated to the previous 15m ceiling. The read-wait threshold is
// bounded much lower: it is how long a read blocks, not how long a ban lasts.
func throttleConfig(dc config.Debrid) (time.Duration, time.Duration, time.Duration, int, error) {
	backoffMax, cooldown, threshold := 5*time.Minute, time.Minute, 3
	readWait := request.DefaultReadWait
	for _, item := range []struct {
		name, value string
		dest        *time.Duration
	}{
		{"torbox_backoff_max", dc.TorboxBackoffMax, &backoffMax},
		{"torbox_breaker_cooldown", dc.TorboxBreakerCooldown, &cooldown},
		{"torbox_read_wait_max", dc.TorboxReadWaitMax, &readWait},
	} {
		if item.value == "" {
			continue
		}
		d, err := time.ParseDuration(item.value)
		if err != nil || d <= 0 || d > maxThrottleDuration {
			return 0, 0, 0, 0, fmt.Errorf("%s must be a positive duration no greater than 48h", item.name)
		}
		*item.dest = d
	}
	if readWait < request.MinReadWait || readWait > request.MaxReadWait {
		return 0, 0, 0, 0, fmt.Errorf("torbox_read_wait_max must be between 1s and 5m")
	}
	if dc.TorboxBreakerThreshold != 0 {
		threshold = dc.TorboxBreakerThreshold
	}
	if threshold < 1 || threshold > 100 {
		return 0, 0, 0, 0, fmt.Errorf("torbox_breaker_threshold must be between 1 and 100")
	}
	return backoffMax, cooldown, readWait, threshold, nil
}

func negativeCacheConfig(dc config.Debrid) (time.Duration, int, error) {
	ttl := DefaultNegativeCacheTTL
	maxEntries := DefaultNegativeCacheMax
	if dc.TorboxNegativeCacheTTL != "" {
		d, err := time.ParseDuration(dc.TorboxNegativeCacheTTL)
		if err != nil || d <= 0 || d > maxNegativeCacheTTL {
			return 0, 0, fmt.Errorf("torbox_negative_cache_ttl must be a positive duration no greater than 48h")
		}
		ttl = d
	}
	if dc.TorboxNegativeCacheMax != 0 {
		if dc.TorboxNegativeCacheMax < 1 || dc.TorboxNegativeCacheMax > 1000000 {
			return 0, 0, fmt.Errorf("torbox_negative_cache_max must be between 1 and 1000000")
		}
		maxEntries = dc.TorboxNegativeCacheMax
	}
	return ttl, maxEntries, nil
}

func (tb *Torbox) getNegativeCache() *NegativeCache {
	if tb.negativeCache != nil {
		return tb.negativeCache
	}
	tb.negativeCache = NewNegativeCache(DefaultNegativeCacheTTL, DefaultNegativeCacheMax)
	return tb.negativeCache
}

func (tb *Torbox) submissionClient() *request.Client {
	if tb.submitClient != nil {
		return tb.submitClient
	}
	return tb.client
}

func (tb *Torbox) Config() config.Debrid {
	return tb.config
}

func (tb *Torbox) Logger() zerolog.Logger {
	return tb.logger
}

// doGet performs a GET request and unmarshals the response
func (tb *Torbox) doGet(endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	return tb.doGetWithClient(context.Background(), tb.client, endpoint, queryParams, result)
}

func (tb *Torbox) doGetWithClient(ctx context.Context, client *request.Client, endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	u, err := url.Parse(tb.Host + endpoint)
	if err != nil {
		return nil, err
	}

	if queryParams != nil {
		q := u.Query()
		for k, v := range queryParams {
			q.Set(k, v)
		}
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	return client.DoJSON(req, result)
}

// doPostForm performs a POST request with form data
func (tb *Torbox) doPostFormWithClient(ctx context.Context, client *request.Client, endpoint string, formData map[string]string, result any) (*http.Response, error) {
	form := url.Values{}
	for k, v := range formData {
		form.Set(k, v)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tb.Host+endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := client.Do(req)
	if resp == nil {
		return nil, err
	}
	// Exhausted retries return the final response alongside a "giving up"
	// error. Decode the provider body anyway so the caller can build its
	// detailed error (status, provider fields, attempts) instead of a
	// generic retry message. Any other error with a response is returned
	// as-is, since the response may be a partial or cancelled attempt.
	if err != nil && !strings.Contains(err.Error(), "giving up after") {
		return nil, err
	}
	defer request.DrainAndClose(resp.Body)

	if result != nil {
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if err := request.DecodeJSON(resp, result); err != nil {
				return resp, err
			}
		} else {
			// Preserve the provider error envelope without retaining unbounded bodies.
			bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			if readErr != nil {
				return resp, readErr
			}
			_ = stdjson.Unmarshal(bodyBytes, result)
		}
	}

	return resp, nil
}

// doPostJSON performs a POST request with a JSON body.
func (tb *Torbox) doPostJSON(endpoint string, payload any, result any) (*http.Response, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequest(http.MethodPost, tb.Host+endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	return tb.client.DoJSON(req, result)
}

func (tb *Torbox) IsAvailable(hashes []string) (map[string]bool, error) {
	return tb.executeCheckCached(context.Background(), hashes)
}

func (tb *Torbox) SubmitMagnet(torrent *types.Torrent) (*types.Torrent, error) {
	hash := torrent.InfoHash
	if hash == "" && torrent.Magnet != nil {
		hash = torrent.Magnet.InfoHash
	}
	if hash == "" && torrent.Magnet != nil && torrent.Magnet.Link != "" {
		hash = utils.ExtractInfoHash(torrent.Magnet.Link)
	}
	return tb.executeSubmission(context.Background(), torrent, hash)
}

func (tb *Torbox) executeCheckCached(ctx context.Context, hashes []string) (map[string]bool, error) {
	result := make(map[string]bool)
	negCache := tb.getNegativeCache()
	for i := 0; i < len(hashes); i += 100 {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		end := min(i+100, len(hashes))
		validHashes := make([]string, 0, end-i)
		for _, hash := range hashes[i:end] {
			if hash == "" {
				continue
			}
			if _, found := negCache.Get(hash); found {
				result[hash] = false
			} else {
				validHashes = append(validHashes, hash)
			}
		}
		if len(validHashes) == 0 {
			continue
		}
		var res AvailableResponse
		resp, err := tb.doGetWithClient(ctx, tb.client, "/api/torrents/checkcached", map[string]string{"hash": strings.Join(validHashes, ",")}, &res)
		if err != nil {
			return result, fmt.Errorf("check availability: %w", request.RedactURLError(err))
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return result, fmt.Errorf("check availability: HTTP %d", resp.StatusCode)
		}
		if !res.Success {
			return result, tb.requestdlFailureResponse(resp.StatusCode, res.Error, "")
		}
		cached := make(map[string]bool)
		if res.Data != nil {
			for h, item := range *res.Data {
				cached[strings.ToLower(h)] = item.Size > 0
			}
		}
		for _, h := range validHashes {
			result[h] = cached[strings.ToLower(h)]
			if result[h] {
				negCache.Evict(h)
			} else {
				negCache.Put(h, "DOWNLOAD_NOT_CACHED", 0)
			}
		}
	}
	return result, nil
}

func (tb *Torbox) executeSubmission(ctx context.Context, torrent *types.Torrent, hash string) (*types.Torrent, error) {
	var data AddMagnetResponse

	formData := map[string]string{
		"magnet": torrent.Magnet.Link,
	}

	// Resolve the cache state first, whatever the Arr allows. A cached hit
	// submits through the cached class (add_only_if_cached) and never spends
	// the hourly uncached-create quota; only a confirmed miss on an
	// uncached-allowed request waits on that quota below. A negative cache
	// entry is a confirmed miss that needs no wire call.
	uncachedCreate := false
	cachedHit := false
	if hash == "" {
		if !torrent.DownloadUncached {
			return nil, fmt.Errorf("missing info hash for TorBox cache check")
		}
		// Without a hash there is no cache state to resolve; an
		// uncached-allowed create keeps its previous behaviour.
		uncachedCreate = true
	} else if verdict, found := tb.getNegativeCache().Get(hash); found {
		if !torrent.DownloadUncached {
			tb.logger.Debug().
				Str("hash", hash).
				Str("reason", verdict.Reason).
				Time("expires_at", verdict.ExpiresAt).
				Msg("TorBox negative cache hit; rejecting locally without wire call")
			return nil, notCachedVerdict{}
		}
		uncachedCreate = true
	} else {
		var availability AvailableResponse
		check, err := tb.doGetWithClient(ctx, tb.submissionClient(), "/api/torrents/checkcached", map[string]string{"hash": hash}, &availability)
		if err != nil {
			return nil, fmt.Errorf("TorBox cache check failed: %w", err)
		}
		if check.StatusCode < 200 || check.StatusCode >= 300 || !availability.Success {
			return nil, fmt.Errorf("TorBox cache check failed: Status: %d", check.StatusCode)
		}
		cached := false
		if availability.Data != nil {
			for candidate, item := range *availability.Data {
				if strings.EqualFold(candidate, hash) && item.Size > 0 {
					cached = true
					break
				}
			}
		}
		switch {
		case cached:
			tb.getNegativeCache().Evict(hash)
			formData["add_only_if_cached"] = "true"
			cachedHit = true
		case !torrent.DownloadUncached:
			tb.getNegativeCache().Put(hash, "DOWNLOAD_NOT_CACHED", 0)
			return nil, notCachedVerdict{}
		default:
			uncachedCreate = true
		}
	}

	// Only a create that will actually download uncached counts against
	// TorBox's hourly uncached quota.
	if uncachedCreate && tb.uncachedLimiter != nil {
		if err := tb.uncachedLimiter.Wait(ctx); err != nil {
			return nil, fmt.Errorf("TorBox uncached create paced: %w", err)
		}
	}

	resp, err := tb.doPostFormWithClient(ctx, tb.submissionClient(), "/api/torrents/createtorrent", formData, &data)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !data.Success {
		if !cachedHit || !torrent.DownloadUncached || torboxCode(data.Error) != "DOWNLOAD_NOT_CACHED" {
			return nil, torboxAPIError(resp, data.Error, data.Detail)
		}
		// The torrent was cached at pre-check time but TorBox rejected the
		// cached-only create as not cached, so availability changed after
		// the check. For this explicit result alone, spend one uncached
		// quota token and retry once as an uncached create.
		tb.logger.Info().Str("hash", hash).Msg("TorBox cached create rejected as not cached after a positive pre-check; retrying as uncached")
		delete(formData, "add_only_if_cached")
		if tb.uncachedLimiter != nil {
			if err := tb.uncachedLimiter.Wait(ctx); err != nil {
				return nil, fmt.Errorf("TorBox uncached create paced: %w", err)
			}
		}
		data = AddMagnetResponse{}
		resp, err = tb.doPostFormWithClient(ctx, tb.submissionClient(), "/api/torrents/createtorrent", formData, &data)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !data.Success {
			return nil, torboxAPIError(resp, data.Error, data.Detail)
		}
	}
	// Select the created torrent. Fork safety, kept over upstream's
	// single-element shortcut: an array must contain a torrent matching
	// the submitted hash, never just any single entry. A single object
	// response is accepted when there is no hash to match against.
	var id int
	if hash != "" {
		for _, added := range data.Data {
			if strings.EqualFold(added.Hash, hash) {
				id = cmp.Or(added.TorrentId, added.Id)
				break
			}
		}
		if id == 0 {
			return nil, fmt.Errorf("TorBox create torrent response contained no torrent matching submitted hash")
		}
	} else {
		if data.DataWasArray || len(data.Data) != 1 {
			return nil, fmt.Errorf("cannot select TorBox torrent from array response without submitted hash")
		}
		id = cmp.Or(data.Data[0].TorrentId, data.Data[0].Id)
		if id == 0 {
			return nil, fmt.Errorf("error adding torrent")
		}
	}
	torrent.Id = strconv.Itoa(id)
	tb.recordCreate(torrent.Id)
	if torrent.InfoHash == "" && hash != "" {
		torrent.InfoHash = hash
	}
	if hash != "" {
		tb.getNegativeCache().Evict(hash)
	}
	torrent.Debrid = tb.config.Name
	torrent.Added = time.Now()

	return torrent, nil
}

func torboxAPIError(resp *http.Response, apiError any, detail string) error {
	status := 0
	var header http.Header
	if resp != nil {
		status = resp.StatusCode
		header = resp.Header
	}
	parts := make([]string, 0, 4)
	if value := sanitizeTorboxMessage(fmt.Sprint(apiError)); value != "" && value != "<nil>" {
		parts = append(parts, "error="+strconv.Quote(value))
	}
	if value := sanitizeTorboxMessage(detail); value != "" {
		parts = append(parts, "detail="+strconv.Quote(value))
	}
	if len(parts) == 0 {
		parts = append(parts, "no body returned")
	}
	if header != nil {
		if attempts := header.Get("X-Decypharr-Attempts"); attempts != "" {
			parts = append(parts, "attempts="+attempts)
		}
		if ra := header.Get("Retry-After"); ra != "" {
			parts = append(parts, "retry-after="+strconv.Quote(ra))
		}
	}
	return fmt.Errorf("torbox API error: Status: %d (%s)", status, strings.Join(parts, ", "))
}

func sanitizeTorboxMessage(value string) string {
	value = strings.TrimSpace(value)
	value = regexp.MustCompile(`(?i)magnet:\?[^\s\"']+`).ReplaceAllString(value, "[redacted magnet]")
	const maxMessageLength = 512
	if len(value) > maxMessageLength {
		value = value[:maxMessageLength] + "..."
	}
	return value
}

func (tb *Torbox) getTorboxStatus(status string, available bool) types.TorrentStatus {
	if available {
		return types.TorrentStatusDownloaded
	}
	status = strings.ToLower(regexp.MustCompile(`\s*\(.*?\)\s*`).ReplaceAllString(status, ""))

	switch status {
	case "paused", "downloading", "stalled", "checking",
		"checkingresumedata", "metadl", "pausedup", "queuedup", "checkingup",
		"forcedup", "allocating", "pauseddl", "queueddl", "checkingdl",
		"forceddl", "moving", "incomplete", "queued":
		return types.TorrentStatusDownloading
	case "completed", "cached", "uploading", "downloaded":
		return types.TorrentStatusDownloaded
	default:
		return types.TorrentStatusError
	}
}

func torboxDownloadAvailable(data *torboxInfo) bool {
	return data != nil && (data.DownloadFinished || (data.DownloadPresent && data.Progress >= 1))
}

func torboxTorrentError(data *torboxInfo) error {
	if data == nil {
		return fmt.Errorf("torbox torrent returned no status data")
	}

	state := strings.TrimSpace(data.DownloadState)
	if state == "" {
		state = "unknown"
	}
	reason := strings.TrimSpace(fmt.Sprint(data.TrackerMessage))
	if reason == "" || reason == "<nil>" {
		reason = "no provider reason supplied"
	}
	hash := strings.TrimSpace(data.Hash)
	if hash == "" {
		hash = "unknown"
	}

	return fmt.Errorf("torbox torrent id %d hash %s state %q: %s: %w", data.Id, hash, state, reason, customerror.TorrentFailedError)
}

func (tb *Torbox) GetTorrent(torrentId string) (*types.Torrent, error) {
	var res InfoResponse

	resp, err := tb.doGet("/api/torrents/mylist", map[string]string{"id": torrentId}, &res)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	data := res.Data
	if data == nil {
		return nil, fmt.Errorf("error getting torrent")
	}
	t := &types.Torrent{
		Id:               strconv.Itoa(data.Id),
		InfoHash:         data.Hash,
		Name:             data.Name,
		Bytes:            data.Size,
		Progress:         data.Progress * 100,
		Status:           tb.getTorboxStatus(data.DownloadState, torboxDownloadAvailable(data)),
		Speed:            data.DownloadSpeed,
		Seeders:          data.Seeds,
		Filename:         data.Name,
		OriginalFilename: data.Name,
		Debrid:           tb.config.Name,
		Files:            make(map[string]types.File),
		Added:            data.CreatedAt,
	}
	cfg := config.Get()

	for _, f := range data.Files {
		fileName := filepath.Base(f.Name)
		pathToCheck := f.AbsolutePath
		if pathToCheck == "" {
			pathToCheck = f.Name
		}
		if err := cfg.ValidateFileAllowed(pathToCheck, f.Size); err != nil {
			continue
		}

		file := types.File{
			TorrentId: t.Id,
			Id:        strconv.Itoa(f.Id),
			Name:      fileName,
			Size:      f.Size,
			Path:      f.Name,
		}

		if torboxDownloadAvailable(data) {
			file.Link = fmt.Sprintf("torbox://%s/%d", t.Id, f.Id)
		}

		t.Files[fileName] = file
	}
	var cleanPath string
	if len(t.Files) > 0 {
		cleanPath = path.Clean(data.Files[0].Name)
	} else {
		cleanPath = path.Clean(data.Name)
	}

	t.OriginalFilename = strings.Split(cleanPath, "/")[0]
	t.Debrid = tb.config.Name

	return t, nil
}

// loadDownloadPresent pages through the account listing, bypassing TorBox's
// ten-minute listing cache, and returns each torrent's explicit
// download_present flag. A torrent whose flag is omitted or null carries no
// verdict and is left out of the map, so no consumer can mistake unknown for
// missing. It returns nothing on error, so a failed reload never replaces
// the last good view with a partial one.
func (tb *Torbox) loadDownloadPresent(ctx context.Context) (map[string]bool, error) {
	present := make(map[string]bool)
	offset := 0
	for {
		var res listingPresenceResponse
		resp, err := tb.doGetWithClient(ctx, tb.client, "/api/torrents/mylist", map[string]string{
			"bypass_cache": "true",
			"offset":       strconv.Itoa(offset),
		}, &res)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
		}
		if !res.Success || res.Data == nil {
			return nil, fmt.Errorf("torbox API error: listing page at offset %d failed: %s", offset, torboxCode(res.Error))
		}
		if len(*res.Data) == 0 {
			break
		}
		for _, rec := range *res.Data {
			if rec.Id != nil && rec.DownloadPresent != nil {
				present[strconv.Itoa(*rec.Id)] = *rec.DownloadPresent
			}
		}
		offset += len(*res.Data)
	}
	tb.logger.Info().Int("count", len(present)).Msg("loaded download_present cache for repair")
	return present, nil
}

// refreshDownloadPresent reloads the listing unless the cached view is
// still fresh or a reload failed less than downloadPresentRetryWait ago, in
// which case it returns that failure. A failed reload keeps the previous
// view. Reloads are serialized on downloadPresentRefreshMu (which playback
// never takes) and downloadPresentMu is held only to inspect and install
// state, never across the HTTP load, so an in-progress repair listing
// cannot stall unrelated playback.
func (tb *Torbox) refreshDownloadPresent(ctx context.Context) error {
	tb.downloadPresentRefreshMu.Lock()
	defer tb.downloadPresentRefreshMu.Unlock()
	tb.downloadPresentMu.Lock()
	if tb.downloadPresent != nil && time.Since(tb.downloadPresentLoadedAt) < downloadPresentTTL {
		tb.downloadPresentMu.Unlock()
		return nil
	}
	if tb.downloadPresentErr != nil && time.Since(tb.downloadPresentFailedAt) < downloadPresentRetryWait {
		err := tb.downloadPresentErr
		tb.downloadPresentMu.Unlock()
		return err
	}
	tb.downloadPresentMu.Unlock()
	loadStartedAt := time.Now()
	present, err := tb.loadDownloadPresent(ctx)
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	if err != nil {
		if ctx.Err() == nil {
			// Hold off further reloads only for provider failures; a
			// cancelled probe says nothing about TorBox.
			tb.downloadPresentFailedAt = time.Now()
			tb.downloadPresentErr = err
		}
		return err
	}
	// The snapshot is timestamped at capture (loadStartedAt), not at
	// install: crediting it with install time would let a slow reload's
	// older page outrank direct verdicts recorded while it was in flight.
	tb.downloadPresent = present
	tb.downloadPresentLoadedAt = loadStartedAt
	tb.downloadPresentErr = nil
	// Re-apply direct verdicts recorded during this reload, in both
	// directions: the snapshot pages may have been captured before such a
	// verdict, so installing it as-is would resurrect a superseded result.
	// For each torrent the newest direct verdict at or after the capture
	// wins; present entries are consumed by the install either way, a
	// winning loss stays recorded in downloadMissing, and verdicts older
	// than this load were superseded by the snapshot itself.
	replayed := make(map[string]bool)
	for id := range tb.downloadPresentConfirmed {
		replayed[id] = true
	}
	for id := range tb.downloadMissing {
		replayed[id] = true
	}
	for id := range replayed {
		presentAt, hasPresent := tb.downloadPresentConfirmed[id]
		missAt, hasMiss := tb.downloadMissing[id]
		delete(tb.downloadPresentConfirmed, id)
		presentDuring := hasPresent && !presentAt.Before(loadStartedAt)
		lossDuring := hasMiss && !missAt.Before(loadStartedAt)
		switch {
		case presentDuring && (!lossDuring || presentAt.After(missAt)):
			present[id] = true
			delete(tb.downloadMissing, id)
		case lossDuring:
			present[id] = false
		}
	}
	return nil
}

// confirmDownloadPresent asks TorBox directly, bypassing its listing cache,
// whether it still holds torrentID. Only a 404 ITEM_NOT_FOUND, or a record
// for that same ID with an explicit download_present=false, counts as gone.
// Anything else is an error, so the probe defers instead of reporting the
// file broken. The repair probe uses this retrying form.
func (tb *Torbox) confirmDownloadPresent(ctx context.Context, torrentID string) (bool, error) {
	return tb.confirmDownloadPresentAttempt(ctx, torrentID, false)
}

// confirmDownloadPresentOnce is the playback form: exactly one HTTP attempt.
// A 502 from TorBox must fail open to normal link resolution at once, not
// spend the retrying client's attempts first.
func (tb *Torbox) confirmDownloadPresentOnce(ctx context.Context, torrentID string) (bool, error) {
	return tb.confirmDownloadPresentAttempt(ctx, torrentID, true)
}

func (tb *Torbox) confirmDownloadPresentAttempt(ctx context.Context, torrentID string, singleAttempt bool) (bool, error) {
	query := url.Values{"id": {torrentID}, "bypass_cache": {"true"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tb.Host+"/api/torrents/mylist?"+query.Encode(), nil)
	if err != nil {
		return false, err
	}
	var resp *http.Response
	if singleAttempt {
		resp, err = tb.client.DoOnce(req)
	} else {
		resp, err = tb.client.Do(req)
	}
	if err != nil {
		return false, err
	}
	defer request.DrainAndClose(resp.Body)
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return false, err
	}
	success, providerError, record, decodeErr := decodePresence(body)
	if resp.StatusCode == http.StatusNotFound && decodeErr == nil && torboxCode(providerError) == "ITEM_NOT_FOUND" {
		return false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	if decodeErr != nil {
		return false, fmt.Errorf("decode TorBox torrent %s: %w", torrentID, decodeErr)
	}
	if !success || record == nil {
		return false, fmt.Errorf("torbox API error: torrent lookup failed: %s", torboxCode(providerError))
	}
	if record.Id == nil || strconv.Itoa(*record.Id) != torrentID {
		return false, fmt.Errorf("torbox API error: lookup for torrent %s returned a different record", torrentID)
	}
	if record.DownloadPresent == nil {
		return false, fmt.Errorf("torbox API error: lookup for torrent %s has no download_present", torrentID)
	}
	return *record.DownloadPresent, nil
}

func (tb *Torbox) UpdateTorrent(t *types.Torrent) error {
	_, err := tb.updateTorrentWithClient(tb.client, t)
	return err
}

// recordCreate notes that TorBox just accepted torrentID. TorBox can hand out
// the ID it used before, so older presence verdicts for it no longer count.
func (tb *Torbox) recordCreate(torrentID string) {
	tb.downloadPresentMu.Lock()
	delete(tb.downloadPresent, torrentID)
	delete(tb.downloadPresentConfirmed, torrentID)
	delete(tb.downloadMissing, torrentID)
	tb.downloadPresentMu.Unlock()

	tb.recentCreatesMu.Lock()
	defer tb.recentCreatesMu.Unlock()
	if tb.recentCreates == nil {
		tb.recentCreates = make(map[string]time.Time)
	}
	for id, createdAt := range tb.recentCreates {
		if time.Since(createdAt) >= createSettleTime {
			delete(tb.recentCreates, id)
		}
	}
	tb.recentCreates[torrentID] = time.Now()
}

// recentlyCreated reports whether TorBox accepted torrentID so recently that a
// lookup may not find it yet.
func (tb *Torbox) recentlyCreated(torrentID string) bool {
	tb.recentCreatesMu.Lock()
	defer tb.recentCreatesMu.Unlock()
	createdAt, ok := tb.recentCreates[torrentID]
	return ok && time.Since(createdAt) < createSettleTime
}

func notListedYet(torrentID string) error {
	return fmt.Errorf("torbox does not list torrent %s yet after accepting it", torrentID)
}

func (tb *Torbox) updateTorrentWithClient(client *request.Client, t *types.Torrent) (*torboxInfo, error) {
	query := url.Values{"id": {t.Id}}
	settling := tb.recentlyCreated(t.Id)
	if settling {
		// TorBox's cached list can predate the create.
		query.Set("bypass_cache", "true")
	}
	req, err := http.NewRequest(http.MethodGet, tb.Host+"/api/torrents/mylist?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	// Do, not DoJSON: a 404 body says whether the torrent is really gone.
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer request.DrainAndClose(resp.Body)

	var res InfoResponse
	decodeErr := request.DecodeJSON(resp, &res)
	// Only this answer proves the torrent is gone. The queue stops polling on
	// it, so an error envelope or an empty body must stay a failed check.
	if resp.StatusCode == http.StatusNotFound && decodeErr == nil && torboxCode(res.Error) == "ITEM_NOT_FOUND" {
		if settling {
			// Not proof yet: a failed check keeps the torrent queued, and the
			// next tick polls it again.
			return nil, notListedYet(t.Id)
		}
		return nil, customerror.TorrentNotFoundError
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	if decodeErr != nil {
		return nil, fmt.Errorf("decode TorBox torrent %s: %w", t.Id, decodeErr)
	}
	data := res.Data
	if data == nil {
		return nil, fmt.Errorf("torbox returned no data for torrent %s: %s", t.Id, torboxCode(res.Error))
	}
	name := data.Name

	t.Name = name
	t.Bytes = data.Size
	t.Progress = data.Progress * 100
	t.Status = tb.getTorboxStatus(data.DownloadState, torboxDownloadAvailable(data))
	t.Speed = data.DownloadSpeed
	t.Seeders = data.Seeds
	t.Filename = name
	t.OriginalFilename = name
	if data.Hash != "" {
		t.InfoHash = data.Hash
	}
	t.Debrid = tb.config.Name

	t.Files = make(map[string]types.File)

	cfg := config.Get()

	for _, f := range data.Files {
		fileName := filepath.Base(f.Name)
		pathToCheck := f.AbsolutePath
		if pathToCheck == "" {
			pathToCheck = f.Name
		}
		if err := cfg.ValidateFileAllowed(pathToCheck, f.Size); err != nil {
			continue
		}

		file := types.File{
			TorrentId: t.Id,
			Id:        strconv.Itoa(f.Id),
			Name:      fileName,
			Size:      f.Size,
			Path:      fileName,
		}

		if torboxDownloadAvailable(data) {
			file.Link = fmt.Sprintf("torbox://%s/%s", t.Id, strconv.Itoa(f.Id))
		}

		t.Files[fileName] = file
	}

	var cleanPath string
	if len(t.Files) > 0 {
		cleanPath = path.Clean(data.Files[0].Name)
	} else {
		cleanPath = path.Clean(data.Name)
	}

	t.OriginalFilename = strings.Split(cleanPath, "/")[0]
	t.Debrid = tb.config.Name
	return data, nil
}

func (tb *Torbox) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	for {
		data, err := tb.updateTorrentWithClient(tb.submissionClient(), torrent)

		if err != nil || torrent == nil {
			return torrent, err
		}

		switch torrent.Status {
		case types.TorrentStatusDownloaded:
			tb.logger.Info().Msgf("Torrent: %s downloaded", torrent.Name)
			return torrent, nil
		case types.TorrentStatusDownloading:
			if !torrent.DownloadUncached {
				return torrent, fmt.Errorf("torrent %s: %w", torrent.Name, customerror.TorrentNotCachedError)
			}
			return torrent, nil
		default:
			return torrent, torboxTorrentError(data)
		}
	}
}

func (tb *Torbox) DeleteTorrent(torrentId string) error {
	id, err := strconv.Atoi(torrentId)
	if err != nil {
		return fmt.Errorf("invalid TorBox torrent id %q: %w", torrentId, err)
	}
	payload := struct {
		TorrentID int    `json:"torrent_id"`
		Operation string `json:"operation"`
		All       bool   `json:"all"`
	}{
		TorrentID: id,
		Operation: "delete",
	}

	resp, err := tb.doPostJSON("/api/torrents/controltorrent", payload, nil)
	if err != nil {
		return err
	}

	if resp.StatusCode == http.StatusNotFound {
		// Already absent (expired by TorBox, or deleted by an earlier
		// sweep): the slot is already free, so the delete is done.
		tb.logger.Debug().Msgf("Torrent %s already absent from Torbox; treating delete as done", torrentId)
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	tb.logger.Info().Msgf("Torrent %s deleted from Torbox", torrentId)
	return nil
}

func (tb *Torbox) GetDownloadLink(ctx context.Context, id string, file *types.File) (types.DownloadLink, error) {
	return tb.accountsManager.GetDownloadLink(ctx, id, file, tb.fetchDownloadLink)
}

// knownMissingDownload reports whether existing presence knowledge already
// proves TorBox no longer holds id: a fresh confirmed loss, or a fresh
// listing load carrying an explicit download_present=false for it. The
// newest verdict decides: a fresh listing loaded after a loss was confirmed
// and explicitly carrying id as present supersedes that older loss. Absent
// or stale knowledge is not proof and reports false.
func (tb *Torbox) knownMissingDownload(id string) bool {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	listingFresh := tb.downloadPresent != nil && time.Since(tb.downloadPresentLoadedAt) < downloadPresentTTL
	if at, ok := tb.downloadMissing[id]; ok && time.Since(at) < downloadMissingTTL {
		if listingFresh && !tb.downloadPresentLoadedAt.Before(at) {
			if present, ok := tb.downloadPresent[id]; ok && present {
				return false
			}
		}
		return true
	}
	if !listingFresh {
		return false
	}
	present, ok := tb.downloadPresent[id]
	return ok && !present
}

// knownPresentDownload reports whether a fresh listing load explicitly
// carries id as present. Together with knownMissingDownload it bounds the
// direct confirmation below to torrents with no fresh cached verdict, so a
// cold resolution on a healthy torrent adds no presence call at all.
func (tb *Torbox) knownPresentDownload(id string) bool {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	if tb.downloadPresent == nil || time.Since(tb.downloadPresentLoadedAt) >= downloadPresentTTL {
		return false
	}
	return tb.downloadPresent[id]
}

func (tb *Torbox) hasPresentCache() bool {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	return tb.downloadPresent != nil
}

// recordPresentLocked remembers a direct present confirmation. The caller
// holds downloadPresentMu.
func (tb *Torbox) recordPresentLocked(id string) {
	if tb.downloadPresent != nil {
		tb.downloadPresent[id] = true
	}
	if tb.downloadPresentConfirmed == nil {
		tb.downloadPresentConfirmed = make(map[string]time.Time)
	}
	tb.downloadPresentConfirmed[id] = time.Now()
	delete(tb.downloadMissing, id)
}

// recordLossLocked remembers a direct loss confirmation and invalidates
// any older cached positive for the same torrent, under the same lock.
// Without the invalidation a listing installed while the direct lookup was
// in flight would leave a stale positive that CheckFile (which reads the
// cached positive before the loss record) would report as healthy. The
// caller holds downloadPresentMu.
func (tb *Torbox) recordLossLocked(id string) {
	delete(tb.downloadPresent, id)
	if tb.downloadMissing == nil {
		tb.downloadMissing = make(map[string]time.Time)
	}
	tb.downloadMissing[id] = time.Now()
}

// recordDownloadPresence remembers one direct presence confirmation so the
// other files of a missing torrent short-circuit without another lookup.
func (tb *Torbox) recordDownloadPresence(id string, present bool) {
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	if present {
		tb.recordPresentLocked(id)
		return
	}
	tb.recordLossLocked(id)
}

// GetDownloadLinkForPlayback resolves the CDN URL only when a consumer will
// read the file. Repair probes continue to use the network-free GetDownloadLink.
func (tb *Torbox) GetDownloadLinkForPlayback(ctx context.Context, id string, file *types.File) (types.DownloadLink, error) {
	dl, err := tb.GetDownloadLink(ctx, id, file)
	if err != nil || dl.Empty() {
		return dl, err
	}
	if !strings.HasPrefix(dl.DownloadLink, tb.Host+requestdlPath+"?") && (dl.ExpiresAt.IsZero() || time.Now().Before(dl.ExpiresAt)) {
		return dl, nil
	}
	account, err := tb.accountsManager.GetAccount(dl.Token)
	if err != nil {
		return types.DownloadLink{}, err
	}
	// A torrent TorBox no longer holds (reported missing / expired) must
	// not spend a requestdl resolution: the repair probe's presence
	// knowledge short-circuits playback exactly as it short-circuits
	// repair. When a listing is loaded but carries no fresh verdict for
	// this torrent, one direct confirmation fills the gap. With no loaded
	// listing there is no confirmation call at all, and any lookup error
	// fails open to the resolution below, so a probe failure can never
	// block a healthy torrent's playback; the per-torrent 5xx backoff
	// still bounds genuine requestdl failures.
	// Both unavailable returns keep dl.Filename (and nothing else): the
	// link service repairs the torrent on HosterUnavailableError and
	// retries with dl.Filename, so dropping it would fail the original
	// read as file_not_found even after a successful repair.
	// Right after a create, "missing" is not proof: TorBox may not list the
	// torrent yet. The read fails without a repair, and a later one asks again.
	settling := tb.recentlyCreated(id)
	if !settling && tb.knownMissingDownload(id) {
		_ = tb.DeleteLink(dl)
		return types.DownloadLink{Filename: dl.Filename}, customerror.HosterUnavailableError
	}
	if tb.hasPresentCache() && !tb.knownPresentDownload(id) {
		if present, confirmErr := tb.confirmDownloadPresentOnce(ctx, id); confirmErr == nil {
			if !present && settling {
				_ = tb.DeleteLink(dl)
				return types.DownloadLink{}, notListedYet(id)
			}
			tb.recordDownloadPresence(id, present)
			if !present {
				_ = tb.DeleteLink(dl)
				return types.DownloadLink{Filename: dl.Filename}, customerror.HosterUnavailableError
			}
		}
	}
	resolved, err := tb.resolveDownloadLink(ctx, account, id, file)
	if err != nil {
		// Never leave a requestdl placeholder (or expired CDN URL) in the
		// account cache after resolution failed.
		_ = tb.DeleteLink(dl)
		return types.DownloadLink{}, err
	}
	// A repair probe may have cached the cheap placeholder. Replace it only
	// after a complete, successful response; failures leave no CDN URL stored.
	tb.accountsManager.StoreDownloadLink(resolved)
	return resolved, nil
}

func (tb *Torbox) resolveDownloadLink(ctx context.Context, account *account.Account, id string, file *types.File) (types.DownloadLink, error) {
	query := url.Values{}
	query.Set("token", account.Token)
	query.Set("torrent_id", id)
	query.Set("file_id", file.Id)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tb.Host+requestdlPath+"?"+query.Encode(), nil)
	if err != nil {
		return types.DownloadLink{}, request.RedactURLError(err)
	}
	resp, err := tb.client.DoOnce(req)
	if err != nil {
		return types.DownloadLink{}, request.RedactURLError(err)
	}
	defer request.DrainAndClose(resp.Body)
	if resp.StatusCode == http.StatusTooManyRequests && tb.throttle != nil {
		return types.DownloadLink{}, &request.ThrottleError{RetryAfter: tb.throttle.Remaining()}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return types.DownloadLink{}, tb.requestdlFailure(resp, id)
	}
	var result DownloadLinksResponse
	if err := json.ConfigDefault.NewDecoder(resp.Body).Decode(&result); err != nil {
		return types.DownloadLink{}, fmt.Errorf("torbox requestdl response: %w", err)
	}
	if !result.Success || result.Data == nil || *result.Data == "" {
		return types.DownloadLink{}, tb.requestdlFailureResponse(resp.StatusCode, result.Error, id)
	}
	expiry := 3 * time.Hour
	if tb.autoExpiresLinksAfter > 0 && tb.autoExpiresLinksAfter < expiry {
		expiry = tb.autoExpiresLinksAfter
	}
	now := time.Now()
	dl := types.DownloadLink{Filename: file.Name, Size: file.Size, Token: account.Token, Link: file.Link,
		DownloadLink: *result.Data, Debrid: tb.config.Name, Id: file.Id, Generated: now, ExpiresAt: now.Add(expiry)}
	if err := dl.Valid(); err != nil {
		return types.DownloadLink{}, fmt.Errorf("torbox requestdl returned invalid CDN URL: %w", err)
	}
	return dl, nil
}

// Only TorBox's machine-readable code is safe to put in a log or read error.
// The detail field and the request URL may contain account tokens or links.
var torboxErrorCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,127}$`)

// torboxCode returns TorBox's machine-readable error code, or UNKNOWN.
func torboxCode(providerError any) string {
	code, _ := providerError.(string)
	if !torboxErrorCode.MatchString(code) {
		return "UNKNOWN"
	}
	return code
}

func (tb *Torbox) requestdlFailure(resp *http.Response, torrentID string) error {
	var result struct {
		Error any `json:"error"`
	}
	_ = json.ConfigDefault.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&result)
	return tb.requestdlFailureResponse(resp.StatusCode, result.Error, torrentID)
}

// requestdlFailureResponse logs and returns a provider failure. torrentID is
// the TorBox torrent the call was for, or "" when the call has none. It is a
// numeric provider id, safe to log, and lets an operator (or the
// torbox-429-watchdog) tell one dead torrent failing repeatedly from many
// torrents failing at once, the same distinction the per-torrent 5xx pause
// makes.
func (tb *Torbox) requestdlFailureResponse(status int, providerError any, torrentID string) error {
	code := torboxCode(providerError)
	ev := tb.logger.Warn().Int("http_status", status).Str("provider_error_code", code)
	if torrentID != "" {
		ev = ev.Str("torrent_id", torrentID)
	}
	ev.Msg("TorBox requestdl failed")
	return fmt.Errorf("torbox requestdl failed: HTTP %d provider_error_code=%s", status, code)
}

func (tb *Torbox) fetchDownloadLink(ctx context.Context, account *account.Account, id string, file *types.File) (types.DownloadLink, error) {
	query := url.Values{}
	query.Set("token", account.Token)
	query.Set("torrent_id", id)
	query.Set("file_id", file.Id)
	query.Set("redirect", "true")

	downloadURL := fmt.Sprintf("%s%s?%s", tb.Host, requestdlPath, query.Encode())

	now := time.Now()

	// Always expires
	dl := types.DownloadLink{
		Filename:     file.Name,
		Size:         file.Size,
		Token:        account.Token,
		Link:         file.Link,
		DownloadLink: downloadURL,
		Debrid:       tb.config.Name,
		Id:           file.Id,
		Generated:    now,
		ExpiresAt:    now.Add(tb.autoExpiresLinksAfter),
	}
	return dl, nil
}

func (tb *Torbox) GetTorrents() ([]*types.Torrent, error) {
	offset := 0
	allTorrents := make([]*types.Torrent, 0)

	for {
		torrents, err := tb.getTorrents(offset)
		if err != nil {
			return nil, fmt.Errorf("get TorBox torrents at offset %d: %w", offset, err)
		}
		if len(torrents) == 0 {
			break
		}
		allTorrents = append(allTorrents, torrents...)
		offset += len(torrents)
	}
	return allTorrents, nil
}

func (tb *Torbox) getTorrents(offset int) ([]*types.Torrent, error) {
	var res TorrentsListResponse

	resp, err := tb.doGet("/api/torrents/mylist", map[string]string{
		"bypass_cache": "true",
		"offset":       strconv.Itoa(offset),
	}, &res)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	if !res.Success || res.Data == nil {
		return nil, fmt.Errorf("torbox API error: %v", res.Error)
	}

	torrents := make([]*types.Torrent, 0, len(*res.Data))
	cfg := config.Get()

	for _, data := range *res.Data {
		t := &types.Torrent{
			Id:               strconv.Itoa(data.Id),
			Name:             data.Name,
			Bytes:            data.Size,
			Progress:         data.Progress * 100,
			Status:           tb.getTorboxStatus(data.DownloadState, torboxDownloadAvailable(&data)),
			Speed:            data.DownloadSpeed,
			Seeders:          data.Seeds,
			Filename:         data.Name,
			OriginalFilename: data.Name,
			Debrid:           tb.config.Name,
			Files:            make(map[string]types.File),
			Added:            data.CreatedAt,
			InfoHash:         data.Hash,
		}

		for _, f := range data.Files {
			fileName := filepath.Base(f.Name)
			pathToCheck := f.AbsolutePath
			if pathToCheck == "" {
				pathToCheck = f.Name
			}
			if err := cfg.ValidateFileAllowed(pathToCheck, f.Size); err != nil {
				continue
			}
			file := types.File{
				TorrentId: t.Id,
				Id:        strconv.Itoa(f.Id),
				Name:      fileName,
				Size:      f.Size,
				Path:      f.Name,
			}

			if torboxDownloadAvailable(&data) {
				file.Link = fmt.Sprintf("torbox://%s/%d", t.Id, f.Id)
			}

			t.Files[fileName] = file
		}

		var cleanPath string
		if len(t.Files) > 0 {
			cleanPath = path.Clean(data.Files[0].Name)
		} else {
			cleanPath = path.Clean(data.Name)
		}
		t.OriginalFilename = strings.Split(cleanPath, "/")[0]

		torrents = append(torrents, t)
	}

	return torrents, nil
}

func (tb *Torbox) fetchDownloadLinks(account *account.Account) ([]types.DownloadLink, error) {
	return []types.DownloadLink{}, nil
}

func (tb *Torbox) RefreshDownloadLinks() error {
	return tb.accountsManager.RefreshLinks(tb.fetchDownloadLinks)
}

// CheckFile reports whether TorBox still holds the torrent behind link. A
// torrent the account listing (reloaded once older than downloadPresentTTL)
// shows as present is healthy. Anything else, including a torrent added after
// the last load, is confirmed with a direct uncached lookup before it is
// reported unavailable. A confirmed loss is remembered for
// downloadMissingTTL, so the other files of that torrent skip the lookup.
func (tb *Torbox) CheckFile(ctx context.Context, infohash, link string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	torrentID := link
	if after, ok := strings.CutPrefix(link, "torbox://"); ok {
		parts := strings.SplitN(after, "/", 2)
		if len(parts) > 0 {
			torrentID = parts[0]
		}
	}

	// Hold downloadPresentMu only for in-memory state access. The listing
	// reload and the direct confirmation below do HTTP I/O and must run
	// without it, or playback reading the same cache would stall behind
	// this probe (refreshDownloadPresent serializes reloads itself).
	tb.downloadPresentMu.Lock()
	cacheStale := tb.downloadPresent == nil || time.Since(tb.downloadPresentLoadedAt) >= downloadPresentTTL
	tb.downloadPresentMu.Unlock()
	if cacheStale {
		if err := tb.refreshDownloadPresent(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tb.downloadPresentMu.Lock()
	if tb.downloadPresent[torrentID] {
		tb.downloadPresentMu.Unlock()
		return nil
	}
	if at, ok := tb.downloadMissing[torrentID]; ok && time.Since(at) < downloadMissingTTL {
		tb.downloadPresentMu.Unlock()
		return customerror.HosterUnavailableError
	}
	tb.downloadPresentMu.Unlock()
	settling := tb.recentlyCreated(torrentID)
	present, err := tb.confirmDownloadPresent(ctx, torrentID)
	if err != nil {
		return err
	}
	if !present && settling {
		return notListedYet(torrentID)
	}
	tb.downloadPresentMu.Lock()
	defer tb.downloadPresentMu.Unlock()
	if present {
		if tb.downloadPresent == nil {
			tb.downloadPresent = make(map[string]bool)
		}
		tb.recordPresentLocked(torrentID)
		return nil
	}
	tb.recordLossLocked(torrentID)
	return customerror.HosterUnavailableError
}

func (tb *Torbox) GetAvailableSlots() (int, error) {
	var accountSlots = 1
	profile, err := tb.GetProfile()
	if err != nil {
		return 0, err
	}

	if slots, ok := planSlots[profile.Type]; ok {
		accountSlots = slots
	}
	return accountSlots, nil
}

func (tb *Torbox) GetProfile() (*types.Profile, error) {
	if tb.Profile != nil {
		return tb.Profile, nil
	}
	var data ProfileResponse

	resp, err := tb.doGet("/api/user/me", map[string]string{"settings": "true"}, &data)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	userData := data.Data
	if userData == nil {
		return nil, fmt.Errorf("error getting user profile")
	}

	expiration, err := time.Parse(time.RFC3339, userData.PremiumExpiresAt)
	if err != nil {
		expiration = time.Time{}
	}

	profile := &types.Profile{
		Name:       tb.config.Name,
		Id:         userData.Id,
		Username:   userData.Email,
		Email:      userData.Email,
		Expiration: expiration,
	}

	switch userData.Plan {
	case 1:
		profile.Type = "essential"
	case 2:
		profile.Type = "pro"
	case 3:
		profile.Type = "standard"
	default:
		profile.Type = "free"
	}

	tb.Profile = profile

	return profile, nil
}

func (tb *Torbox) AccountManager() *account.Manager {
	return tb.accountsManager
}

func (tb *Torbox) syncAccount(account *account.Account) error {
	return nil
}

func (tb *Torbox) SyncAccounts() {
	tb.accountsManager.Sync(tb.syncAccount)
}

func (tb *Torbox) deleteDownloadLink(account *account.Account, downloadLink types.DownloadLink) error {
	return nil
}

func (tb *Torbox) DeleteLink(downloadLink types.DownloadLink) error {
	return tb.accountsManager.DeleteDownloadLink(downloadLink, tb.deleteDownloadLink)
}

// SpeedTest measures API latency and download speed using cached links
func (tb *Torbox) SpeedTest(ctx context.Context) types.SpeedTestResult {
	result := types.SpeedTestResult{
		Provider: tb.config.Name,
		TestedAt: time.Now(),
	}

	start := time.Now()
	resp, err := tb.doGet("/api/user/me", nil, nil)
	latency := time.Since(start)

	if err != nil {
		result.Error = fmt.Sprintf("latency test failed: %v", err)
		return result
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Error = fmt.Sprintf("latency test unexpected status: %d", resp.StatusCode)
		return result
	}
	result.LatencyMs = latency.Milliseconds()

	// Try to measure download speed using a cached link
	current := tb.accountsManager.Current()
	if current == nil {
		return result
	}

	link, found := current.GetRandomLink()
	if !found || link.DownloadLink == "" {
		return result
	}

	// Download first 1MB to measure speed
	const downloadSize = 1 * 1024 * 1024 // 1MB
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.DownloadLink, nil)
	if err != nil {
		return result
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", downloadSize-1))

	downloadStart := time.Now()
	dlResp, err := current.Client().Do(req)
	if err != nil {
		return result
	}
	defer dlResp.Body.Close()

	data, err := io.ReadAll(dlResp.Body)
	downloadDuration := time.Since(downloadStart)

	if err != nil || len(data) == 0 {
		return result
	}

	result.BytesRead = int64(len(data))
	if downloadDuration.Seconds() > 0 {
		result.SpeedMBps = float64(result.BytesRead) / downloadDuration.Seconds() / (1024 * 1024)
	}

	return result
}

func (tb *Torbox) SupportsCheck() bool {
	return true
}
