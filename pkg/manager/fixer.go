package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Fixer handles torrent repair with cascading re-insertion across debrids
type Fixer struct {
	manager *Manager

	// Track re-insertion attempts and failures
	failedToReinsert   *xsync.Map[string, struct{}]      // infohash:debrid -> failed completely
	readds             *xsync.Map[string, readd]         // infohash:debrid -> recent re-insertions
	inFlightRepairs    *xsync.Map[string, *FixerRequest] // infohash -> repair request
	providerOrder      []string                          // Order of providers to try (from config)
	maxReinsertRetries int
}

const (
	// readdWait is how long after a re-insertion the same torrent may be
	// submitted to the same debrid again. It doubles with every submission up
	// to readdWaitMax, because each one can count against the create limit.
	readdWait    = 5 * time.Minute
	readdWaitMax = 6 * time.Hour
	// readdCheckWait spaces lookups of a torrent the debrid accepted but does
	// not report as ready yet.
	readdCheckWait = 30 * time.Second
	// readdForget is how long after its last submission a torrent starts over.
	readdForget = 24 * time.Hour
)

// errReaddDeferred means a re-insertion has no outcome yet. It says nothing
// about the torrent, so the entry must not be marked bad.
var errReaddDeferred = errors.New("re-insertion deferred")

// readd is what the fixer remembers about re-inserting one torrent on one debrid.
type readd struct {
	pending     *types.Torrent // accepted, but its status is not known yet
	submissions int
	submittedAt time.Time
	checkedAt   time.Time
}

// wait returns how long to leave the debrid alone about this torrent.
func (r readd) wait() time.Duration {
	if r.pending != nil {
		return time.Until(r.checkedAt.Add(readdCheckWait))
	}
	if r.submissions == 0 {
		return 0
	}
	// The shift is capped so it cannot overflow.
	spacing := min(readdWait<<min(r.submissions-1, 10), readdWaitMax)
	return time.Until(r.submittedAt.Add(spacing))
}

func reinsertKey(infohash, debrid string) string {
	return infohash + ":" + debrid
}

// recordSubmission counts a re-insertion before it is sent, so one whose
// response is lost counts too.
func (f *Fixer) recordSubmission(key string) {
	f.readds.Range(func(other string, state readd) bool {
		if time.Since(state.submittedAt) >= readdForget {
			f.readds.Delete(other)
		}
		return true
	})
	state, _ := f.readds.Load(key)
	f.readds.Store(key, readd{submissions: state.submissions + 1, submittedAt: time.Now()})
}

func (f *Fixer) setPending(key string, torrent *types.Torrent) {
	state, _ := f.readds.Load(key)
	state.pending, state.checkedAt = torrent, time.Now()
	f.readds.Store(key, state)
}

// FixerRequest tracks an ongoing repair operation
type FixerRequest struct {
	InfoHash         string
	CurrentDebrid    string
	AttemptedDebrids []string
	StartedAt        time.Time
	LastAttempt      time.Time
	done             chan struct{}
	result           *FixResult
}

// FixResult is the result of a fix operation
type FixResult struct {
	Success       bool
	NewDebrid     string
	Error         error
	AttemptsCount int
}

// NewFixer creates a new Fixer instance
func NewFixer(manager *Manager) *Fixer {
	// GetReader debrid order from config
	cfg := config.Get()
	debridOrder := make([]string, 0, len(cfg.Debrids))
	for _, d := range cfg.Debrids {
		debridOrder = append(debridOrder, d.Name)
	}

	return &Fixer{
		manager:            manager,
		failedToReinsert:   xsync.NewMap[string, struct{}](),
		readds:             xsync.NewMap[string, readd](),
		inFlightRepairs:    xsync.NewMap[string, *FixerRequest](),
		providerOrder:      debridOrder,
		maxReinsertRetries: 2, // retry each debrid up to 2 times
	}
}

// ReinsertEntry retries a torrent through the configured debrid providers.
func (m *Manager) ReinsertEntry(ctx context.Context, entry *storage.Entry) error {
	if m.fixer == nil {
		return fmt.Errorf("fixer not initialized")
	}
	result, err := m.fixer.FixTorrent(ctx, entry, false)
	if err != nil {
		return err
	}
	if !result.Success {
		if result.Error != nil {
			return result.Error
		}
		return errors.New("failed to re-insert torrent")
	}
	return nil
}

// FixTorrent attempts to fix a broken torrent by re-inserting across debrids
// Strategy:
// 1. Try to re-insert on current active debrid, except if skipCurrent is true
// 2. If fails, cascade through other debrids in config order
// 3. Skip debrids where torrent already exists (unless they're also broken)
// 4. Mark as completely failed if all debrids fail
// A debrid that gave no verdict about the torrent (not listed yet, 5xx, 429) is
// deferred instead: a later call tries it again, spaced out by readd.wait.
func (f *Fixer) FixTorrent(ctx context.Context, entry *storage.Entry, skipCurrent bool) (*FixResult, error) {
	if entry == nil {
		return nil, fmt.Errorf("entry is nil")
	}
	if !entry.CanBeFixed() {
		return &FixResult{
			Success:       false,
			Error:         fmt.Errorf("entry %s cannot be fixed", entry.Name),
			AttemptsCount: 0,
		}, nil
	}
	req := &FixerRequest{
		InfoHash:         entry.InfoHash,
		AttemptedDebrids: make([]string, 0),
		StartedAt:        time.Now(),
		LastAttempt:      time.Now(),
		done:             make(chan struct{}),
	}
	// Join a repair that is already in flight
	if inFlight, loaded := f.inFlightRepairs.LoadOrStore(entry.InfoHash, req); loaded {
		select {
		case <-inFlight.done:
			return inFlight.result, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Minute):
			return nil, fmt.Errorf("repair timeout for %s", entry.Name)
		}
	}
	defer f.inFlightRepairs.Delete(entry.InfoHash)
	defer close(req.done)
	req.CurrentDebrid = entry.ActiveProvider

	// Build debrid attempt order: current debrid first, then others in config order
	attemptOrder := f.buildAttemptOrder(entry, skipCurrent)

	var lastErr, deferredErr error
	totalAttempts := 0

	for _, debridName := range attemptOrder {
		// Check if entry has been marked as failed to re-insert
		if f.IsFailedToReinsert(entry.InfoHash, debridName) {
			continue
		}
		if state, _ := f.readds.Load(reinsertKey(entry.InfoHash, debridName)); state.wait() > 0 {
			deferredErr = fmt.Errorf("%w: %s on %s, next try in %s", errReaddDeferred, entry.Name, debridName, state.wait().Round(time.Second))
			continue
		}

		select {
		case <-ctx.Done():
			result := &FixResult{Success: false, Error: ctx.Err(), AttemptsCount: totalAttempts}
			req.result = result
			return result, ctx.Err()
		default:
		}

		req.AttemptedDebrids = append(req.AttemptedDebrids, debridName)
		req.LastAttempt = time.Now()

		f.manager.logger.Trace().
			Str("debrid", debridName).
			Str("infohash", entry.InfoHash).
			Str("name", entry.Name).
			Int("attempt", totalAttempts+1).
			Msg("Attempting re-insertion")

		// Force a fresh submit only for the broken active provider; for any other
		// debrid, let MoveTorrent reuse an existing valid placement if present.
		reinsert := debridName == entry.ActiveProvider
		success, err := f.MoveTorrent(entry, debridName, reinsert)
		totalAttempts++

		if success {
			f.manager.logger.Info().
				Str("debrid", debridName).
				Str("name", entry.Name).
				Str("infohash", entry.InfoHash).
				Msg("Successfully re-inserted entry")

			// Mark as successful
			f.ResetFailureState(entry.InfoHash)

			result := &FixResult{
				Success:       true,
				NewDebrid:     debridName,
				Error:         nil,
				AttemptsCount: totalAttempts,
			}
			req.result = result
			return result, nil
		}

		if errors.Is(err, errReaddDeferred) {
			f.manager.logger.Warn().
				Err(err).
				Str("debrid", debridName).
				Str("infohash", entry.InfoHash).
				Msg("Re-insertion has no outcome yet; trying again later")
			deferredErr = err
			continue
		}

		lastErr = err
		// Add failed state for this debrid
		f.failedToReinsert.Store(reinsertKey(entry.InfoHash, debridName), struct{}{})
	}

	if deferredErr != nil {
		result := &FixResult{Success: false, Error: deferredErr, AttemptsCount: totalAttempts}
		req.result = result
		return result, deferredErr
	}

	// All debrids failed - mark as completely failed
	f.manager.logger.Error().
		Err(lastErr).
		Str("infohash", entry.InfoHash).
		Int("attempts", totalAttempts).
		Msg("All re-insertion attempts failed")

	f.failedToReinsert.Store(entry.InfoHash, struct{}{})

	// Mark entry as bad
	entry.Bad = true
	entry.UpdatedAt = time.Now()
	_ = f.manager.AddOrUpdate(entry, func(t *storage.Entry) {
		f.manager.InvalidateEntryCache()
		if err := f.manager.RefreshMount(); err != nil {
			f.manager.logger.Error().Err(err).Msg("Mount refresh failed")
		}
	})

	result := &FixResult{
		Success:       false,
		Error:         fmt.Errorf("all re-insertion attempts failed: %w", lastErr),
		AttemptsCount: totalAttempts,
	}
	req.result = result
	return result, result.Error
}

// MoveTorrent attempts to re-insert a torrent on a specific debrid
func (f *Fixer) MoveTorrent(entry *storage.Entry, debridName string, reinsert bool) (bool, error) {
	// Check if entry can be moved
	if entry == nil {
		return false, fmt.Errorf("entry is nil")
	}
	if !entry.CanBeMoved() {
		return false, fmt.Errorf("entry %s cannot be moved", entry.Name)
	}

	defer func() {
		// Save to storage
		_ = f.manager.AddOrUpdate(entry, nil) // No need to refresh mounts
	}()

	client := f.manager.ProviderClient(debridName)
	if client == nil {
		return false, fmt.Errorf("debrid client %s not found", debridName)
	}

	// Prefer activating an existing, completed placement on the target debrid
	// before re-submitting the magnet. Skipped when reinsert=true — e.g. the
	// current active provider just failed and its placement is presumed stale.
	if !reinsert {
		if target, ok := entry.Providers[debridName]; ok && target != nil && target.ID != "" && target.Status == types.TorrentStatusDownloaded {
			if err := entry.ActivatePlacement(debridName); err == nil {
				entry.Bad = false
				entry.UpdatedAt = time.Now()
				return true, nil
			}
			// Activation failed — fall through to a fresh submit.
		}
	}

	// Only replace the old torrent on the same provider. Other placements stay valid.
	var oldID string
	if source, ok := entry.Providers[debridName]; ok && source != nil && debridName == entry.ActiveProvider {
		oldID = source.ID
	}

	key := reinsertKey(entry.InfoHash, debridName)
	newDebridTorrent, err := f.submit(client, entry, key)
	if err != nil {
		return false, err
	}

	// Check status
	newDebridTorrent.DownloadUncached = false
	accepted := newDebridTorrent
	newDebridTorrent, err = client.CheckStatus(newDebridTorrent)
	if errors.Is(err, customerror.TorrentNotCachedError) {
		f.manager.hearsay.ReportAdd(client.Config().Provider, entry.InfoHash, false)
	}
	if err != nil {
		if customerror.IsTerminalTorrentError(err) {
			// Delete the failed entry.
			f.setPending(key, nil)
			_ = client.DeleteTorrent(accepted.Id)
			return false, fmt.Errorf("failed to check status: %w", err)
		}
		// A failed status check says nothing about the torrent. Look the same
		// copy up again later instead of creating another one, unless the
		// debrid no longer has it.
		if errors.Is(err, customerror.TorrentNotFoundError) {
			f.setPending(key, nil)
		} else {
			f.setPending(key, accepted)
		}
		return false, fmt.Errorf("%w: failed to check status: %w", errReaddDeferred, err)
	}
	f.setPending(key, nil)
	f.manager.hearsay.ReportAdd(client.Config().Provider, entry.InfoHash, newDebridTorrent.Status == types.TorrentStatusDownloaded)

	// Verify files have links
	if len(newDebridTorrent.Files) == 0 {
		_ = client.DeleteTorrent(newDebridTorrent.Id)
		return false, fmt.Errorf("no files in entry after re-insertion")
	}

	for _, f := range newDebridTorrent.GetFiles() {
		if f.Link == "" && f.Id == "" {
			_ = client.DeleteTorrent(newDebridTorrent.Id)
			return false, fmt.Errorf("empty link/id for file %s", f.Name)
		}
	}

	addedOn := newDebridTorrent.Added
	if addedOn.IsZero() {
		addedOn = time.Now()
	}

	// Update entry with new placement
	_ = entry.AddTorrentProvider(newDebridTorrent)
	// Update global file metadata (revives files that previously existed)
	if entry.Files == nil {
		entry.Files = make(map[string]*storage.File)
	}
	for _, f := range newDebridTorrent.GetFiles() {
		if existing, exists := entry.Files[f.Name]; exists {
			existing.Size = f.Size
			existing.ByteRange = f.ByteRange
			existing.Deleted = false
			existing.InfoHash = entry.InfoHash
			existing.AddedOn = addedOn
		} else {
			entry.Files[f.Name] = &storage.File{
				Name:      f.Name,
				Size:      f.Size,
				ByteRange: f.ByteRange,
				Deleted:   false,
				InfoHash:  entry.InfoHash,
				AddedOn:   addedOn,
			}
		}
	}

	// Activate this debrid
	if err := entry.ActivatePlacement(debridName); err != nil {
		f.manager.logger.Warn().Err(err).Msg("failed to activate placement")
	}

	entry.Bad = false
	entry.UpdatedAt = time.Now()

	// Delete old entry from debrid if different ID
	if oldID != "" && oldID != newDebridTorrent.Id {
		go func() {
			_ = client.DeleteTorrent(oldID)
		}()
	}

	return true, nil
}

// submit sends the entry's magnet to the debrid, or returns the copy an earlier
// re-insertion left pending there.
func (f *Fixer) submit(client debrid.Client, entry *storage.Entry, key string) (*types.Torrent, error) {
	if state, _ := f.readds.Load(key); state.pending != nil {
		return state.pending, nil
	}

	magnet, err := utils.GetMagnetInfo(entry.Magnet, config.Get().AlwaysRmTrackerUrls)
	if err != nil {
		magnet = utils.ConstructMagnet(entry.InfoHash, entry.Name)
	}
	if magnet == nil || magnet.Link == "" {
		return nil, fmt.Errorf("failed to construct magnet for entry %s", entry.Name)
	}

	f.recordSubmission(key)
	torrent, err := client.SubmitMagnet(&types.Torrent{
		Name:             entry.Name,
		Magnet:           magnet,
		InfoHash:         entry.InfoHash,
		Size:             entry.Size,
		Files:            make(map[string]types.File),
		DownloadUncached: false,
	})
	if err != nil {
		if customerror.IsTerminalTorrentError(err) {
			return nil, fmt.Errorf("failed to submit magnet: %w", err)
		}
		return nil, fmt.Errorf("%w: failed to submit magnet: %w", errReaddDeferred, err)
	}
	if torrent == nil || torrent.Id == "" {
		return nil, errors.New("failed to submit magnet: empty entry")
	}
	return torrent, nil
}

// buildAttemptOrder creates the order of debrids to attempt re-insertion
// Priority: current active debrid first, then others in config order
// If skipCurrent is true, current active debrid is skipped
func (f *Fixer) buildAttemptOrder(torrent *storage.Entry, skipCurrent bool) []string {
	order := make([]string, 0, len(f.providerOrder))

	// AddOrUpdate other debrids in config order
	for _, debridName := range f.providerOrder {
		if debridName == torrent.ActiveProvider && skipCurrent {
			continue
		}
		order = append(order, debridName)
	}

	return order
}

// IsFailedToReinsert checks if a torrent has been marked as failed to re-insert
func (f *Fixer) IsFailedToReinsert(infohash, debrid string) bool {
	_, failed := f.failedToReinsert.Load(reinsertKey(infohash, debrid))
	return failed
}

// ResetFailureState resets the failure state for a torrent on every debrid
func (f *Fixer) ResetFailureState(infohash string) {
	f.failedToReinsert.Delete(infohash)
	f.failedToReinsert.Range(func(key string, _ struct{}) bool {
		if strings.HasPrefix(key, reinsertKey(infohash, "")) {
			f.failedToReinsert.Delete(key)
		}
		return true
	})
}
