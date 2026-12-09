package repair

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func (r *Service) probeEntry(ctx context.Context, runID string, c *candidate, heal *errorCache, nzb *nzbProber, opts RunOptions, autoRepair bool) *storage.EntryHealth {
	s := r.storage
	if c.item == nil {
		item, err := s.GetEntryItem(c.name)
		if err != nil || item == nil || len(item.Files) == 0 {
			return nil
		}
		c.item = item
	}

	h, _ := s.GetEntryHealth(c.name)
	if h == nil {
		h = &storage.EntryHealth{EntryName: c.name, Status: storage.HealthUnknown}
	}
	running := *h
	running.PreviousStatus = h.Status
	running.Status = storage.HealthRepairing
	running.ActiveRunID = runID
	running.Protocol = ""
	r.saveHealth(&running)

	names := orderedFilenames(c.item)
	results := r.probeFiles(ctx, c, names, nzb, opts)
	// Decide once whether the probe finished. A cancel that lands during
	// auto-heal must not discard a verdict the heal already acted on.
	interrupted := ctx.Err() != nil
	if autoRepair && !interrupted && repairProtocolMatches(r.effectiveProtocolScope(opts), config.ProtocolTorrent) {
		h.TorrentDeferredSince = r.autoHealResults(ctx, results, heal, h.TorrentDeferredSince)
	}
	if interrupted {
		// The probe was interrupted, so its results are not a verdict. Write
		// back the record sampled before the probe: that clears the
		// HealthRepairing marker and ActiveRunID while leaving LastCheckedAt
		// and NextCheckDueAt alone, so the entry stays due for a retry instead
		// of being judged on a partial run. With no prior record this persists
		// an empty HealthUnknown, which is also the pre-probe state.
		r.saveHealth(h)
		return nil
	}

	broken := r.brokenFiles(c, results)
	final := rollupStatus(results)

	h.Status = final
	h.FileCount = len(names)
	h.BrokenFiles = broken
	h.BrokenCount = len(broken)
	h.Fingerprint = storage.EntryItemRepairFingerprint(c.item)
	h.LastCheckedAt = time.Now()
	h.NextCheckDueAt = h.LastCheckedAt.Add(r.recheckInterval())
	h.Dirty = false
	h.DirtyReason = ""
	h.ActiveRunID = ""
	h.PreviousStatus = ""
	h.Protocol = firstProtocol(results)
	switch final {
	case storage.HealthHealthy:
		h.LastOKAt = h.LastCheckedAt
		h.FailureReason = ""
	case storage.HealthBroken:
		h.LastFailedAt = h.LastCheckedAt
		h.FailureReason = topReason(broken)
	case storage.HealthUnknown:
		h.FailureReason = firstDeferredReason(results)
	}
	r.saveHealth(h)
	return h
}

func firstDeferredReason(results []fileResult) string {
	for _, result := range results {
		if result.deferred && result.reason != "" {
			return result.reason
		}
	}
	return ""
}

func (r *Service) probeFiles(ctx context.Context, c *candidate, names []string, nzb *nzbProber, opts RunOptions) []fileResult {
	results := make([]fileResult, len(names))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(repairFilesPerEntry)
	for i, name := range names {
		g.Go(func() error {
			if gctx.Err() != nil {
				results[i] = fileResult{name: name, reason: "context_cancelled"}
				return nil
			}
			results[i] = r.probeFile(gctx, c, name, nzb, opts)
			return nil
		})
	}
	_ = g.Wait()
	return results
}

func (r *Service) probeFile(ctx context.Context, c *candidate, name string, nzb *nzbProber, opts RunOptions) fileResult {
	res := fileResult{name: name}
	if c == nil || c.item == nil {
		res.reason = "entry_not_found"
		return res
	}
	file := c.item.Files[name]

	if file == nil || file.InfoHash == "" {
		res.reason = "missing_infohash"
		return res
	}
	res.infoHash = file.InfoHash

	entry, err := r.storage.Get(file.InfoHash)
	if err != nil || entry == nil {
		res.reason = "entry_not_found"
		return res
	}
	res.protocol = entry.Protocol
	if !repairProtocolMatches(r.effectiveProtocolScope(opts), entry.Protocol) {
		res.reason = "protocol_skipped"
		return res
	}

	if entry.IsNZB() {
		return nzb.probe(ctx, nzbProbeRequest{
			nzbID:         entry.InfoHash,
			fileName:      name,
			verifyContent: opts.VerifyContent != nil && *opts.VerifyContent,
		})
	}
	return r.probeTorrentFile(ctx, entry, file, name, res, opts)
}
