package manager

import (
	"errors"
	"fmt"
	"strings"

	"github.com/sirrobot01/appendstore"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func (m *Manager) RemoveFromProvider(providerEntry *storage.ProviderEntry) error {
	if providerEntry == nil {
		return nil
	}
	if providerEntry.Provider == "usenet" {
		if m.usenet != nil {
			return m.usenet.Delete(providerEntry.ID)
		}
		return nil
	}

	client := m.ProviderClient(providerEntry.Provider)
	if client == nil {
		return nil
	}
	return client.DeleteTorrent(providerEntry.ID)
}

func (m *Manager) RemoveTorrentPlacements(t *storage.Entry) {
	for _, placement := range t.Providers {
		_ = m.RemoveFromProvider(placement)
	}
}

// deleteStalledPlacements frees the provider placements of a stalled entry
// before the entry is removed, so a dead uncached torrent stops holding its
// provider slot. Only unfinished placements owned solely by this entry are
// deleted: a completed placement may already back the library (the manager
// persists it before the local import action runs, and a failed action
// leaves the entry aged, zero-progress, and errored), and split-season
// siblings can share one provider ID. Ownership is checked in the queue
// and in the main library store (see libraryPreservedPlacements): the
// queue copy can be stale-unfinished while the library copy of the same
// placement is already completed. Skipped placements are left untouched
// while the local entry is still removed by the sweep. Usenet placements
// have no provider slot to free and are left to the existing NZB handling.
// Any failure deleting an eligible placement, and any failure to prove
// ownership, is returned so the entry stays queued and the deletion is
// retried on the next stalled sweep.
func (m *Manager) deleteStalledPlacements(t *storage.Entry) error {
	shared, err := m.foreignProviderPlacements(t)
	if err != nil {
		return err
	}
	libraryPreserved, libraryHashPreserved, err := m.libraryPreservedPlacements(t)
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	var errs []error
	for _, placement := range t.Providers {
		if placement == nil || placement.Provider == "usenet" || placement.ID == "" {
			continue
		}
		if placement.Status == debridTypes.TorrentStatusDownloaded || placement.DownloadedAt != nil {
			continue
		}
		key := placement.Provider + "\x00" + placement.ID
		if seen[key] || shared[key] || libraryPreserved[key] || libraryHashPreserved[strings.ToLower(placement.Provider)] {
			continue
		}
		seen[key] = true
		if err := m.RemoveFromProvider(placement); err != nil {
			errs = append(errs, fmt.Errorf("delete %s placement %s: %w", placement.Provider, placement.ID, err))
		}
	}
	return errors.Join(errs...)
}

// libraryPreservedPlacements reports provider placements of t that the
// main library store still backs, so stall cleanup never deletes them
// from the provider. The first result is keyed by provider+ID; the
// second by provider (lower-cased) for the same-info-hash rule. A
// placement is preserved when:
//
//   - a library entry holds that provider+ID as completed (placement
//     status downloaded or a downloaded-at time), whatever its hash; or
//   - a library entry with a different hash references that provider+ID
//     at all (split-season siblings share a provider ID); or
//   - the library entry for t's own hash shows that provider completed:
//     the placement itself completed under any ID, or the entry is
//     completed at entry level (status downloaded, complete, or a
//     completed-at time) while its placement looks unfinished.
//
// Conflicting states preserve: the queue copy can be stale-unfinished
// while the library copy is completed, and a same-hash library placement
// with an empty ID or status is unknown, not absent. Uncertain reads
// fail closed instead: a missing library store, a same-hash lookup
// error other than not-found, and a strict scan/decode error all return
// an error, so no provider delete is attempted and the queue entry is
// retained for the next sweep. A confirmed not-found same-hash record
// is the one "absent" case that proves nothing is preserved by it; the
// strict scan covers every other hash.
func (m *Manager) libraryPreservedPlacements(t *storage.Entry) (map[string]bool, map[string]bool, error) {
	preserved := make(map[string]bool)
	hashPreserved := make(map[string]bool)
	if m.storage == nil {
		return nil, nil, fmt.Errorf("library storage unavailable; cannot prove sole ownership of stalled placements")
	}

	sameHash, err := m.storage.Get(t.InfoHash)
	switch {
	case err == nil:
		// Evaluated with the scan below; kept explicit so a missing
		// record is distinguished from a failed read.
	case errors.Is(err, appendstore.ErrKeyNotFound):
		sameHash = nil
	default:
		return nil, nil, fmt.Errorf("read library entry %q for stalled placement ownership: %w", t.InfoHash, err)
	}

	entries, err := m.storage.ListStrict(nil)
	if err != nil {
		return nil, nil, fmt.Errorf("scan library entries for stalled placement ownership: %w", err)
	}
	if sameHash != nil {
		entries = append(entries, sameHash)
	}

	for _, entry := range entries {
		if entry == nil {
			continue
		}
		sameHashEntry := strings.EqualFold(entry.InfoHash, t.InfoHash)
		entryCompleted := entry.Status == debridTypes.TorrentStatusDownloaded || entry.IsComplete || entry.CompletedAt != nil
		for _, placement := range entry.Providers {
			if placement == nil || placement.Provider == "" {
				continue
			}
			key := placement.Provider + "\x00" + placement.ID
			placementCompleted := placement.Status == debridTypes.TorrentStatusDownloaded || placement.DownloadedAt != nil
			switch {
			case placementCompleted || (sameHashEntry && entryCompleted):
				if placement.ID != "" {
					preserved[key] = true
				}
				if sameHashEntry {
					hashPreserved[strings.ToLower(placement.Provider)] = true
				}
			case placement.ID == "" || placement.Status == "":
				// Unknown same-hash placement state: preserve for
				// that provider instead of guessing.
				if sameHashEntry {
					hashPreserved[strings.ToLower(placement.Provider)] = true
				}
			case !sameHashEntry:
				preserved[key] = true
			}
		}
	}
	return preserved, hashPreserved, nil
}

// foreignProviderPlacements returns the provider+ID keys referenced by
// queued entries other than t, so a placement another live entry still
// references (for example a split-season sibling) is never deleted here.
func (m *Manager) foreignProviderPlacements(t *storage.Entry) (map[string]bool, error) {
	shared := make(map[string]bool)
	if m.storage == nil {
		return nil, fmt.Errorf("provider storage unavailable; cannot prove sole ownership of stalled placements")
	}
	entries, err := m.storage.FilterQueued(func(e *storage.Entry) bool {
		return !strings.EqualFold(e.InfoHash, t.InfoHash)
	})
	if err != nil {
		return nil, fmt.Errorf("list queued entries for stalled placement ownership: %w", err)
	}
	for _, entry := range entries {
		for _, placement := range entry.Providers {
			if placement != nil && placement.ID != "" {
				shared[placement.Provider+"\x00"+placement.ID] = true
			}
		}
	}
	return shared, nil
}
