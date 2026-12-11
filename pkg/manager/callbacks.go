package manager

import (
	"errors"
	"fmt"
	"strings"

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
// siblings can share one provider ID. Skipped placements are left untouched
// while the local entry is still removed by the sweep. Usenet placements
// have no provider slot to free and are left to the existing NZB handling.
// Any failure deleting an eligible placement is returned so the entry stays
// queued and the deletion is retried on the next stalled sweep.
func (m *Manager) deleteStalledPlacements(t *storage.Entry) error {
	shared, err := m.foreignProviderPlacements(t)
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
		if seen[key] || shared[key] {
			continue
		}
		seen[key] = true
		if err := m.RemoveFromProvider(placement); err != nil {
			errs = append(errs, fmt.Errorf("delete %s placement %s: %w", placement.Provider, placement.ID, err))
		}
	}
	return errors.Join(errs...)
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
