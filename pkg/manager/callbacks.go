package manager

import (
	"errors"
	"fmt"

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
// provider slot. Usenet placements have no provider slot to free and are
// left to the existing NZB handling. Any failure is returned so the entry
// stays queued and the deletion is retried on the next stalled sweep.
func (m *Manager) deleteStalledPlacements(t *storage.Entry) error {
	var errs []error
	for _, placement := range t.Providers {
		if placement == nil || placement.Provider == "usenet" || placement.ID == "" {
			continue
		}
		if err := m.RemoveFromProvider(placement); err != nil {
			errs = append(errs, fmt.Errorf("delete %s placement %s: %w", placement.Provider, placement.ID, err))
		}
	}
	return errors.Join(errs...)
}
