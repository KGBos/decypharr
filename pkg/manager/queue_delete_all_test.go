package manager

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The queue filter also selects entries to delete. qBittorrent's "all" must
// not reach it as "no filter", or DELETE ?hashes=all would clear the queue.
func TestDeleteWhereTreatsAllAsLiteralHash(t *testing.T) {
	m, req := newReaddTest(t)
	addQueued(t, m, req, false)

	if err := m.queue.DeleteWhere("", config.ProtocolAll, "", []string{"all"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := m.queue.GetTorrent(req.Magnet.InfoHash); err != nil {
		t.Fatalf("hashes=all deleted a queued torrent: %v", err)
	}
}
