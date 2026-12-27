package torbox

import (
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Right after a create TorBox can report the torrent as missing. Neither a read
// nor a repair probe may take that as proof, or a good download is re-added.
func TestPresenceIsNotJudgedRightAfterACreate(t *testing.T) {
	file := &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"}
	srv := &presenceServer{present: map[int]bool{1: false}}
	tb := newPresenceTorbox(t, srv)
	seedLoadedCache(tb, map[string]bool{"1": false})
	tb.downloadMissing = map[string]time.Time{"1": time.Now()}
	tb.recordCreate("1")

	for range 2 {
		if _, err := tb.GetDownloadLinkForPlayback(t.Context(), "1", file); err == nil || errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("read right after the create = %v, want an error that is not HosterUnavailableError", err)
		}
	}
	if err := tb.CheckFile(t.Context(), "hash", "1"); err == nil || errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("CheckFile() right after the create = %v, want an error that is not HosterUnavailableError", err)
	}
	if got := srv.requestdl.Load(); got != 0 {
		t.Fatalf("requestdl calls = %d, want 0", got)
	}

	// Past the settle time the same answer means the torrent is gone.
	tb.recentCreates["1"] = time.Now().Add(-createSettleTime)
	if _, err := tb.GetDownloadLinkForPlayback(t.Context(), "1", file); !errors.Is(err, customerror.HosterUnavailableError) {
		t.Fatalf("read after the settle time = %v, want HosterUnavailableError", err)
	}
}

func TestReadWorksOnceTorboxListsAJustCreatedTorrent(t *testing.T) {
	srv := &presenceServer{present: map[int]bool{1: true}}
	tb := newPresenceTorbox(t, srv)
	seedLoadedCache(tb, map[string]bool{"1": false})
	tb.downloadMissing = map[string]time.Time{"1": time.Now()}
	tb.recordCreate("1")

	dl, err := tb.GetDownloadLinkForPlayback(t.Context(), "1", &types.File{Id: "2", Link: "torbox://1/2", Name: "movie"})
	if err != nil || dl.Empty() {
		t.Fatalf("read = %q, %v; want a link", dl.DownloadLink, err)
	}
}
