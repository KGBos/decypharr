package torbox

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// TorBox can answer ITEM_NOT_FOUND for a torrent it accepted a moment ago.
// That must stay a failed check, or the grab is dropped although TorBox has it.
func TestCheckStatusWaitsForAJustCreatedTorrent(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	const hash = "0123456789012345678901234567890123456789"
	listed := false
	var bypass []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/torrents/checkcached":
			_, _ = w.Write([]byte(`{"success":true,"data":{"` + hash + `":{"size":100}}}`))
		case "/api/torrents/createtorrent":
			_, _ = w.Write([]byte(`{"success":true,"data":{"torrent_id":7,"hash":"` + hash + `"}}`))
		case "/api/torrents/mylist":
			bypass = append(bypass, r.URL.Query().Get("bypass_cache"))
			if !listed {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"success":false,"error":"ITEM_NOT_FOUND","data":null}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"id":7,"name":"release","hash":"` + hash + `","download_state":"cached","download_finished":true,"download_present":true,"progress":1}}`))
		default:
			t.Errorf("unexpected request to %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)

	tb := testTorbox(server.URL)
	torrent, err := tb.SubmitMagnet(&types.Torrent{
		InfoHash: hash, Name: "release", Magnet: &utils.Magnet{InfoHash: hash, Link: "magnet:?xt=urn:btih:" + hash},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = tb.CheckStatus(torrent)
	if err == nil || errors.Is(err, customerror.TorrentNotFoundError) || customerror.IsTerminalTorrentError(err) {
		t.Fatalf("CheckStatus() right after the create = %v, want a failed check that is retried", err)
	}

	listed = true
	if got, err := tb.CheckStatus(torrent); err != nil || got.Status != types.TorrentStatusDownloaded {
		t.Fatalf("CheckStatus() once listed = %+v, %v; want downloaded", got, err)
	}

	// Past the settle time the same answer means the torrent is gone.
	listed = false
	tb.recentCreates[torrent.Id] = time.Now().Add(-createSettleTime)
	if _, err := tb.CheckStatus(torrent); !errors.Is(err, customerror.TorrentNotFoundError) {
		t.Fatalf("CheckStatus() after the settle time = %v, want TorrentNotFoundError", err)
	}
	if len(bypass) != 3 || bypass[0] != "true" || bypass[1] != "true" || bypass[2] != "" {
		t.Fatalf("bypass_cache per lookup = %q, want only the two recent ones to bypass", bypass)
	}

	// A create drops entries that no longer matter.
	tb.recordCreate("8")
	if _, ok := tb.recentCreates[torrent.Id]; ok || len(tb.recentCreates) != 1 {
		t.Fatalf("recentCreates = %v, want only torrent 8", tb.recentCreates)
	}
}
