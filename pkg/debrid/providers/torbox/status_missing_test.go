package torbox

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Only an explicit ITEM_NOT_FOUND 404 may report a torrent as gone, because the
// queue stops polling it. Other failures must leave it to be checked again.
func TestCheckStatusReportsOnlyConfirmedMissingTorrents(t *testing.T) {
	for _, test := range []struct {
		name    string
		status  int
		body    string
		missing bool
	}{
		{"confirmed missing", http.StatusNotFound, `{"success":false,"error":"ITEM_NOT_FOUND","data":null}`, true},
		{"unexplained 404", http.StatusNotFound, `{"success":false,"error":"ENDPOINT_NOT_FOUND","data":null}`, false},
		{"rate limit envelope", http.StatusOK, `{"success":false,"error":"RATE_LIMITED","data":null}`, false},
		{"null data", http.StatusOK, `{"success":true,"data":null}`, false},
		{"empty array", http.StatusOK, `{"success":true,"data":[]}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			config.SetConfigPath(t.TempDir())
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			}))
			t.Cleanup(server.Close)

			_, err := testTorbox(server.URL).CheckStatus(&types.Torrent{Id: "7", Name: "x"})
			if err == nil {
				t.Fatal("CheckStatus() succeeded, want an error")
			}
			if got := errors.Is(err, customerror.TorrentNotFoundError); got != test.missing {
				t.Fatalf("CheckStatus() = %v; missing = %v, want %v", err, got, test.missing)
			}
			if customerror.IsTerminalTorrentError(err) {
				t.Fatalf("CheckStatus() = %v, want a non-terminal error", err)
			}
		})
	}
}
