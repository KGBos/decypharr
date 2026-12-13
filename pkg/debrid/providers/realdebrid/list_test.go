package realdebrid

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
)

func TestGetTorrentsAdvancesByUnfilteredRows(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("offset") {
		case "", "0":
			fmt.Fprint(w, `[{"status":"downloaded","hash":"first"},{"status":"downloading"}]`)
		case "2":
			fmt.Fprint(w, `[{"status":"queued"}]`)
		case "3":
			fmt.Fprint(w, `[{"status":"downloaded","hash":"last"},{"status":"downloaded","hash":"extra"}]`)
		case "5":
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected offset %q", r.URL.Query().Get("offset"))
			http.Error(w, "wrong offset", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	for _, limit := range []int{0, 2} {
		r := &RealDebrid{Host: server.URL, client: request.New(request.WithMaxRetries(0)), config: config.Debrid{Limit: limit}}
		got, err := r.GetTorrents()
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != map[int]int{0: 3, 2: 2}[limit] || got[0].InfoHash != "first" || got[1].InfoHash != "last" {
			t.Fatalf("limit %d returned %v", limit, got)
		}
	}
}

func TestGetTorrentsRejectsTruncatedListing(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "" {
			w.Header().Set("X-Total-Count", "2")
			fmt.Fprint(w, `[{"status":"downloaded","hash":"first"}]`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	r := &RealDebrid{Host: server.URL, client: request.New(request.WithMaxRetries(0))}
	if got, err := r.GetTorrents(); err == nil || len(got) != 0 {
		t.Fatalf("premature end returned %v, %v", got, err)
	}
}

func TestRepeatedPendingPage(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "2" {
			w.WriteHeader(204)
			return
		}
		fmt.Fprint(w, `[{"id":"same","status":"queued"}]`)
	}))
	defer srv.Close()
	rd := &RealDebrid{Host: srv.URL, client: request.New(request.WithMaxRetries(0))}
	if _, err := rd.GetTorrents(); err == nil {
		t.Fatal("repeated page accepted")
	}
}
