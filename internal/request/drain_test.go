package request

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// countConns issues 20 requests whose bodies are decoded only far enough to read
// the leading JSON value, leaving padBytes unread, and reports how many distinct
// connections the server saw.
func countConns(t *testing.T, padBytes int) int64 {
	t.Helper()
	var conns int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"ok":true}`+"\n"+strings.Repeat("p", padBytes))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			atomic.AddInt64(&conns, 1)
		}
	}
	srv.Start()
	defer srv.Close()

	c := srv.Client()
	for range 20 {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		var out struct{ OK bool }
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		DrainAndCloseResponse(resp)
	}
	return atomic.LoadInt64(&conns)
}

func TestDrainAndCloseEnablesReuse(t *testing.T) {
	for _, pad := range []int{64, 32 << 10} {

		if got := countConns(t, pad); got != 1 {
			t.Fatalf("DrainAndClose: expected a single reused connection, got %d", got)
		}
	}
}

type trackedBody struct {
	*strings.Reader
	closed bool
}

func (b *trackedBody) Close() error {
	b.closed = true
	return nil
}

// Transport versions differ in how much they read on Close. Measure the
// helper's own read budget independently of connection pooling.
func TestDrainAndCloseBoundsReads(t *testing.T) {
	for _, size := range []int{0, 32 << 10, maxDrain, 4 * maxDrain} {
		body := &trackedBody{Reader: strings.NewReader(strings.Repeat("p", size))}
		DrainAndClose(body)
		if got := size - body.Len(); got != min(size, maxDrain) || !body.closed {
			t.Errorf("size %d: read %d, closed %v", size, got, body.closed)
		}
	}
}
