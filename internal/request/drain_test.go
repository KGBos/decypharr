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
func countConns(t *testing.T, padBytes int, closeBody func(resp *http.Response)) int64 {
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
		closeBody(resp)
	}
	return atomic.LoadInt64(&conns)
}

func bareClose(resp *http.Response)  { _ = resp.Body.Close() }
func drainClose(resp *http.Response) { DrainAndClose(resp.Body) }

func TestDrainAndCloseEnablesReuse(t *testing.T) {
	const pad = 32 << 10 // unread, but well under maxDrain

	if got := countConns(t, pad, drainClose); got != 1 {
		t.Fatalf("DrainAndClose: expected a single reused connection, got %d", got)
	}
}

// A remainder that fits the initial buffered read is already at EOF by the time
// the decoder stops, so draining changes nothing. This is the common case for
// small API responses and explains why the helper is not a universal win.
func TestSmallRemainderReusesWithoutDraining(t *testing.T) {
	if got := countConns(t, 64, bareClose); got != 1 {
		t.Fatalf("expected reuse without draining, got %d", got)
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
