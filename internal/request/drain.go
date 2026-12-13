package request

import (
	"io"
	"net/http"
)

// maxDrain bounds how much of an unread body the helper consumes before closing it. API responses are far smaller than this.
const maxDrain = 64 << 10

// DrainAndClose consumes the unread remainder of an API response body so the
// connection can return to the idle pool when the body reaches EOF.
//
// Only for small responses. Never call it on a download or streaming body — it
// would read up to maxDrain bytes of payload for nothing.
func DrainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrain))
	_ = body.Close()
}

// DrainAndCloseResponse is the http.Response form of DrainAndClose, for the
// common `defer request.DrainAndCloseResponse(resp)` after a nil-error Do.
func DrainAndCloseResponse(resp *http.Response) {
	if resp == nil {
		return
	}
	DrainAndClose(resp.Body)
}
