package webdav

import (
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/request"
)

func TestReadContextHonorsBackgroundHeader(t *testing.T) {
	for value, want := range map[string]bool{"": false, "0": false, "junk": false, "1": true, "true": true} {
		r := httptest.NewRequest("GET", "/", nil)
		if value != "" {
			r.Header.Set(backgroundHeader, value)
		}
		if got := request.IsBackground(readContext(r)); got != want {
			t.Errorf("header %q: background=%v, want %v", value, got, want)
		}
	}
}
