package qbit

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	json "github.com/bytedance/sonic"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

func TestHandleLoginAlwaysReturnsSID(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().UseAuth = false

	mgr := manager.New()
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v2/auth/login", strings.NewReader("username=homarr-user&password=homarr-password"))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	(&QBit{manager: mgr}).handleLogin(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("login status = %d, want %d", recorder.Code, http.StatusOK)
	}
	cookies := recorder.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != "SID" || cookies[0].Value == "" {
		t.Fatalf("login cookies = %#v, want one SID cookie", cookies)
	}
	username, password, err := extractFromSID(cookies[0].Value)
	if err != nil {
		t.Fatalf("decode SID: %v", err)
	}
	if username != "homarr-user" || password != "homarr-password" {
		t.Fatalf("SID credentials = %q/%q", username, password)
	}
}

func TestWriteTorrentAddErrorPreservesSemantics(t *testing.T) {
	tests := map[string]struct {
		err       error
		status    int
		code      string
		retryable bool
		permanent bool
	}{
		"blocked": {
			err:       fmt.Errorf("submit: %w", customerror.TorrentBlockedError),
			status:    http.StatusUnavailableForLegalReasons,
			code:      "torrent_blocked",
			permanent: true,
		},
		"not cached": {
			err:       fmt.Errorf("status: %w", customerror.TorrentNotCachedError),
			status:    http.StatusConflict,
			code:      "torrent_not_cached",
			retryable: true,
		},
		"every provider not cached": {
			err: fmt.Errorf("failed to process torrent: %w", errors.Join(
				fmt.Errorf("torbox: %w", customerror.TorrentNotCachedError),
				fmt.Errorf("rd: abc recently proven not cached, skipping submit: %w", customerror.TorrentNotCachedError),
			)),
			status:    http.StatusConflict,
			code:      "torrent_not_cached",
			retryable: true,
		},
		"outage alongside not cached": {
			err: fmt.Errorf("failed to process torrent: %w", errors.Join(
				customerror.NewError(errors.New("provider down"), http.StatusServiceUnavailable, "provider_unavailable", false, false),
				fmt.Errorf("torbox: %w", customerror.TorrentNotCachedError),
			)),
			status: http.StatusServiceUnavailable,
			code:   "provider_unavailable",
		},
		"not cached before outage": {
			err: fmt.Errorf("failed to process torrent: %w", errors.Join(
				fmt.Errorf("torbox: %w", customerror.TorrentNotCachedError),
				customerror.NewError(errors.New("provider down"), http.StatusServiceUnavailable, "provider_unavailable", false, false),
			)),
			status: http.StatusServiceUnavailable,
			code:   "provider_unavailable",
		},
		"not cached before untyped failure": {
			err: fmt.Errorf("failed to process torrent: %w", errors.Join(
				fmt.Errorf("torbox: %w", customerror.TorrentNotCachedError),
				errors.New("connection reset"),
			)),
			status:    http.StatusBadGateway,
			code:      "provider_error",
			retryable: true,
		},
		"invalid input": {
			err:       customerror.NewError(errors.New("bad magnet"), http.StatusBadRequest, "invalid_magnet", false, false).Permanent(),
			status:    http.StatusBadRequest,
			code:      "invalid_magnet",
			permanent: true,
		},
		"provider failure": {
			err:       errors.New("connection reset"),
			status:    http.StatusBadGateway,
			code:      "provider_error",
			retryable: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writeTorrentAddError(recorder, tt.err)

			if recorder.Code != tt.status {
				t.Fatalf("status = %d, want %d", recorder.Code, tt.status)
			}
			if got := recorder.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("content type = %q, want application/json", got)
			}

			var response torrentAddErrorResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.Code != tt.code || response.Retryable != tt.retryable || response.Permanent != tt.permanent {
				t.Fatalf("response = %#v, want code=%q retryable=%t permanent=%t", response, tt.code, tt.retryable, tt.permanent)
			}
		})
	}
}
