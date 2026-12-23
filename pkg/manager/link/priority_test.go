package link

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// heldBackgroundClient holds background link requests until released, then
// refuses them. Viewers are answered at once.
type heldBackgroundClient struct {
	stubDebridClient
	started, release chan struct{}
}

var errHeldBackground = errors.New("background refused")

func (c *heldBackgroundClient) GetDownloadLinkForPlayback(ctx context.Context, _ string, _ *types.File) (types.DownloadLink, error) {
	if request.IsBackground(ctx) {
		close(c.started)
		<-c.release
		return types.DownloadLink{}, errHeldBackground
	}
	return types.DownloadLink{Debrid: "stub", Filename: "movie.mkv", DownloadLink: "https://cdn.example/fresh"}, nil
}

func (c *heldBackgroundClient) DeleteLink(types.DownloadLink) error { return nil }

func TestViewerDoesNotJoinBackgroundFetch(t *testing.T) {
	entry := cooldownTestEntry()
	bad := types.DownloadLink{Debrid: "stub", Filename: "movie.mkv", DownloadLink: "https://cdn.example/old"}
	refresh := func(ctx context.Context, s *Service) (types.DownloadLink, error) { return s.Refresh(ctx, entry, bad) }
	get := func(ctx context.Context, s *Service) (types.DownloadLink, error) {
		return s.GetLink(ctx, entry, "movie.mkv")
	}
	type fetch = func(context.Context, *Service) (types.DownloadLink, error)

	for name, tc := range map[string]struct{ background, viewer fetch }{
		"refresh during refresh": {refresh, refresh},
		"open during refresh":    {refresh, get},
		"refresh during open":    {get, refresh},
		"open during open":       {get, get},
	} {
		t.Run(name, func(t *testing.T) {
			client := &heldBackgroundClient{started: make(chan struct{}), release: make(chan struct{})}
			s := cooldownTestService(&client.stubDebridClient)
			s.clients.Store("stub", client)
			s.validated.Store("https://cdn.example/fresh", nil) // no HEAD in this test

			background := make(chan error, 1)
			go func() {
				_, err := tc.background(request.WithBackground(context.Background(), nil), s)
				background <- err
			}()
			<-client.started

			viewer := make(chan error, 1)
			go func() {
				dl, err := tc.viewer(context.Background(), s)
				if err == nil && dl.DownloadLink != "https://cdn.example/fresh" {
					err = errors.New("unexpected link")
				}
				viewer <- err
			}()
			select {
			case err := <-viewer:
				if err != nil {
					t.Errorf("viewer: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("viewer waited for the background fetch")
			}
			close(client.release)
			if err := <-background; !errors.Is(err, errHeldBackground) {
				t.Errorf("background error = %v", err)
			}
		})
	}
}

func TestFlightKeyCannotCollide(t *testing.T) {
	entry := cooldownTestEntry()
	background := flightKey(request.WithBackground(context.Background(), nil), entry, "a")
	for _, name := range []string{"a", "a:background", "background:a"} {
		if flightKey(context.Background(), entry, name) == background {
			t.Errorf("viewer key for %q equals a background key", name)
		}
	}
}
