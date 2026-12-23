//go:build linux || (darwin && amd64)

package hanwen

import (
	"context"
	"errors"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestIsProbeCaller(t *testing.T) {
	previous := callerComm
	t.Cleanup(func() { callerComm = previous })
	ctx := fuse.NewContext(context.Background(), &fuse.Caller{Pid: 4242})

	for comm, want := range map[string]bool{
		"ffprobe\n": true, "ffprobe.real": true, "FFPROBE": true,
		"ffprobeish": false, "jellyfin": false, "ffmpeg": false, "": false,
	} {
		callerComm = func(uint32) (string, error) { return comm, nil }
		if got := isProbeCaller(ctx); got != want {
			t.Errorf("comm %q: probe=%v, want %v", comm, got, want)
		}
	}

	callerComm = func(uint32) (string, error) { return "ffprobe", errors.New("no such process") }
	if isProbeCaller(ctx) {
		t.Error("an unreadable caller must count as a viewer")
	}
	callerComm = func(uint32) (string, error) { return "ffprobe", nil }
	if isProbeCaller(context.Background()) {
		t.Error("a read without a caller must count as a viewer")
	}
}
