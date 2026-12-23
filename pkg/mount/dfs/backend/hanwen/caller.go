//go:build linux || (darwin && amd64)

package hanwen

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// callerComm returns the executable name of pid. It is a variable so tests can
// stub the lookup.
var callerComm = func(pid uint32) (string, error) {
	data, err := os.ReadFile("/proc/" + strconv.FormatUint(uint64(pid), 10) + "/comm")
	return string(data), err
}

// isProbeCaller reports whether a FUSE read was issued by ffprobe (or the
// timeout shim's ffprobe.real). A Jellyfin library scan runs ffprobe over every
// file it re-extracts, and those reads must yield to a viewer. Jellyfin itself
// and its transcoding ffmpeg are viewers, and so is any caller that cannot be
// identified (kernel readahead, an exited process, no /proc).
func isProbeCaller(ctx context.Context) bool {
	caller, ok := fuse.FromContext(ctx)
	if !ok || caller == nil {
		return false
	}
	comm, err := callerComm(caller.Pid)
	if err != nil {
		return false
	}
	comm = strings.ToLower(strings.TrimSpace(comm))
	return comm == "ffprobe" || strings.HasPrefix(comm, "ffprobe.")
}
