package storage

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestDownloadPathFitsTheFilesystem(t *testing.T) {
	dir := t.TempDir()
	long := (&Entry{SavePath: dir, Name: strings.Repeat("n", 545)}).DownloadPath()
	if name := filepath.Base(long); filepath.Dir(long) != dir || len(name) > 255 {
		t.Fatalf("DownloadPath() = %d-byte name under %q, want at most 255 under %q", len(name), filepath.Dir(long), dir)
	}
	if got := (&Entry{SavePath: dir, Name: "Movie.2020.mkv"}).DownloadPath(); got != filepath.Join(dir, "Movie.2020") {
		t.Fatalf("DownloadPath() = %q", got)
	}
}
