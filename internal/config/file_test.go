package config

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

func TestWriteConfigFileReplacesPrivateFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	old, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeConfigFile(path, []byte("new")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "new" {
		t.Fatalf("saved data = %q, error = %v", data, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && (os.SameFile(old, info) || info.Mode().Perm() != 0600) {
		t.Fatalf("config was not replaced with a private file: %s", info.Mode())
	}
}

func TestWriteConfigFileFallsBackToInPlaceWrite(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the process cannot write")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	// A read-only directory stands in for a single-file bind mount: the file
	// can be rewritten, but nothing can be created or renamed beside it.
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	if err := writeConfigFile(path, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("saved data = %q, error = %v", data, err)
	}
}

func TestWriteConfigFileKeepsExistingOnWriteError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}

	// A write failure on the temp file must not trigger an in-place fallback.
	tmp, err := os.CreateTemp(dir, ".decypharr-config-*")
	if err != nil {
		t.Fatal(err)
	}
	tmpName := tmp.Name()
	t.Cleanup(func() { _ = os.Remove(tmpName) })
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	if fallback, err := writeAndRenameConfigFile(tmp, path, []byte("new")); err == nil || fallback {
		t.Fatalf("write failure returned fallback=%v, err=%v, want fallback=false and error", fallback, err)
	}

	// Non-fallback replace errors must leave the existing file untouched.
	err = writeConfigFileWith(path, []byte("new"), func(string, []byte) (bool, error) {
		return false, syscall.ENOSPC
	})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("writeConfigFileWith = %v, want ENOSPC", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatalf("existing config was modified after write error: data = %q, err = %v", data, err)
	}

	// Mount/rename errors (such as EBUSY on a single-file bind mount) still fall back.
	err = writeConfigFileWith(path, []byte("new"), func(string, []byte) (bool, error) {
		return true, syscall.EBUSY
	})
	if err != nil {
		t.Fatalf("bind-mount fallback failed: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("saved data = %q, error = %v", data, err)
	}
}

func TestCanFallbackConfigWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"permission", os.ErrPermission, true},
		{"busy", syscall.EBUSY, true},
		{"cross-device", syscall.EXDEV, true},
		{"read-only fs", syscall.EROFS, true},
		{"no space", syscall.ENOSPC, false},
		{"io error", syscall.EIO, false},
		{"not exist", os.ErrNotExist, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := canFallbackConfigWrite(tc.err); got != tc.want {
				t.Fatalf("canFallbackConfigWrite(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
