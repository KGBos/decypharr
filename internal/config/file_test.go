package config

import (
	"os"
	"path/filepath"
	"runtime"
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
