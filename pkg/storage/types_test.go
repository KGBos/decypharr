package storage

import (
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func TestGetFirstFileReturnsOnlyActiveFiles(t *testing.T) {
	active := &File{Name: "active"}
	item := &EntryItem{Files: map[string]*File{"deleted": {Deleted: true}, "nil": nil}}
	if file, err := item.GetFirstFile(); file != nil || err == nil {
		t.Fatalf("no active files: got %v, %v", file, err)
	}
	item.Files["active"] = active
	if file, err := item.GetFirstFile(); file != active || err != nil {
		t.Fatalf("active file: got %v, %v", file, err)
	}
}

func TestMarkAsErrorStoresCleanText(t *testing.T) {
	e := &Entry{}
	e.MarkAsError(errors.New("no segments built for file a\x00b\x01c\xff" + strings.Repeat("x", 2*maxErrorMessageRunes)))
	if !utf8.ValidString(e.LastError) || strings.ContainsFunc(e.LastError, unicode.IsControl) {
		t.Fatalf("LastError has invalid or control characters: %q", e.LastError[:64])
	}
	if !strings.HasPrefix(e.LastError, "no segments built for file a b c\uFFFD") {
		t.Fatalf("LastError = %q", e.LastError[:64])
	}
	if n := utf8.RuneCountInString(e.LastError); n > maxErrorMessageRunes+3 {
		t.Fatalf("LastError has %d runes, want at most %d", n, maxErrorMessageRunes+3)
	}
}
