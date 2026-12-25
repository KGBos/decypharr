package utils

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestBoundFileName(t *testing.T) {
	exact := strings.Repeat("a", 255)
	if got := BoundFileName(exact); got != exact {
		t.Fatalf("a 255-byte name changed to %q", got)
	}
	for _, long := range []string{strings.Repeat("a", 545), "ab" + strings.Repeat("日本", 100), strings.Repeat("é", 200)} {
		got := BoundFileName(long)
		if len(got) > 255 || len(got) < 245 || !utf8.ValidString(got) {
			t.Fatalf("BoundFileName(%d bytes) = %d bytes, valid UTF-8 %v", len(long), len(got), utf8.ValidString(got))
		}
		if got != BoundFileName(long) {
			t.Fatal("the short name is not stable")
		}
		if got == BoundFileName(long+"x") {
			t.Fatal("two long names with the same beginning collide")
		}
	}
}
