package storage

import (
	"fmt"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

func BenchmarkCatalogDeleteAndRestore(b *testing.B) {
	oldPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(b.TempDir())
	b.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(oldPath)
	})
	for _, size := range []int{100, 5000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			store, err := NewStorage(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			var entry *Entry
			for i := range size {
				hash := fmt.Sprintf("%040x", i)
				entry = &Entry{
					InfoHash: hash, Protocol: config.ProtocolTorrent, Name: "release-" + hash,
					Files: map[string]*File{"film.mkv": {Name: "film.mkv", InfoHash: hash, Size: 1024}},
				}
				if err := store.AddOrUpdate(entry); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := store.Delete(entry.InfoHash); err != nil {
					b.Fatal(err)
				}
				if err := store.AddOrUpdate(entry); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
