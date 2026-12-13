package manager

import (
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"testing"
)

func TestSharedListingAndFileInvalidation(t *testing.T) {
	q, _, _ := newQueueDeleteTest(t)
	m := &Manager{storage: q.storage}
	m.initEntryCache()
	for _, hash := range []string{"one", "two"} {
		if err := m.storage.AddOrUpdate(&storage.Entry{InfoHash: hash, Name: "shared", Protocol: config.ProtocolTorrent, Files: map[string]*storage.File{hash: {Name: hash, InfoHash: hash, Size: 1}}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, dirs := m.getEntryChildren(EntryTorrentFolder); len(dirs) != 1 {
		t.Fatal(dirs)
	}
	if _, dirs := m.getEntryChildren(EntryNZBFolder); len(dirs) != 0 {
		t.Fatal(dirs)
	}
	if _, files := m.GetTorrentChildren("shared"); len(files) != 2 {
		t.Fatal(files)
	}
	if err := m.RemoveTorrentFile("shared", "one"); err != nil {
		t.Fatal(err)
	}
	if _, files := m.GetTorrentChildren("shared"); len(files) != 1 || files[0].name != "two" {
		t.Fatal(files)
	}
}
