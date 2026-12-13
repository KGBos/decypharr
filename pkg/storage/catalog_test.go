package storage

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"google.golang.org/protobuf/proto"
)

func sharedRelease(hash, filename string) *Entry {
	return &Entry{
		Protocol: config.ProtocolTorrent, InfoHash: hash, Name: "shared",
		Files: map[string]*File{filename: {Name: filename, InfoHash: hash, Size: 10}},
	}
}

func TestConcurrentSharedFolderMutations(t *testing.T) {
	const count = 16
	for _, operation := range []string{"add", "delete"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			s := openTestStorage(t, dir)
			if err := s.AddOrUpdate(sharedRelease("keep", "keep.mkv")); err != nil {
				t.Fatal(err)
			}
			entries := make([]*Entry, count)
			for i := range count {
				entry := sharedRelease(fmt.Sprint(i), fmt.Sprintf("%d.mkv", i))
				entries[i] = entry
				if operation == "delete" {
					if err := s.AddOrUpdate(entry); err != nil {
						t.Fatal(err)
					}
				}
			}
			var wg sync.WaitGroup
			start := make(chan struct{})
			for _, entry := range entries {
				wg.Go(func() {
					<-start
					var err error
					if operation == "add" {
						err = s.AddOrUpdate(entry)
					} else {
						err = s.Delete(entry.InfoHash)
					}
					if err != nil {
						t.Error(err)
					}
				})
			}
			close(start)
			wg.Wait()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := openTestStorage(t, dir)
			item, err := reopened.GetEntryItem("shared")
			if err != nil {
				t.Fatal(err)
			}
			want := 1
			if operation == "add" {
				want += count
			}
			if len(item.Files) != want || item.Size != int64(10*want) || item.Files["keep.mkv"] == nil {
				t.Fatalf("persisted folder has %d files, size %d, want %d files including keep.mkv", len(item.Files), item.Size, want)
			}
		})
	}
}

func TestDeleteFindsSiblingWrittenWithoutNameIndex(t *testing.T) {
	dir := t.TempDir()
	// Simulate a previous build. Folder metadata is present on disk, but
	// there was no secondary index on it when the record was written.
	old, err := appendstore.Open(filepath.Join(dir, "entries.db"), appendstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	sibling := sharedRelease("previous", "film.mkv")
	data, err := proto.Marshal(EntryToProto(sibling))
	if err != nil {
		t.Fatal(err)
	}
	options := &appendstore.PutOptions{Attributes: map[string]string{
		attributeProtocol: string(sibling.Protocol), attributeName: "shared",
	}}
	if err := old.Put(sibling.InfoHash, data, options); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	s := openTestStorage(t, dir)
	if err := s.AddOrUpdate(sharedRelease("new", "film.mkv")); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("new"); err != nil {
		t.Fatal(err)
	}
	item, err := s.GetEntryItem("shared")
	if err != nil || item.Files["film.mkv"] == nil || item.Files["film.mkv"].InfoHash != "previous" {
		t.Fatalf("lost existing sibling after reopen: %v, %v", item, err)
	}
}

func TestDeletePreservesFolderWhenSiblingUnreadable(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	if err := s.AddOrUpdate(sharedRelease("current", "film.mkv")); err != nil {
		t.Fatal(err)
	}
	sibling := sharedRelease("broken", "film.mkv")
	if err := s.entries.Put("broken", []byte{0xff}, entryPutOptions(sibling)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("current"); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("delete error = %v, want unreadable sibling key", err)
	}
	if _, err := s.Get("current"); err != nil {
		t.Fatal(err)
	}
	item, err := s.GetEntryItem("shared")
	if err != nil || item.Files["film.mkv"] == nil || item.Files["film.mkv"].InfoHash != "current" {
		t.Fatalf("folder changed after failed delete: %v, %v", item, err)
	}
}

func TestIncompleteCatalogScan(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	if err := s.SaveMigrationStatus(&SystemMigrationStatus{}); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.List(nil); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if err := s.entries.Put("broken", []byte{255}, nil); err != nil {
		t.Fatal(err)
	}
	_, err := s.List(nil)
	if err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatal(err)
	}
	if err := s.ForEachBatch(1, func([]*Entry) error { return nil }); err == nil {
		t.Fatal("partial batch accepted")
	}
}

func TestPlacementDeltasPreserveConcurrentChanges(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	var wg sync.WaitGroup
	for _, provider := range []string{"one", "two"} {
		wg.Go(func() {
			e := sharedRelease("hash", "movie")
			e.Providers = map[string]*ProviderEntry{provider: {Provider: provider, ID: "new"}}
			if _, err := s.MergePlacement(provider, e); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := s.DropPlacement("hash", "one", "old"); err != nil {
		t.Fatal(err)
	}
	if e, err := s.Get("hash"); err != nil || len(e.Providers) != 2 {
		t.Fatal(e, err)
	}
	if err := s.DropPlacement("hash", "one", "new"); err != nil {
		t.Fatal(err)
	}
	if e, err := s.Get("hash"); err != nil || len(e.Providers) != 1 || e.Providers["two"] == nil {
		t.Fatal(e, err)
	}
	if err := s.entries.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.DropPlacement("hash", "two", "new"); err == nil {
		t.Fatal("lost write error")
	}
}

func TestRefreshReplacesMissingActiveProvider(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	e := sharedRelease("hash", "movie")
	e.ActiveProvider = "gone"
	e.Providers = map[string]*ProviderEntry{"gone": {Provider: "gone", ID: "old"}, "queued": {Provider: "queued", ID: "pending"}}
	if err := s.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	if err := s.DropPlacement("hash", "gone", "old"); err != nil {
		t.Fatal(err)
	}
	if saved, err := s.Get("hash"); err != nil || saved.ActiveProvider != "" {
		t.Fatal(saved, err)
	}
	e.Providers["ready"] = &ProviderEntry{Provider: "ready", ID: "new", Status: "downloaded"}
	saved, err := s.MergePlacement("ready", e)
	if err != nil || saved.ActiveProvider != "ready" || saved.GetActiveProvider() == nil {
		t.Fatal(saved, err)
	}
}
