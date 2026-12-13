package storage

import (
	"fmt"
	"sync"
	"testing"
)

// Run with -race. Listing and counting share the same key-order cache, which
// has to be rebuilt on the first scan after a write.
func TestConcurrentQueueScans(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	const count = 128
	for i := range count {
		if err := s.AddQueue(&Entry{InfoHash: fmt.Sprint(i), Name: "release", State: EntryStateDownloading}); err != nil {
			t.Fatal(err)
		}
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				if n := s.CountQueuedByState(EntryStateDownloading); n != count {
					t.Errorf("count = %d, want %d", n, count)
				}
				return
			}
			if rows, err := s.FilterQueued(nil); err != nil || len(rows) != count {
				t.Errorf("list returned %d rows, %v", len(rows), err)
			}
		})
	}
	close(start)
	wg.Wait()
}

func TestQueueScanPermitsNestedScan(t *testing.T) {
	s := openTestStorage(t, t.TempDir())
	if rows, err := s.FilterQueued(nil); err != nil || len(rows) != 0 {
		t.Fatalf("empty listing = %v, %v", rows, err)
	}
	if err := s.AddQueue(&Entry{InfoHash: "one", Name: "release", State: EntryStateDownloading}); err != nil {
		t.Fatal(err)
	}
	rows, err := s.FilterQueued(func(e *Entry) bool {
		return s.CountQueuedByState(e.State) == 1
	})
	if err != nil || len(rows) != 1 {
		t.Fatalf("nested listing = %v, %v", rows, err)
	}
}
