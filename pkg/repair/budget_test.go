package repair

import (
	"errors"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr/reacquire"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func setMaxReacquisitions(t *testing.T, limit int) {
	t.Helper()
	if _, err := config.Update(func(c *config.Config) error {
		c.Repair.MaxReacquisitionsPerRun = limit
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = config.Update(func(c *config.Config) error {
			c.Repair.MaxReacquisitionsPerRun = 0
			return nil
		})
	})
}

func TestHealBrokenEntryStopsAtReacquisitionCap(t *testing.T) {
	setMaxReacquisitions(t, 2)
	store := newRepairTestStorage(t)
	const entryID = "torrent-entry-cap"
	files := []string{"a.mkv", "b.mkv", "c.mkv", "d.mkv"}
	entry := &storage.Entry{InfoHash: entryID, Name: "Series.Cap", Files: map[string]*storage.File{}}
	broken := make([]storage.BrokenFile, 0, len(files))
	for _, name := range files {
		entry.Files[name] = &storage.File{ID: "id-" + name, Name: name, InfoHash: entryID}
		broken = append(broken, storage.BrokenFile{FileName: name, InfoHash: entryID, ArrName: "sonarr"})
	}
	if err := store.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}

	// The first attempt fails; a failure must not use up the budget.
	reacquirer := &fakeReacquirer{reacquire: func(request reacquire.Request) (*reacquire.Job, error) {
		if request.FileID == "id-a.mkv" {
			return nil, errors.New("queue unavailable")
		}
		return &reacquire.Job{ID: "job-" + request.FileID}, nil
	}}
	service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
	run := &storage.RepairRun{ID: "repair-run-cap"}
	health := &storage.EntryHealth{
		EntryName: entry.Name, Status: storage.HealthBroken,
		FileCount: len(files), BrokenCount: len(files), BrokenFiles: broken,
	}

	var statsMu sync.Mutex
	service.healBrokenEntry(t.Context(), run, &statsMu, health)

	if got := len(reacquirer.requests); got != 3 {
		t.Fatalf("reacquire requests = %d, want 3 (1 failed + 2 within the cap)", got)
	}
	if run.Stats.Repaired != 2 || run.Stats.RepairFailed != 1 || run.Stats.RepairDeferred != 1 {
		t.Fatalf("repair stats = %#v, want repaired 2, failed 1, deferred 1", run.Stats)
	}

	// A second entry in the same run gets nothing: the budget is spent.
	health2 := &storage.EntryHealth{
		EntryName: entry.Name, Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
		BrokenFiles: []storage.BrokenFile{{FileName: "b.mkv", InfoHash: entryID, ArrName: "sonarr"}},
	}
	service.healBrokenEntry(t.Context(), run, &statsMu, health2)
	if got := len(reacquirer.requests); got != 3 {
		t.Fatalf("reacquire requests after cap = %d, want 3", got)
	}
	if run.Stats.RepairDeferred != 2 {
		t.Fatalf("deferred = %d, want 2", run.Stats.RepairDeferred)
	}
	if !health2.LastRepairAt.IsZero() {
		t.Fatal("a fully deferred entry must not record LastRepairAt")
	}

	// A new run starts with a fresh budget.
	service.dropBudget(run)
	run2 := &storage.RepairRun{ID: "repair-run-cap-2"}
	service.healBrokenEntry(t.Context(), run2, &statsMu, health2)
	if run2.Stats.Repaired != 1 || run2.Stats.RepairDeferred != 0 {
		t.Fatalf("second run stats = %#v, want repaired 1", run2.Stats)
	}
}

func TestReacquireBudgetZeroMeansNoCap(t *testing.T) {
	b := &reacquireBudget{limit: 0}
	for range 100 {
		if !b.take() {
			t.Fatal("a zero limit must never refuse")
		}
	}
	var nilBudget *reacquireBudget
	if !nilBudget.take() {
		t.Fatal("a nil budget must never refuse")
	}
}
