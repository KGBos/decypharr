package repair

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/arr/reacquire"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type safeReacquirer struct {
	mu              sync.Mutex
	requests        []reacquire.Request
	libraryRequests []reacquire.LibraryRequest
	reacquire       func(reacquire.Request) (*reacquire.Job, error)
	library         func(reacquire.LibraryRequest) (*reacquire.Job, error)
}

func (s *safeReacquirer) Reacquire(req reacquire.Request) (*reacquire.Job, error) {
	s.mu.Lock()
	s.requests = append(s.requests, req)
	s.mu.Unlock()
	return s.reacquire(req)
}

func (s *safeReacquirer) ReacquireLibraryFile(_ context.Context, req reacquire.LibraryRequest) (*reacquire.Job, error) {
	s.mu.Lock()
	s.libraryRequests = append(s.libraryRequests, req)
	s.mu.Unlock()
	if s.library == nil {
		return nil, errors.New("library recovery unavailable")
	}
	return s.library(req)
}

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

func TestHealBrokenEntryDedupAndSeasonPackBudget(t *testing.T) {
	t.Run("season pack siblings covered by one job do not burn cap or defer", func(t *testing.T) {
		setMaxReacquisitions(t, 1)
		store := newRepairTestStorage(t)
		const entryID = "season-pack-entry"
		entry := &storage.Entry{
			InfoHash: entryID,
			Name:     "Series.Pack",
			Files: map[string]*storage.File{
				"ep1.mkv": {ID: "id-ep1", Name: "ep1.mkv", InfoHash: entryID},
				"ep2.mkv": {ID: "id-ep2", Name: "ep2.mkv", InfoHash: entryID},
			},
		}
		if err := store.AddOrUpdate(entry); err != nil {
			t.Fatal(err)
		}

		reacquirer := &fakeReacquirer{reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
			return &reacquire.Job{
				ID: "pack-job",
				Bindings: []reacquire.Binding{
					{ArrName: "sonarr", ArrFileID: 101, EntryID: entryID, EntryFileID: "id-ep1"},
					{ArrName: "sonarr", ArrFileID: 102, EntryID: entryID, EntryFileID: "id-ep2"},
				},
			}, nil
		}}
		service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
		run := &storage.RepairRun{ID: "run-pack"}
		health := &storage.EntryHealth{
			EntryName: entry.Name, Status: storage.HealthBroken, FileCount: 2, BrokenCount: 2,
			BrokenFiles: []storage.BrokenFile{
				{FileName: "ep1.mkv", InfoHash: entryID, ArrName: "sonarr", ArrFileID: 101},
				{FileName: "ep2.mkv", InfoHash: entryID, ArrName: "sonarr", ArrFileID: 102},
			},
		}
		var statsMu sync.Mutex
		service.healBrokenEntry(t.Context(), run, &statsMu, health)

		if len(reacquirer.requests) != 1 {
			t.Fatalf("reacquire requests = %d, want 1", len(reacquirer.requests))
		}
		if run.Stats.Repaired != 1 || run.Stats.RepairDeferred != 0 {
			t.Fatalf("stats = %#v, want repaired=1 deferred=0", run.Stats)
		}
	})

	t.Run("reused active job releases reservation and preserves LastRepairAt", func(t *testing.T) {
		setMaxReacquisitions(t, 1)
		store := newRepairTestStorage(t)
		const entryID = "reused-entry"
		entry := &storage.Entry{
			InfoHash: entryID,
			Name:     "Reused.Pack",
			Files: map[string]*storage.File{
				"a.mkv": {ID: "id-a", Name: "a.mkv", InfoHash: entryID},
				"b.mkv": {ID: "id-b", Name: "b.mkv", InfoHash: entryID},
			},
		}
		if err := store.AddOrUpdate(entry); err != nil {
			t.Fatal(err)
		}
		reacquirer := &fakeReacquirer{reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
			if req.FileID == "id-a" {
				return &reacquire.Job{ID: "existing-job", Reused: true}, nil
			}
			return &reacquire.Job{ID: "new-job"}, nil
		}}
		service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
		run := &storage.RepairRun{ID: "run-reused"}
		var statsMu sync.Mutex

		health1 := &storage.EntryHealth{
			EntryName: "Entry.One", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
			BrokenFiles: []storage.BrokenFile{{FileName: "a.mkv", InfoHash: entryID, ArrName: "sonarr"}},
		}
		service.healBrokenEntry(t.Context(), run, &statsMu, health1)
		if !health1.LastRepairAt.IsZero() {
			t.Fatal("entry with only reused active job must not set LastRepairAt")
		}

		health2 := &storage.EntryHealth{
			EntryName: "Entry.Two", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
			BrokenFiles: []storage.BrokenFile{{FileName: "b.mkv", InfoHash: entryID, ArrName: "sonarr"}},
		}
		service.healBrokenEntry(t.Context(), run, &statsMu, health2)

		if run.Stats.Repaired != 1 || run.Stats.RepairDeferred != 0 {
			t.Fatalf("stats = %#v, want repaired=1 deferred=0", run.Stats)
		}
		if health2.LastRepairAt.IsZero() {
			t.Fatal("newly queued entry should record LastRepairAt")
		}
	})

	t.Run("duplicate job ID with Reused=false releases reservation", func(t *testing.T) {
		setMaxReacquisitions(t, 2)
		store := newRepairTestStorage(t)
		const entryID = "dup-id-entry"
		entry := &storage.Entry{
			InfoHash: entryID,
			Name:     "Dup.Pack",
			Files: map[string]*storage.File{
				"a.mkv": {ID: "id-a", Name: "a.mkv", InfoHash: entryID},
				"b.mkv": {ID: "id-b", Name: "b.mkv", InfoHash: entryID},
				"c.mkv": {ID: "id-c", Name: "c.mkv", InfoHash: entryID},
			},
		}
		if err := store.AddOrUpdate(entry); err != nil {
			t.Fatal(err)
		}
		reacquirer := &fakeReacquirer{reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
			if req.FileID == "id-c" {
				return &reacquire.Job{ID: "fresh-job"}, nil
			}
			return &reacquire.Job{ID: "shared-job"}, nil
		}}
		service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
		run := &storage.RepairRun{ID: "run-dup-id"}
		var statsMu sync.Mutex

		for _, file := range []string{"a.mkv", "b.mkv", "c.mkv"} {
			h := &storage.EntryHealth{
				EntryName: "Entry-" + file, Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
				BrokenFiles: []storage.BrokenFile{{FileName: file, InfoHash: entryID, ArrName: "sonarr"}},
			}
			service.healBrokenEntry(t.Context(), run, &statsMu, h)
		}
		if run.Stats.Repaired != 2 || run.Stats.RepairDeferred != 0 {
			t.Fatalf("stats = %#v, want repaired=2 deferred=0", run.Stats)
		}
	})
}

func TestHealDanglingArrFilesSharesRunBudget(t *testing.T) {
	setMaxReacquisitions(t, 2)
	store := newRepairTestStorage(t)
	const entryID = "broken-entry"
	if err := store.AddOrUpdate(&storage.Entry{
		InfoHash: entryID,
		Name:     "Broken.Release",
		Files:    map[string]*storage.File{"a.mkv": {ID: "id-a", Name: "a.mkv", InfoHash: entryID}},
	}); err != nil {
		t.Fatal(err)
	}

	reacquirer := &fakeReacquirer{
		reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
			return &reacquire.Job{ID: "entry-job-1"}, nil
		},
		library: func(req reacquire.LibraryRequest) (*reacquire.Job, error) {
			switch req.ArrFileID {
			case 1:
				return &reacquire.Job{ID: "active-lib", Reused: true}, nil
			case 2:
				return nil, errors.New("arr unavailable")
			default:
				return &reacquire.Job{ID: fmt.Sprintf("lib-job-%d", req.ArrFileID)}, nil
			}
		},
	}
	service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
	run := &storage.RepairRun{ID: "run-dangling-cap"}
	var statsMu sync.Mutex
	service.healBrokenEntry(t.Context(), run, &statsMu, &storage.EntryHealth{
		EntryName: "Broken.Release", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
		BrokenFiles: []storage.BrokenFile{{FileName: "a.mkv", InfoHash: entryID, ArrName: "radarr"}},
	})

	dangling := []danglingArrFile{
		{arrName: "sonarr", file: arr.ContentFile{FileId: 1, Path: "/tv/ep1.mkv", IsSymlink: true}},
		{arrName: "sonarr", file: arr.ContentFile{FileId: 2, Path: "/tv/ep2.mkv", IsSymlink: true}},
		{arrName: "sonarr", file: arr.ContentFile{FileId: 3, Path: "/tv/ep3.mkv", IsSymlink: true}},
		{arrName: "sonarr", file: arr.ContentFile{FileId: 4, Path: "/tv/ep4.mkv", IsSymlink: true}},
	}
	service.healDanglingArrFiles(t.Context(), run, dangling, true)

	if run.Stats.Broken != 4 || run.Stats.Repaired != 2 || run.Stats.RepairFailed != 1 || run.Stats.RepairDeferred != 1 {
		t.Fatalf("stats = %#v, want broken=4 repaired=2 failed=1 deferred=1", run.Stats)
	}
	if len(reacquirer.libraryRequests) != 3 {
		t.Fatalf("library requests = %d, want 3 (ep4 deferred without calling reacquirer)", len(reacquirer.libraryRequests))
	}
}

func TestRecheckEntryDropsBudgetAcrossRetries(t *testing.T) {
	setMaxReacquisitions(t, 1)
	store := newRepairTestStorage(t)
	entry := &storage.Entry{
		InfoHash:       "recheck-hash-1",
		Name:           "Movie.Recheck",
		Category:       "radarr",
		Protocol:       config.ProtocolTorrent,
		ActiveProvider: "removed",
		Files: map[string]*storage.File{
			"movie.mkv": {ID: "file-1", Name: "movie.mkv", InfoHash: "recheck-hash-1", Size: 4096},
		},
		Providers: map[string]*storage.ProviderEntry{
			"removed": {Provider: "removed", ID: "old"},
		},
	}
	if err := store.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}

	radarrServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v3/movie" {
			fmt.Fprint(w, `[{"id":9,"title":"Movie.Recheck","movieFile":{"id":77,"path":"/library/Movie.Recheck/movie.mkv","size":4096}}]`)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(radarrServer.Close)

	arrs := arr.New()
	arrs.AddOrUpdate(arr.Arr{
		Name:   "radarr",
		Type:   arr.Radarr,
		Host:   radarrServer.URL,
		Token:  "token",
		Source: arr.SourceAuto,
	})

	var calls atomic.Int32
	reacquirer := &safeReacquirer{reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
		n := calls.Add(1)
		return &reacquire.Job{ID: fmt.Sprintf("recheck-job-%d", n)}, nil
	}}
	backend := &removedProviderBackend{reinsert: func(*storage.Entry) error {
		return errors.New("no replacement")
	}}
	service := New(Dependencies{
		Storage:    store,
		Backend:    backend,
		Arrs:       arrs,
		Reacquirer: reacquirer,
	})

	for attempt := 1; attempt <= 2; attempt++ {
		if _, err := service.RecheckEntry(t.Context(), entry.Name, true); err != nil {
			t.Fatalf("attempt %d RecheckEntry: %v", attempt, err)
		}
		service.runWG.Wait()

		if got := int(calls.Load()); got != attempt {
			t.Fatalf("attempt %d: reacquire calls = %d, want %d", attempt, got, attempt)
		}
		if size := service.budgets.Size(); size != 0 {
			t.Fatalf("attempt %d: budgets map size = %d, want 0", attempt, size)
		}
	}
}

func TestOrderSweepCandidatesAntiStarvation(t *testing.T) {
	store := newRepairTestStorage(t)
	now := time.Now().Truncate(time.Second)

	records := []*storage.EntryHealth{
		{EntryName: "stale-healthy", Status: storage.HealthHealthy, LastCheckedAt: now.Add(-10 * time.Hour)},
		{EntryName: "deferred-broken", Status: storage.HealthBroken, LastCheckedAt: now.Add(-1 * time.Hour)},
		{EntryName: "repaired-newer", Status: storage.HealthBroken, LastCheckedAt: now.Add(-8 * time.Hour), LastRepairAt: now.Add(-2 * time.Hour)},
		{EntryName: "repaired-older", Status: storage.HealthBroken, LastCheckedAt: now.Add(-5 * time.Hour), LastRepairAt: now.Add(-6 * time.Hour)},
	}
	for _, h := range records {
		if err := store.SaveEntryHealth(h); err != nil {
			t.Fatal(err)
		}
	}

	due := map[string]*candidate{
		"never-checked":   {name: "never-checked"},
		"stale-healthy":   {name: "stale-healthy"},
		"deferred-broken": {name: "deferred-broken"},
		"repaired-newer":  {name: "repaired-newer"},
		"repaired-older":  {name: "repaired-older"},
	}
	service := New(Dependencies{Storage: store})
	got := service.orderSweepCandidates(due, true)
	want := []string{"never-checked", "stale-healthy", "deferred-broken", "repaired-older", "repaired-newer"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestHealBrokenEntryConcurrentBudgetRace(t *testing.T) {
	setMaxReacquisitions(t, 5)
	store := newRepairTestStorage(t)
	const total = 20
	healths := make([]*storage.EntryHealth, total)
	for i := range total {
		entryID := fmt.Sprintf("concurrent-entry-%d", i)
		entryName := fmt.Sprintf("Concurrent.%02d", i)
		if err := store.AddOrUpdate(&storage.Entry{
			InfoHash: entryID,
			Name:     entryName,
			Files: map[string]*storage.File{
				"video.mkv": {ID: fmt.Sprintf("file-%d", i), Name: "video.mkv", InfoHash: entryID},
			},
		}); err != nil {
			t.Fatal(err)
		}
		healths[i] = &storage.EntryHealth{
			EntryName: entryName, Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
			BrokenFiles: []storage.BrokenFile{{FileName: "video.mkv", InfoHash: entryID, ArrName: "sonarr"}},
		}
	}

	var nextID atomic.Int32
	reacquirer := &safeReacquirer{reacquire: func(req reacquire.Request) (*reacquire.Job, error) {
		id := nextID.Add(1)
		return &reacquire.Job{ID: fmt.Sprintf("job-%d", id)}, nil
	}}
	service := New(Dependencies{Storage: store, Reacquirer: reacquirer})
	run := &storage.RepairRun{ID: "repair-run-concurrent"}

	var statsMu sync.Mutex
	var wg sync.WaitGroup
	for _, h := range healths {
		wg.Add(1)
		go func(health *storage.EntryHealth) {
			defer wg.Done()
			service.healBrokenEntry(t.Context(), run, &statsMu, health)
		}(h)
	}
	wg.Wait()

	if got := len(reacquirer.requests); got != 5 {
		t.Fatalf("reacquire requests = %d, want 5", got)
	}
	if run.Stats.Repaired != 5 || run.Stats.RepairDeferred != 15 {
		t.Fatalf("stats = %#v, want repaired=5 deferred=15", run.Stats)
	}
}

func TestDiscordContextForDeferred(t *testing.T) {
	base := &storage.RepairRun{
		ID: "run-1", Trigger: storage.RepairTriggerScheduled, Source: "arr", Status: storage.RepairRunCompleted,
		Stats: storage.RepairRunStats{Probed: 10, Broken: 5, Repaired: 2},
	}
	if got := discordContextFor(base); strings.Contains(got, "deferred") {
		t.Fatalf("unexpected deferred text when RepairDeferred == 0: %q", got)
	}
	base.Stats.RepairDeferred = 3
	if got := discordContextFor(base); !strings.Contains(got, "(broken: 5, repaired: 2, deferred: 3)") {
		t.Fatalf("discord context missing deferred count: %q", got)
	}
}
