package arr

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCleanupQueueImportsEachDownloadOnce(t *testing.T) {
	// A season pack appears once per episode, all with the same downloadId.
	record := `{"id":%d,"status":"completed","trackedDownloadStatus":"warning","downloadId":"pack-1","statusMessages":[{"title":"Release","messages":["Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible."]}]}`
	records := make([]string, 22)
	for i := range records {
		records[i] = fmt.Sprintf(record, i+1)
	}

	var lookups atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			_, _ = fmt.Fprintf(w, `{"totalRecords":%d,"records":[%s]}`, len(records), strings.Join(records, ","))
		case "GET /api/v3/manualimport":
			lookups.Add(1)
			_, _ = fmt.Fprint(w, `[]`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if got := lookups.Load(); got != 1 {
		t.Fatalf("manual import lookups = %d, want 1", got)
	}
}

func TestCleanupQueueBacksOffWhenNothingIsImportable(t *testing.T) {
	// A partial season pack: every file is imported, but Sonarr keeps the item
	// queued because the pack lacks some episodes it expected.
	queue := `{"totalRecords":1,"records":[{"id":1,"status":"completed","trackedDownloadStatus":"warning","downloadId":"pack-1","statusMessages":[{"title":"Release","messages":["Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible."]}]}]}`
	var queued atomic.Bool
	queued.Store(true)
	var lookups, posts atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			if queued.Load() {
				_, _ = fmt.Fprint(w, queue)
			} else {
				_, _ = fmt.Fprint(w, `{"totalRecords":0,"records":[]}`)
			}
		case "GET /api/v3/manualimport":
			lookups.Add(1)
			_, _ = fmt.Fprint(w, `[{"path":"/downloads/Pack/S05E01.mkv","series":{"id":7},"episodes":[{"id":1}],"quality":{"quality":{"id":3}},"rejections":[{"reason":"Episode file already imported","type":"permanent"}]}]`)
		case "POST /api/v3/command":
			posts.Add(1)
			w.WriteHeader(http.StatusCreated)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	for range 3 {
		if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
			t.Fatal(err)
		}
	}
	if got := lookups.Load(); got != 1 {
		t.Fatalf("manual import lookups = %d, want 1 (backed off after the first)", got)
	}
	if got := posts.Load(); got != 0 {
		t.Fatalf("command submissions = %d, want 0", got)
	}

	// Once the item leaves the queue its backoff is forgotten, so a later
	// re-grab with the same downloadId is tried straight away.
	queued.Store(false)
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	queued.Store(true)
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("manual import lookups = %d, want 2 after the item left and returned", got)
	}
}

// blocklistArr is a fake Sonarr with one queued download.
type blocklistArr struct {
	queue        atomic.Value // string: the queue's records
	candidates   string
	removed      atomic.Int64
	imports      atomic.Int64
	lastQuery    atomic.Value
	lookupStatus atomic.Int64
}

func newBlocklistArr(t *testing.T, records, candidates string) (*blocklistArr, *Service) {
	t.Helper()
	fake := &blocklistArr{candidates: candidates}
	fake.queue.Store(records)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			records := fake.queue.Load().(string)
			total := strings.Count(records, `"downloadId"`)
			_, _ = fmt.Fprintf(w, `{"totalRecords":%d,"records":[%s]}`, total, records)
		case "GET /api/v3/manualimport":
			if status := fake.lookupStatus.Load(); status != 0 {
				w.WriteHeader(int(status))
				return
			}
			_, _ = fmt.Fprint(w, fake.candidates)
		case "POST /api/v3/command":
			fake.imports.Add(1)
			w.WriteHeader(http.StatusCreated)
		case "DELETE /api/v3/queue/bulk":
			fake.removed.Add(1)
			fake.lastQuery.Store(r.URL.Query().Get("skipRedownload"))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return fake, testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
}

func queueRecord(id int, status, message string) string {
	return fmt.Sprintf(`{"id":%d,"title":"Release","status":%q,"trackedDownloadStatus":"warning","downloadId":"pack-1","statusMessages":[{"title":"Release","messages":[%q]}]}`, id, status, message)
}

func cleanup(t *testing.T, s *Service) {
	t.Helper()
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
}

// expireWait makes the download's problem look older than the grace period.
func expireWait(t *testing.T, s *Service) {
	t.Helper()
	s.importMu.Lock()
	defer s.importMu.Unlock()
	key := importBackoffKey("arr", "pack-1")
	wait, ok := s.blocklistWaits[key]
	if !ok {
		t.Fatal("no wait recorded for the download")
	}
	wait.since = wait.since.Add(-blocklistGrace)
	s.blocklistWaits[key] = wait
}

const (
	importable = `[{"path":"/downloads/Pack/S05E04.mkv","series":{"id":7},"episodes":[{"id":4}],"quality":{"quality":{"id":3}}}]`
	rejected   = `[{"path":"/downloads/Pack/S05E04.mkv","series":{"id":7},"episodes":[{"id":4}],"quality":{"quality":{"id":3}},"rejections":[{"reason":"Not an upgrade","type":"permanent"}]}]`
)

func TestCleanupQueueRetriesImportBeforeBlocklisting(t *testing.T) {
	message := "One or more episodes expected in this release were not imported or missing from the release"
	fake, s := newBlocklistArr(t, queueRecord(1, "completed", message)+","+queueRecord(2, "completed", message), importable)

	cleanup(t, s)
	cleanup(t, s)
	if fake.removed.Load() != 0 || fake.imports.Load() != 0 {
		t.Fatalf("removed %d, imports %d during the grace period, want 0 and 0", fake.removed.Load(), fake.imports.Load())
	}

	expireWait(t, s)
	cleanup(t, s)
	cleanup(t, s)
	if fake.removed.Load() != 0 || fake.imports.Load() != 1 {
		t.Fatalf("removed %d, imports %d after the grace period, want 0 and 1", fake.removed.Load(), fake.imports.Load())
	}

	// The retry did not help, so the release goes after a second wait.
	expireWait(t, s)
	cleanup(t, s)
	if fake.removed.Load() != 1 || fake.imports.Load() != 1 {
		t.Fatalf("removed %d, imports %d after the retry, want 1 and 1", fake.removed.Load(), fake.imports.Load())
	}
	if got := fake.lastQuery.Load(); got != "false" {
		t.Fatalf("skipRedownload = %v, want false so the Arr searches again", got)
	}
}

func TestCleanupQueueBlocklistsAfterGraceWhenNothingIsImportable(t *testing.T) {
	fake, s := newBlocklistArr(t, queueRecord(1, "completed", "No files found are eligible for import in /downloads/Pack"), rejected)
	cleanup(t, s)
	expireWait(t, s)
	cleanup(t, s)
	if fake.removed.Load() != 1 || fake.imports.Load() != 0 {
		t.Fatalf("removed %d, imports %d, want 1 and 0", fake.removed.Load(), fake.imports.Load())
	}
}

func TestCleanupQueueKeepsDownloadOnLookupFailure(t *testing.T) {
	fake, s := newBlocklistArr(t, queueRecord(1, "completed", "No files found are eligible for import in /downloads/Pack"), "[]")
	fake.lookupStatus.Store(http.StatusServiceUnavailable)
	cleanup(t, s)
	expireWait(t, s)
	cleanup(t, s)
	cleanup(t, s)
	if got := fake.removed.Load(); got != 0 {
		t.Fatalf("DELETE requests after lookup failure = %d, want 0", got)
	}

	fake.lookupStatus.Store(0)
	expireWait(t, s)
	cleanup(t, s)
	if got := fake.removed.Load(); got != 1 {
		t.Fatalf("DELETE requests after successful empty lookup = %d, want 1", got)
	}
}

func TestCleanupQueueNeverImportsWhatARuleRejects(t *testing.T) {
	// "Unable to parse download" is not about readable files, so the import must
	// not be retried even though the Arr offers a file.
	fake, s := newBlocklistArr(t, queueRecord(1, "completed", "Unable to parse download"), importable)
	cleanup(t, s)
	expireWait(t, s)
	cleanup(t, s)
	if fake.removed.Load() != 1 || fake.imports.Load() != 0 {
		t.Fatalf("removed %d, imports %d, want 1 and 0", fake.removed.Load(), fake.imports.Load())
	}
}

func TestCleanupQueueBlocklistsFailedDownloadsAtOnce(t *testing.T) {
	fake, s := newBlocklistArr(t, queueRecord(1, "failed", "Download failed"), importable)
	cleanup(t, s)
	if fake.removed.Load() != 1 {
		t.Fatalf("removed %d, want 1", fake.removed.Load())
	}
}

func TestCleanupQueueWaitSurvivesAFlickeringWarning(t *testing.T) {
	problem := queueRecord(1, "completed", "Unable to parse download")
	fake, s := newBlocklistArr(t, problem, importable)
	cleanup(t, s)
	expireWait(t, s)

	fake.queue.Store(`{"id":1,"title":"Release","status":"completed","trackedDownloadStatus":"ok","downloadId":"pack-1"}`)
	cleanup(t, s)
	fake.queue.Store(problem)
	cleanup(t, s)
	if fake.removed.Load() != 1 {
		t.Fatalf("removed %d, want 1: the wait must not start over while the download is queued", fake.removed.Load())
	}

	// Once it has left the queue, a new grab of the same release waits again.
	fake.queue.Store("")
	cleanup(t, s)
	fake.queue.Store(problem)
	cleanup(t, s)
	if fake.removed.Load() != 1 {
		t.Fatalf("removed %d, want 1: a new grab gets its own grace period", fake.removed.Load())
	}
}
