package arr

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

type QueueAction string

const (
	QueueActionNone              QueueAction = ""
	QueueActionImport            QueueAction = "import"
	QueueActionBlocklist         QueueAction = "blacklist"
	QueueActionBlocklistResearch QueueAction = "blacklist_research"
)

type QueueResponseScheme struct {
	Page          int           `json:"page"`
	PageSize      int           `json:"pageSize"`
	SortKey       string        `json:"sortKey"`
	SortDirection string        `json:"sortDirection"`
	TotalRecords  int           `json:"totalRecords"`
	Records       []QueueSchema `json:"records"`
}

type QueueSchema struct {
	SeriesId              int    `json:"seriesId"`
	EpisodeId             int    `json:"episodeId"`
	SeasonNumber          int    `json:"seasonNumber"`
	Title                 string `json:"title"`
	Status                string `json:"status"`
	TrackedDownloadStatus string `json:"trackedDownloadStatus"`
	TrackedDownloadState  string `json:"trackedDownloadState"`
	StatusMessages        []struct {
		Title    string   `json:"title"`
		Messages []string `json:"messages"`
	} `json:"statusMessages"`
	DownloadId                          string `json:"downloadId"`
	Protocol                            string `json:"protocol"`
	DownloadClient                      string `json:"downloadClient"`
	DownloadClientHasPostImportCategory bool   `json:"downloadClientHasPostImportCategory"`
	Indexer                             string `json:"indexer"`
	OutputPath                          string `json:"outputPath"`
	EpisodeHasFile                      bool   `json:"episodeHasFile"`
	Id                                  int    `json:"id"`
}

// catalogMatchers are the predicates for the built-in cleanup rules, keyed by
// config.QueueCleanupRule.ID. text is the lowercased join of a queue item's
// status message titles and messages.
var catalogMatchers = map[string]func(item QueueSchema, text string) bool{
	"failed_download": func(item QueueSchema, _ string) bool {
		return strings.EqualFold(item.Status, "failed")
	},
	"title_mismatch": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "title mismatch")
	},
	"matched_by_id": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "matched to") && strings.Contains(text, "by id")
	},
	"unable_to_parse": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "unable to parse download")
	},
	"no_eligible_files": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "no files found are eligible")
	},
	"episodes_missing": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not imported or missing from the release")
	},
	"file_empty": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "file is empty")
	},
	"invalid_local_path": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "is not a valid local path")
	},
	"not_grabbed": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not in a category")
	},
}

func (s *Service) Queue(ctx context.Context, name string) ([]QueueSchema, error) {
	instance, err := s.instance(name)
	if err != nil {
		return nil, err
	}

	items := make([]QueueSchema, 0)
	for page := 1; ; page++ {
		query := url.Values{"page": {strconv.Itoa(page)}, "pageSize": {"200"}}
		var response QueueResponseScheme
		resp, err := s.get(ctx, instance, "api/v3/queue?"+query.Encode(), &response)
		if err != nil {
			return items, err
		}
		if err := expectStatus(resp, http.StatusOK); err != nil {
			return items, err
		}

		items = append(items, response.Records...)
		if len(response.Records) == 0 || len(items) >= response.TotalRecords {
			return items, nil
		}
	}
}

// CleanupQueue applies the configured cleanup rules to one instance's queue.
func (s *Service) CleanupQueue(ctx context.Context, name string) error {
	items, err := s.Queue(ctx, name)
	if err != nil {
		return err
	}

	rules := config.Get().QueueCleanup.Rules
	var problems []*queueProblem
	byDownload := make(map[string]*queueProblem)
	var manualImports []string
	for _, item := range items {
		rule, ok := matchQueueRule(item, rules)
		if !ok {
			continue
		}
		switch action := QueueAction(rule.Action); action {
		case QueueActionBlocklist, QueueActionBlocklistResearch:
			// Sonarr lists a season pack once per episode, all sharing one downloadId.
			key := queueDownloadKey(item)
			problem, ok := byDownload[key]
			if !ok {
				problem = &queueProblem{key: key, downloadID: item.DownloadId, title: item.Title}
				byDownload[key] = problem
				problems = append(problems, problem)
			}
			problem.items = append(problem.items, queueProblemItem{id: item.Id, rule: rule})
		case QueueActionImport:
			if !slices.Contains(manualImports, item.DownloadId) {
				manualImports = append(manualImports, item.DownloadId)
			}
		}
	}

	s.pruneBlocklistWaits(name, items)
	for _, problem := range problems {
		if s.readyToBlocklist(ctx, name, problem) {
			s.blocklistDownload(ctx, name, problem)
		}
	}
	s.pruneImportBackoff(name, manualImports)
	for _, downloadID := range manualImports {
		if s.importBackedOff(name, downloadID) {
			continue
		}
		err := s.ManualImport(ctx, name, downloadID)
		switch {
		case err == nil:
		case errors.Is(err, ErrNothingToImport), errors.Is(err, ErrIncompleteCandidate):
			// Retrying every pass changes nothing and costs the Arr a full
			// manual import scan of the download each time.
			s.backOffImport(name, downloadID)
			s.logger.Info().Err(err).Str("arr", name).Str("download_id", downloadID).
				Dur("retry_in", importBackoff).Msg("Queue cleanup: nothing importable, backing off")
		default:
			s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: manual import failed")
		}
	}
	return nil
}

// blocklistGrace is how long a problem has to last before queue cleanup
// blocklists the download. A file on a newly added debrid download can fail to
// read for a few minutes, and the Arr reports that like a bad release.
const blocklistGrace = 15 * time.Minute

// queueProblem is one download that cleanup rules want blocklisted.
type queueProblem struct {
	key        string
	downloadID string
	title      string
	items      []queueProblemItem
}

type queueProblemItem struct {
	id   int
	rule config.QueueCleanupRule
}

// failed reports whether the Arr gave up on the download itself, which waiting
// cannot fix.
func (p *queueProblem) failed() bool {
	return slices.ContainsFunc(p.items, func(item queueProblemItem) bool {
		return item.rule.ID == "failed_download"
	})
}

// retryable reports whether every rule that matched is about files the Arr
// could not use, so importing again may work. Other rules can flag a release
// as the wrong one, and an import would then do what the rule should prevent.
func (p *queueProblem) retryable() bool {
	return p.downloadID != "" && !slices.ContainsFunc(p.items, func(item queueProblemItem) bool {
		switch item.rule.ID {
		case "no_eligible_files", "episodes_missing", "file_empty":
			return false
		}
		return true
	})
}

// blocklistWait is when a download's problem was first seen, or last retried.
type blocklistWait struct {
	since   time.Time
	retried bool
}

func queueDownloadKey(item QueueSchema) string {
	if item.DownloadId != "" {
		return item.DownloadId
	}
	return "item:" + strconv.Itoa(item.Id)
}

// readyToBlocklist reports whether a problem has lasted long enough to act on.
// A submitted import gets another grace period to finish. An inconclusive
// attempt gets another grace period before the next attempt.
func (s *Service) readyToBlocklist(ctx context.Context, name string, problem *queueProblem) bool {
	if problem.failed() {
		return true
	}

	key := importBackoffKey(name, problem.key)
	s.importMu.Lock()
	wait, seen := s.blocklistWaits[key]
	if !seen {
		wait = blocklistWait{since: time.Now()}
		s.setBlocklistWait(key, wait)
	}
	s.importMu.Unlock()
	if time.Since(wait.since) < blocklistGrace {
		return false
	}
	if wait.retried || !problem.retryable() {
		return true
	}

	err := s.ManualImport(ctx, name, problem.downloadID)
	nothingToImport := errors.Is(err, ErrNothingToImport)
	s.importMu.Lock()
	s.setBlocklistWait(key, blocklistWait{since: time.Now(), retried: err == nil || nothingToImport})
	s.importMu.Unlock()
	if nothingToImport {
		return true
	}
	if err != nil {
		s.logger.Debug().Err(err).Str("arr", name).Str("release", problem.title).
			Msg("Queue cleanup: deferring blocklist after import retry error")
		return false
	}
	s.logger.Info().Str("arr", name).Str("release", problem.title).
		Dur("wait", blocklistGrace).Msg("Queue cleanup: retried the import before blocklisting")
	return false
}

// setBlocklistWait needs importMu held.
func (s *Service) setBlocklistWait(key string, wait blocklistWait) {
	if s.blocklistWaits == nil {
		s.blocklistWaits = make(map[string]blocklistWait)
	}
	s.blocklistWaits[key] = wait
}

// pruneBlocklistWaits forgets downloads of this Arr that left the queue. One
// that is still queued keeps its first-seen time even while no rule matches,
// because the warning comes and goes as the Arr retries the import.
func (s *Service) pruneBlocklistWaits(name string, items []QueueSchema) {
	queued := make(map[string]bool, len(items))
	for _, item := range items {
		queued[importBackoffKey(name, queueDownloadKey(item))] = true
	}
	s.importMu.Lock()
	defer s.importMu.Unlock()
	prefix := name + "\x00"
	for key := range s.blocklistWaits {
		if strings.HasPrefix(key, prefix) && !queued[key] {
			delete(s.blocklistWaits, key)
		}
	}
}

// blocklistDownload removes and blocklists the download's flagged queue items,
// and logs which rule asked for it.
func (s *Service) blocklistDownload(ctx context.Context, name string, problem *queueProblem) {
	for _, action := range []QueueAction{QueueActionBlocklistResearch, QueueActionBlocklist} {
		var ids []int
		var matched []string
		for _, item := range problem.items {
			if QueueAction(item.rule.Action) != action {
				continue
			}
			ids = append(ids, item.id)
			label := item.rule.ID
			if label == "" {
				label = item.rule.Match
			}
			if !slices.Contains(matched, label) {
				matched = append(matched, label)
			}
		}
		if len(ids) == 0 {
			continue
		}
		event := s.logger.Info()
		message := "Queue cleanup: removed and blocklisted"
		if err := s.removeQueueItems(ctx, name, ids, action == QueueActionBlocklist); err != nil {
			event = s.logger.Error().Err(err)
			message = "Queue cleanup: blocklist failed"
		}
		event.Str("arr", name).Str("release", problem.title).Str("download_id", problem.downloadID).
			Strs("rules", matched).Str("action", string(action)).Int("items", len(ids)).Msg(message)
	}
}

// importBackoff is how long queue cleanup leaves a download alone after a
// manual import found nothing it could submit.
const importBackoff = 6 * time.Hour

func importBackoffKey(name, downloadID string) string {
	return name + "\x00" + downloadID
}

func (s *Service) importBackedOff(name, downloadID string) bool {
	s.importMu.Lock()
	defer s.importMu.Unlock()
	until, ok := s.importBackoff[importBackoffKey(name, downloadID)]
	return ok && time.Now().Before(until)
}

func (s *Service) backOffImport(name, downloadID string) {
	s.importMu.Lock()
	defer s.importMu.Unlock()
	if s.importBackoff == nil {
		s.importBackoff = make(map[string]time.Time)
	}
	s.importBackoff[importBackoffKey(name, downloadID)] = time.Now().Add(importBackoff)
}

// pruneImportBackoff forgets downloads of this Arr that left the queue.
func (s *Service) pruneImportBackoff(name string, queued []string) {
	s.importMu.Lock()
	defer s.importMu.Unlock()
	prefix := name + "\x00"
	for key := range s.importBackoff {
		if strings.HasPrefix(key, prefix) && !slices.Contains(queued, strings.TrimPrefix(key, prefix)) {
			delete(s.importBackoff, key)
		}
	}
}

// matchQueueRule finds the rule that decides what happens to one queue item.
// Only failed items and those flagged warning or error are considered, and the
// first matching rule wins, even when its action is to do nothing.
func matchQueueRule(item QueueSchema, rules []config.QueueCleanupRule) (config.QueueCleanupRule, bool) {
	status := strings.ToLower(item.TrackedDownloadStatus)
	if !strings.EqualFold(item.Status, "failed") && status != "warning" && status != "error" {
		return config.QueueCleanupRule{}, false
	}

	var builder strings.Builder
	for _, message := range item.StatusMessages {
		builder.WriteString(message.Title)
		builder.WriteByte(' ')
		builder.WriteString(strings.Join(message.Messages, " "))
		builder.WriteByte(' ')
	}
	text := strings.ToLower(builder.String())

	for _, rule := range rules {
		matched := false
		if rule.ID != "" {
			if match, ok := catalogMatchers[rule.ID]; ok {
				matched = match(item, text)
			}
		} else if needle := strings.ToLower(strings.TrimSpace(rule.Match)); needle != "" {
			matched = strings.Contains(text, needle)
		}
		if matched {
			return rule, true
		}
	}
	return config.QueueCleanupRule{}, false
}

// removeQueueItems blocklists and removes queue items. skipRedownload keeps the
// Arr from searching for a replacement.
func (s *Service) removeQueueItems(ctx context.Context, name string, ids []int, skipRedownload bool) error {
	instance, err := s.instance(name)
	if err != nil {
		return err
	}
	query := url.Values{
		"removeFromClient": {"true"},
		"blocklist":        {"true"},
		"skipRedownload":   {strconv.FormatBool(skipRedownload)},
		"changeCategory":   {"false"},
	}
	payload := struct {
		Ids []int `json:"ids"`
	}{Ids: ids}

	resp, err := s.mutate(ctx, instance, http.MethodDelete, "api/v3/queue/bulk?"+query.Encode(), payload, nil)
	if err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	if err := expectSuccess(resp); err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	return nil
}
