# Upstream synchronization, October 2026

Merge upstream main `3a0e0e23de153c70b2d441e14a7828b29f6e8391` into fork master `71ece258b2a2728cbd06014a083d194d6b03a00f`. Existing commits remain intact. A future merge should preserve this merge ancestry rather than squash the upstream synchronization.

| Fork fix | Disposition | Result |
| --- | --- | --- |
| Completion reconciliation | Retained | Completed progress plus download-present compensates for stale finished flags. |
| Uncached file materialization | Adapted | Refreshed provider files hydrate queued entries; empty provider metadata preserves known values. |
| Create-array compatibility | Retained | Select matching hash and reject unrelated array entries. |
| CDN cache and expiry | Adapted | Context-aware provider/playback APIs retain CDN cache, expiry eviction and three-hour cap. |
| Backpressure and shared admission | Adapted | Provider lanes share throttle state; downloader local retry yields to shared 429 cooldown. |
| Submission mediation | Adapted | Cancellable calls, dedicated provider lanes and persistent admission/queue state. |
| Requestdl priorities | Adapted | Playback, background downloader and new repair service carry their request classes. |
| Redaction | Retained | Provider error codes and sanitized URLs replace sensitive response logging. |
| Slow-stream recovery | Adapted | Integrates with upstream session ownership, cancellation and rewind. |
| Cache-warm limits | Adapted | Process-wide budget and serial season packs; reads published immutable configuration snapshots. |
| Mount ownership | Adapted | Owned leases and delayed teardown protection retained alongside upstream panic/VFS handling. |
| Torrent deletion | Superseded | Upstream typed control payload and response decoding. |
| Torrent-list freshness/pagination | Superseded | Upstream equivalent fresh paginated list implementation. |
| Provider/cache-check errors | Fixed | HTTP/provider/null/decode failures remain errors, omit unknown verdicts and cannot populate negative cache; typed deterministic miss replaces string matching. |
| STRM action | Superseded | Upstream removes the old action and exports through the dedicated STRM reconciliation service. |
| Configuration and image publishing | Retained | Fork keys/defaults and release workflows remain; the Go validation workflow does not publish. |

## Validation

On macOS with the repository-supported Go 1.26.5:

- `go test -timeout 3m ./...`: passed.
- `go test -race -timeout 3m ./internal/request ./pkg/debrid/account ./pkg/debrid/providers/torbox ./pkg/manager/link ./pkg/mount/dfs/backend/hanwen`: passed.
- `go vet ./...`: passed.
- New queued-entry hydration/metadata regression: passed.
- `npm ci --ignore-scripts` and `npm run minify-js`: passed; generated assets committed.
- Existing shared connection-draining regressions pass on Go 1.26.5. The host's Go 1.27.1 had failed these checks; the supported version is the validation baseline.

Regression coverage includes matching/nonmatching create arrays, stale completion flags, refreshed queued files, expired CDN links, transient failures, long and deadline-less 429s, shared admission, cancellation, slow streams, cache-warm limits, and delayed mount ownership cleanup.

The Linux Go validation job runs the full suite, targeted race tests, vet, the package builds and isolated FUSE lifecycle acceptance when `/dev/fuse` exists. A skipped real-FUSE test is a limitation, not live mount acceptance. No production action or deployment is included. No formal reviewer approval is claimed while the PR is draft.

## Fork slimming, November 2026

Removed the fork's TorBox submission mediator and the shared `/requestdl` budget with priority lanes (playback, background, probe), including the ffprobe probe-lane tagging from #27. The 429 throttle, circuit breaker, gate journal and negative cache stay. Upstream now dedupes queue imports (#440) and resolves CDN links once, which removes most of the traffic both layers were built to shape. The stable mtime fallback from #27 stays.

Two protections from the removed layers are kept in smaller form (review on #30): uncached `createtorrent` calls are paced per API key at `torbox_uncached_create_rate` (default 45/hour, capped at TorBox's 60/hour uncached quota), and consecutive `/requestdl` 5xx responses pause later requests with a jittered exponential backoff (1s doubling, capped at `torbox_backoff_max`).

The `/requestdl` pause is keyed on `torrent_id` (#33), because a dead torrent answers `500 DATABASE_ERROR` on every request and must not stall healthy reads (KGBos/liteflix#1091):

- A 5xx pauses only later requests for the same torrent.
- The whole endpoint pauses only when 4 distinct torrents fail within one minute with no success between them. That minute is counted from each failure, or from the end of the endpoint pause if later, so a sustained outage keeps escalating. Failures spread further apart never add up to an outage.
- A successful resolution clears its own torrent's pause and the endpoint-wide pause and evidence. It does not clear another torrent's pause.

Config keys these features read are now ignored: `requestdl_budget`, `requestdl_ramp_seconds`, `requestdl_freeze_max`, `torbox_submission_enabled`, `torbox_cached_check_rate`, `torbox_max_queue_depth`, `torbox_mediator_ramp_seconds`, `torbox_queue_journal_path`. Unknown keys still load.
