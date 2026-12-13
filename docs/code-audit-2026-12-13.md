# Decypharr code audit · 13 December 2026

Reviewed KGBos/decypharr at `b21e9a3a2e629e570f4f72789fc4d31899d95c02` as an independent project. Evidence comes from source, dependencies, tests and local experiments. References below use symbols or baseline locations. Impact reflects severity, reach and how easily the user can recover. The first six fixes were reproduced locally. The follow-up addresses the six remaining code paths with local regressions. The middle column describes the original behavior. No production incident rate is implied.

**Keep a single Go service. Make the catalog the authority for file identity, make provider refreshes explicitly describe completeness, and make every derived view safe to rebuild.** The most expensive failures happen when queue cleanup, a partial provider response or an incomplete scan is treated as authority to delete something.

## Ranked findings

| Rank | Impact and evidence | Disposition and proof or next test |
|---|---|---|
| 1 | **Local data loss.** In `pkg/manager/downloader.go`, the no-action completion path requested file deletion despite creating no output. The watch importer uses this mode. An empty or dot release name could also resolve to the entire category in `queue.go`. | **Fixed** in `380d4f106`. Separate queue removal from file removal. Confine recursive cleanup below the save directory. Real temporary files survive completion, bulk NZB cleanup and invalid names. Explicit ordinary deletion still works. This still trusts the configured save directory and assumes ownership of matching paths for actions that create output. |
| 2 | **Catalog loss on partial refresh.** Real-Debrid pagination advanced by completed results. DebridLink could mistake a page of unfinished jobs for the end. Premiumize detail failures looked like a complete list. A capped response could evict the only placement or silently remove a backup. | **Fixed** in `084582f5d`. Count raw rows, propagate partial results and suppress pruning on known incomplete inventories. Adapter HTTP fixtures and `TestRefreshOnlyPrunesOnCompleteInventory` exercise missing, secondary, capped and complete cases. A full list still prunes. A provider silently omitting rows remains undetectable. |
| 3 | **Service crash on restart.** An interrupted downloading NZB could survive a configuration change. `restoreActiveDownloadJobs` left it for the poller, whose worker called `GetNZBHeader` on a nil client. The regression crashed the test process. | **Fixed** in `737415bc6`. Skip active NZBs until a client exists. `TestRestoredDownloadWaitsForUsenet` verifies progress survives and the next poll observes a provider failure. Queued submissions follow their existing separate restoration policy. |
| 4 | **Persistent missing or ghost files.** Provider workers and up to ten deletion workers independently rewrote the shared folder record. With 16 parallel writes and one existing file, one reopen showed 3 of 17 files. Parallel deletion left 15 instead of 1. Each delete also copied metadata for the entire catalog. | **Fixed for storage mutations** in `d6ddf499c`. Serialize catalog writers, index the existing folder attribute on entries only and fail before deletion on unreadable siblings. Tested parallel add/delete after reopen and a store created without the index. The lock adds writer contention and cannot provide crash atomicity across buckets or fix stale caller snapshots. |
| 5 | **Concurrent queue reads race.** Listing and counting after a write reproduced a race in appendstore v0.6.0. Its `Store.ForEach` holds a read lock while `index.KeysSortedByOffset` rebuilds shared state. | **Fixed** in `abc1db0ee` for the five storage buckets. Serialize scan startup until the first callback, including empty and failed scans. Concurrent count/filter and nested scans passed repeated race testing. Recheck the workaround on dependency updates. |
| 6 | **Exports can disappear after a failed scan.** `pkg/storage/entry.go` List, ForEach and ForEachBatch silently skip invalid protobufs. `pkg/strm/reconcile.go` Sweep treats absent paths as stale and ignores the walk result. A failed ID backfill returns no targets. Even if replacement writes fail, syncEntry calls removeStale. | **Fixed** in `8c667df44` and `b0ecdf68f`. Scans exclude migration status and report the corrupt key. Full sweeps publish before pruning, serialize with async exports and skip deletion on failures or cancellation. Tests cover corrupt data, cancellation, a blocked replacement and preservation of earlier entries. Filesystem changes outside the service remain possible. |
| 7 | **Lost provider updates and hidden write failures.** In `pkg/manager/torrent.go`, singleflight is per provider. Two providers can read the same hash, independently change it and save stale copies. Detection decodes the entire catalog per provider. Deletion and write errors can be logged while refresh reports success. After the first write error, runBatchWriter skips flushes but keeps appending. | **Fixed** in `7ba4e3b74` and `2d81e69f6`. Workers commit one provider delta against the latest row under the catalog lock. Removal checks the observed provider ID. The retaining batch writer is gone. Tests exercise concurrent merges, stale removal, store failure and worker error reporting. Detecting missing secondary placements still requires a catalog scan per provider. |
| 8 | **Incorrect media bytes.** `pkg/manager/session.go` openInner accepts any 206 without checking the returned offset. Read checks EOF before reading but passes the entire buffer. `pkg/server/webdav/stream.go` can redirect a ranged archive member to the whole object. Real-Debrid's archive handling creates such subranges. | **Fixed** in `0d8885f99`. Check the physical start of 206 responses, clamp logical reads, and proxy archive members even in redirect mode. A local HTTP fixture sends adjacent data and an incorrect resume offset. Servers omitting Content-Range on a 206 now fail explicitly. |
| 9 | **Local NZB reconstruction can exhaust memory or report a short output as complete.** `pkg/usenet/download.go` buffers later segments in pendingSegments behind a stalled first segment. It truncates excess bytes but does not verify short data, short successful writes or the final length before logging success. Streaming has its own segment reader in `pkg/usenet/fs/reader`. | **Fixed** in `82a5d14d7`. A sliding window advances on ordered writes. Short articles, invalid slices, failed writes and incorrect final length fail the download. Encrypted files use the playback reader and its streaming priorities. Tests stall the first article, verify the fetch bound and ordered slices, and inject truncation and a short writer. A live encrypted archive remains an integration test. |
| 10 | **Quadratic placement serialization.** `Entry.AddUsenetProvider` stored the same full file map under every filename and under usenet. Encoding copied it each time. RemoveTorrentPlacements could repeat the same deletion. This affects populated manifests such as `fixNZBFileSizes`. Initial parsing commonly has no files yet. | **Fixed** in `b3cd2a7ec`. Store one provider and discard exact legacy filename aliases on read. Old rows shrink on subsequent save. Tests retain distinct placements and handle a missing canonical record. Existing large records still cost memory to unmarshal initially. |
| 11 | **Restart lifecycle.** `pkg/manager/manager.go` Stop joins download tasks, but initial account and link refreshes in workers.go run independently. Reset reuses the manager, swaps storage and clients, and leaves queueRestored set from the previous run. The processing timeout is calculated in New. | **Fixed for initial workers** in `722c7442b`. Track account, link and inventory work including the startup sweep through shutdown. Reset the restoration flag and recalculate the processing timeout. A blocked task test verifies cancellation, joining and new settings. Provider methods without cancellation can delay shutdown until they return. |
| 12 | **Polling and listing cost.** `pkg/server/api.go` handleGetTorrents loads and sorts the whole queue, then filters and sorts again before pagination. Descending order negates a less-than result, which returns true for ties. `pkg/manager/entry.go` repeats metadata scans and name deduplication across groups. | **Fixed** in `84eb8db05`. Filter during queue enumeration, sort matches once and break ties by hash. Built-in, provider and virtual views share a single listing implementation. Invalidate cached children after file removal. Tests cover every sort field in both directions, shared folder deduplication and deletion. Queue enumeration still decodes each row and uncached views still scan metadata. |

## What the service should look like

Today `main.go` and `cmd/decypharr` start the service. The web UI, API, qBittorrent and SABnzbd adapters and watch ingestion feed manager jobs. Queue rows survive process restarts. Debrid adapters and NNTP processing supply placements and manifests. The manager coordinates local actions, repair, Arr recovery, caching, link refresh and playback. Mounts, WebDAV, STRM, NFS and SMB expose overlapping views. The key boundaries should follow the state that must stay consistent.

| Boundary | Responsibility and change |
|---|---|
| Startup and adapters | Let the command own service lifetimes. Translate each protocol to the same submit, cancel and query operations. Keep protocol response formatting and authentication at the edge. |
| Import coordinator | Persist queue state before dispatch. Own retries, cancellation and explicit output ownership. Separate a source NZB, a queue row and local output in cleanup operations. Reuse the same transition rules on restart. |
| Provider reconciliation | Adapters return rows plus completion, truncation and failure information. The manager should not need a Real-Debrid name check. Serialize changes per hash and keep network requests outside the write boundary. |
| Catalog | Keep stable file IDs and provider placements in entries.db. Treat items.db as a rebuildable folder view. Keep queue.db, repair_state.db, repair_runs.db, NZB manifests and Arr jobs separate. Pass folder naming explicitly instead of consulting global config during persistence. Add a consistency check before any automatic rebuild. |
| Playback and exports | Centralize offset, size, retry and cancellation semantics in one logical file reader. Keep HTTP and NNTP as transports. Let mount and HTTP adapters translate requests. Generate STRM links from durable IDs and prune only after a complete successful pass. |
| Repair and Arr | Keep health checks and reacquisition jobs independently retryable. Use the existing binding and job stores in `pkg/arr/reacquire` as the boundary for external side effects. Test a crash after Arr accepts an action and before local acknowledgement. |

The follow-up keeps these changes behind existing endpoints and preserves the storage format. The next architectural step is a rebuildable placement index covering secondary providers, with recovery tests for interrupted writes across buckets.

## Dead and duplicated code

The Darwin arm64 run of `deadcode -test -filter='^github.com/sirrobot01/decypharr' ./...` from x/tools v0.54.0 reported 40 unreachable functions including methods. Treat this as a shortlist for further review across build tags and external consumers.

* `internal/utils/debouncer.go` has no reachable constructor, Call or Stop. The internal package and absence of callers make this the simplest removal candidate.
* `pkg/usenet/types/range.go` has an unreachable SegmentStream constructor and methods. The old reader Pool methods in `pkg/usenet/fs/reader/reader.go` are also candidates. Preserve the live reader and cursor implementation.
* `pkg/storage/proto.go` has unused SwitcherJob conversion helpers. Manager tracks migration jobs in memory. Keep wire field numbers reserved even if the helpers are removed.
* Check the route table before retiring `pkg/server/ui.go` LogoutHandler. Keep generated assets and platform-specific backends out of mechanical deletion.
* The follow-up consolidated full-entry decoding and folder listing predicates while preserving dynamic virtual-folder rules. Share byte validation between playback and file downloads before merging any concurrency logic.

## Measurements from the first pass

Go 1.26.5, Apple M4, darwin/arm64. Medians of five runs of 50 iterations with the same benchmarks over the base Go sources via a Go overlay and the fixes. Catalog setup is excluded. Encoding measures populated placement conversion plus protobuf marshal. These are local microbenchmarks, with no network, throughput or production latency claims.

| Operation | Time before → after | Allocated bytes/op before → after | Allocations/op before → after |
|---|---:|---:|---:|
| Delete and restore one unique folder among 100 | 82 → 41 µs | 93,870 → 9,688 | 596 → 97 |
| Same among 5,000 | 4,374 → 24 µs | 3,876,037 → 9,688 | 25,100 → 97 |
| Encode 100 NZB files | 3,230 → 21 µs | 2,798,459 → 28,904 | 31,728 → 319 |
| Encode 250 NZB files | 16,508 → 57 µs | 19,693,067 → 79,144 | 192,786 → 773 |

The 250-file wire payload fell from 4,783,561 to 19,061 bytes. Allocation counts are more reliable than short wall times. The folder index trades resident memory per catalog entry for avoiding full scans. Same-folder work still scales with sibling count.

```sh
go test -run '^$' -bench 'BenchmarkCatalogDeleteAndRestore|BenchmarkUsenetPlacementEncoding' -benchmem -benchtime=50x -count=5 ./pkg/storage
```

## Follow-up verification

The six remaining findings (6–9, 11 and 12) were addressed on the same branch after `13586d7b9`. At `2d81e69f6`, Go 1.26.5 passed `go test -race -timeout=5m ./...`, `go vet ./...` and `go build ./...`. Go 1.27.4 passed `go test -timeout=5m ./...`. Go reused cached results for unchanged packages. The original benchmarks and coverage percentages describe the first pass. No end-to-end speedup is inferred for the second pass.

## Initial verification and remaining gaps

The full Go 1.26.5 race suite and Go 1.27.4 ordinary suite passed on macOS arm64. On the newer toolchain, tests of bare HTTP Close incorrectly assumed fixed connection counts. The request tests now measure the helper's byte limit and closure directly and check actual reuse for small and padded responses. Production HTTP behavior is unchanged.

The Go 1.26.5 coverage run before the final request-test adjustment measured 44.2% of statements in manager, 30.2% in storage, 28.8% in usenet, 24.7% in repair and 23.0% in server. These package-local figures help prioritize the failure cases above. They do not measure end-to-end coverage. Add an integration fixture that restarts with a partially persisted import, refreshes two providers, verifies a stable stream URL and checks filesystem output after cancellation.

Tests used temporary stores and controlled endpoints. No live provider account, production migration, Linux mount, external media player or browser workflow was exercised. No broad dead-code removal, schema migration or deployment is included.

Go 1.26.5 also passed `go vet ./...` and `go build ./...`.
