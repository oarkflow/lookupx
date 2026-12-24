# Query performance and recovery

## Using the query API

GET lookup accepts a comma-separated projection. POST search accepts a JSON array. A projection limits the fields returned in each document. Use `with_docs=false` in the multi-index URL to return hit metadata only.

```http
GET /v1/indexes/cpt/lookup?term=office&projection=code,description&limit=25&cursor=*&profile=true
```

```json
{
  "type": "term",
  "field": "code",
  "value": "99213",
  "projection": ["code", "description"],
  "limit": 25,
  "verbose": true,
  "cursor": "*"
}
```

- Start a partitioned search with `cursor=*`. Send the returned `next_cursor` unchanged with the same query until the response omits it. Restart after a catalog replacement or a stale-cursor HTTP 400. Expiration can still change visible rows between requests.
- Unranked results follow catalog order and local document ID. Ranked results use descending score with the same order for ties. BM25 uses corpus statistics across partitions, which can require opening partitions excluded by other filters. Latest-per-group rules keep all qualifying rows tied for the newest date across partitions.
- Partition queries support offset or cursor paging. Field sorting, facets and `after_doc_id` require memory storage. Vector rankings do not support cursors. HTTP offsets are limited to 100,000. The default maximum page size is 1,000 unless configured otherwise.
- Use `verbose=true` for totals. Compact responses skip total work when possible. In Go, `SkipTotal` reports `Total = -1`. Reuse a compiled query and a destination slice with `SearchInto` for repeated lookups. Keep `WithDocs` off if the caller only needs IDs.
- Enable `profile` for diagnostics. It adds search timing, estimates and separate clause counts. Clause timings come from additional evaluations and can increase request time. They can observe later writes on a mutable index.
- BCL schema fields now accept `min_prefix`, `max_prefix`, `suffix`, `ngram`, `min_gram`, `max_gram`, `fuzzy`, `phrase`, `analyzer` and `unique`. Rebuild to apply new indexing options. A unique key is checked within a mutable index or a single build partition. Enforce dataset-wide uniqueness at the source for partitioned builds.

## Publishing and recovering a generation

New segments include a SHA-256 digest checked before publication and on cold open. Older segments use the digest in generation metadata where available. Legacy files without a digest cannot provide the same corruption check. A cached generation can continue serving after a file changes. Use `GET /v1/indexes/{id}/validate` for an explicit disk check that bypasses the serving cache and checks posting IDs, document counts and catalog references. Check the response's `ok` and `issues` fields. Validation reads the dataset and is intended for maintenance.

A replacement keeps the last complete catalog at `partitions.json.previous`. Cleanup protects both catalogs and resumable work. Budget disk space for the current, previous and in-progress builds. Use `RollbackPartitionedIndex(ctx, manager, dataDir, indexID)` in Go to validate and republish the previous generation. The next request reloads the catalog. Coordinate writers across processes. The in-process rebuild guard covers one manager.

Use `Open` to restore a snapshot and replay WAL entries after the snapshot sequence. Keep the WAL and snapshot together and use the same schema for typed rows. Enable `StrictRecovery` to reject damaged WAL records. Set `WALSyncEveryWrite` for a sync on every mutation, or use `Flush` at durability boundaries. Do not truncate a WAL containing writes newer than the saved snapshot.

## Incremental changes

Existing SQL and rebuild schedules are unchanged. Latest-date selection can only consider rows returned by the datasource. A grouped SQL query that omits dates still limits the available history.

The Go `ChangeSource` adapter accepts a source with a stable external document ID, a positive, strictly increasing change sequence and an explicit operation field. Insert, update and upsert supply full replacement rows. Delete removes the ID. The operation field is stripped before indexing.

```go
changes := pkg.ChangeSource{Source: source, Operation: ix.FieldID("operation")}
stats, err := ix.ApplyMutations(ctx, changes, pkg.BulkOptions{
    Name: "catalog-changes",
    Resume: true,
    Checkpoint: pkg.FileCheckpoint{Path: "changes.json"},
    CheckpointEvery: 1000,
})
```

Use a mutable index and a dedicated checkpoint name per stream. Restore the matching snapshot and WAL before resuming across restarts. A checkpoint alone cannot reconstruct an index. The consumer syncs the WAL before saving progress. Changes after the last checkpoint may be reapplied after a crash. `SkipBadRecords` allows invalid rows to be passed over permanently. WAL, cursor and checkpoint failures still stop the stream. Sources without reliable change tracking should continue using full rebuilds.

Use `<-ix.CompactAsync(ctx)` to reclaim deleted postings and rebuild vector graphs without renumbering live document IDs. Vector rebuilding takes the write lock. Posting cleanup takes it per field and checks cancellation between fields. A full rebuild is still needed to reclaim document ID ranges and shrink dense backing arrays.

## Partition pruning for fuzzy ranked search

A ranked `GlobalTerm` query with `Fuzzy: true` used to disable partition pruning entirely: `PartitionSummary.match` treated every partition as a possible match once any field allowed fuzzy search, and `scoreCorpus.observeSummary` refused to resolve corpus statistics from a summary at all, forcing every partition open twice (once for BM25 stats, once for the ranked search). Each partition summary now also carries `FuzzyLengths`, a per-field bitmask of the rune lengths present among that partition's fuzzy-candidate terms. A fuzzy query word can only match a term within the fixed edit distance of 1, so a partition whose field has no term length within `len(word)-1 .. len(word)+1` cannot contain a fuzzy match and is pruned without opening. Complete field dictionaries (small enough to carry full term/frequency counts in the summary) resolve fuzzy document frequencies directly from those counts, with no partition open needed at all. This is a conservative filter: it only prunes partitions it can prove cannot match, so ranked results are identical to a merged index.

## Allocation-free Boolean filters

The zero-allocation `Bool` query path previously handled only exactly one `Must` term plus at most one `Filter` range and one `MustNot` term; any other shape, including two or more `Filter` clauses, fell back to the general bitmap evaluator and allocated per search. It now accepts any mix of `Term` and `Range` clauses across `Must`/`Filter` (bounded to 8 clauses) and any number of `MustNot` terms, still driven by a single posting iteration with the rest checked inline.

## Allocation-free And/Or/Not

`And`, `Or`, `Not` and `Bool{Should: ...}` had no fast path at all — any use of them, even a two-clause `And{Term, Range}`, called the generic `Query.eval` tree (which allocates a fresh `*Bitmap` per node) and then ran the result through the bitmap collector, typically 4-16 allocations per search depending on shape. `dispatchQuery` now dispatches:

- `And` to the same multi-clause `Bool` fast path as `Filter`, since the semantics are identical (all clauses required).
- `Or` (and `Bool{Should: ...}` with `MinShouldMatch <= 1` and no `Must`/`Filter`/`MustNot`) to a pooled-bitmap union when every clause is a `Term`, falling back to the generic evaluator for any other clause shape.
- `Not{Term}` and `Not{Range}` to a dedicated scan of the index's own live bitmap with the excluded predicate checked inline, so no new bitmap is built at all.

This reaches 0 allocations for `And`, `Not`, and a single-clause `Or`. A multi-clause `Or`/`Should` union still costs one allocation per call: `Bitmap.OrInPlace` allocates a fresh merged slice when combining two sparse postings (`pkg/bitmap.go`), rather than reusing a pooled scratch buffer. That's a shared, correctness-sensitive data structure used throughout posting storage, not just this query path, so it was left alone rather than risk a structural change under time pressure — it's a known, small, bounded cost (one allocation regardless of result size), not a correctness issue.

## Pooled grouping state for latest-per-group search

A partitioned search using a `latestPerGroupQuery` (the DOS/group-by-date shape) built a fresh `map[string]int`, `strings.Builder` and `[]float64` on every call to track each group's maximum date across partitions (`groupMaxima` in `pkg/partition_latest.go`), even though that state never outlives the single `SearchPartitionedPersistentResult` call it was built for. It's now acquired from a pool and released at the end of that call (cleared, not freed, so the backing map/builder/slice are reused by the next grouped search), the same pattern `Groupspace` already used for single-partition searches. Measured on the three-partition, 5,000-row "configured charge lookup" benchmark, the DOS query (`term=office&work_item_uid=37&dos=2018-01-01`) dropped from 722 to 686 allocations and from 338,943 to 203,484 bytes per search — the map/builder/slice themselves, not the per-document bookkeeping, were the dominant cost.

The two other allocation-heavy parts of that same query — materializing documents into a `Hit.Doc` map (string cloning out of mapped storage) and `Bool.eval` for the grouped-query wrapper, which the allocation-free dispatch in `pkg/query_dispatch.go` doesn't cover — are accepted, structural costs: returning documents must copy strings out of memory that search is about to unmap, and a `latestPerGroupQuery` wraps an arbitrary candidate query that search still needs to evaluate generically before grouping can apply. Both would need a different API shape (a document view bound to the result's lifetime; a dedicated grouped-query evaluator) to remove, not a pooling fix.

## Composite, parallel and plan-cached query paths that already existed

Three capabilities sometimes requested as new features are already implemented, under names that didn't make that obvious before this pass renamed the files: `TupleCompositeIndex` (`pkg/composite_index.go`) resolves a `(term, group_id, date_key)` tuple directly against an interned composite key instead of intersecting three separate bitmaps; `IndexParallelSQL` (`pkg/parallel_sql_source.go`) splits one SQL source into disjoint partitions and indexes them concurrently; and `QueryPlanCache` (`pkg/query_plan_cache.go`) caches a parsed `Query` by its raw lookup string so a repeated HTTP lookup doesn't re-parse it. Combined with this session's allocation-free `And`/`Or`/`Not`/`Bool` dispatch, a cached plan now also executes without allocating in the common shapes.

What's still genuinely unimplemented, and deliberately not attempted here, is per-shard lock splitting (the index uses one `sync.RWMutex` guarding all fields): it would let concurrent writers to different fields stop serializing behind each other, but correctly partitioning every method that currently assumes a single consistent snapshot under one lock is a structural change with real correctness risk, not a bounded fix — it needs its own design pass, not a drive-by edit.

## Measurement

`/v1/metrics` exposes per-index query counts, errors, slow queries (100 ms), estimates of p50/p95/p99 using power-of-two microsecond buckets, build rate, skipped rows, WAL sequence, replayed records and estimated partition cache bytes. Query counters are scoped to the active in-memory generation. Cache bytes exclude reclaimable mapped pages and temporary workspaces.

```sh
make verify-search
make bench
make bench-scale
make bench-scale SCALE_ROWS=10000,100000
```

The following local measurements used synthetic data, Go 1.27.5 on Linux amd64, and baseline commit `9b2f24f`. No live database was queried. The concurrency benchmark runs 512 cached requests per case with a 2 GiB retention budget. It returns the first 25 documents for a frequent exact term with totals skipped. It divides each requested size evenly across three partitions, rounding up by at most two rows. Times are end-to-end Go partition searches and exclude HTTP and SQL.

| Requested rows | Concurrent clients | Baseline p95 | Updated p95 | Baseline build rows/s | Updated build rows/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 64 | 23.04 ms | 5.19 ms | 55,597 | 56,504 |
| 100,000 | 64 | 16.90 ms | 5.93 ms | 58,426 | 62,528 |
| 1,000,000 | 64 | 25.43 ms | 2.64 ms | 101,181 | 112,800 |
| 2,000,000 | 64 | 41.81 ms | 3.52 ms | 135,004 | 146,418 |

Build rates include synthetic row generation and persistence. The 25% build throughput goal was not reached consistently. The benchmark also reports 1, 8 and 32 clients, p50, p99, heap, GC count, segment size and Linux RSS. Local results vary with scheduling, data distribution, cache pressure and available memory.

| Workload | Baseline allocations/search | Updated allocations/search |
| --- | ---: | ---: |
| 15,000 rows, cached partition term | 1,331 | 257 |
| Same query, cache disabled | 182,422 | about 45,610 |
| Configured charge lookup with term, work item and DOS | 13,372 | about 735 |

The configured charge benchmark uses synthetic rows under the first BCL schema. The correctness suite checks all configured schemas against memory and mapped storage. Zero-allocation tests cover warmed exact, prefix, IN, range and a multi-clause Boolean filter shape (any mix of term and range clauses across Must/Filter, plus MustNot) with reusable buffers, plus exact counts. Returning documents, complex query evaluation, grouping and cold opens still allocate.
