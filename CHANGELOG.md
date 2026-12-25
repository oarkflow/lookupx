# Changelog

All notable changes to LookupX are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
aims to follow [Semantic Versioning](https://semver.org/). Pre-1.0, minor
releases may contain breaking API or on-disk format changes; they will be
called out here.

## [Unreleased]

## [0.2.0] - 2026-12-25

Limits-fix release: every limitation named in 0.1.0 addressed or
scoped honestly in `docs/limitations.md`.

### Added

- Queries: span (term/near/or/not), intervals, terms_set,
  rank_feature, nested (same-object binding), has_child/has_parent,
  sparse_vector; aggregations percentiles (exact + sketch),
  significant_terms, filter/global, sub-aggs, post_filter; sort-key
  search_after cursors; point-in-time snapshots; indexed percolator
  with persisted registrations.
- Analyzers: composable pipeline (char filters with offset mapping,
  6 tokenizers, 15 token filters), Metaphone/Soundex phonetic,
  transliteration (Greek/Cyrillic/Devanagari/Latin-extended),
  Snowball-style stemmers es/fr/de/pt/it/nl/ru, language analyzers.
- Ingestion: SQL CDC (watermark + tombstones), file-drop CDC,
  HTTP/file queue consumers, S3 (SigV4)/GCS/Azure object ingest,
  pure-Go Avro OCF + Parquet readers; BCL kinds cdc_sql, file_drop,
  queue_http, queue_file, s3, gcs, azure (credentials env-only).
- Replication: async WAL shipping primary→replica (seq/ack/lag,
  promotion with term fencing), HTTP endpoints under
  `/v1/indexes/{id}/replication/*` (index:admin + token),
  `lookupx replicate` / `lookupx promote` CLI. No consensus.
- HTTP wire for all query types + aggregations; OpenAPI updated;
  Go/TypeScript/Python SDKs in `sdk/`.
- Web console assets vendored (CodeMirror + Tailwind, MIT) — zero
  external requests, strict local CSP, air-gapped operation.
- Multi-level HNSW (geometric levels, greedy descent, diversity
  neighbor selection, level-0 degree 2M); recall@10 = 1.000 on the
  5k×32d clustered test corpus. Public `HNSW` type now uses it
  (was exact scan).
- Compressed generations: `FileMMapSegmentStore{Compressed: true}`
  writes LXCS codec segment (~3% of mapped size in tests; 9% on
  20k corpus), auto-detected on load/partition serving.

### Performance (shared VM, directional; BENCHMARKS.md)

- Exact block-ordered top-K pruning: common-term Match at 100k docs
  9.6 ms → 226 µs avg on the generic corpus; Phrase bench
  264 µs → 15 µs; MatchCommon20k 271 µs → 20 µs.
- Positions arena compaction on Freeze (−15% positions heap at 20k).
- Partition corpus statistics now keyed by analyzed terms
  (stemming/synonyms match indexed terms).

### Known limitations

See `docs/limitations.md`. Remaining: no consensus HA, no full ICU /
Double Metaphone, abbreviated Snowball stemmers, no Kafka/NATS
client bundled, Parquet/Avro subsets, positional heap map-entry
overhead, PIT is a full copy, package split not done, Lucene
comparison still not run (no Java on measurement VM).

## [0.1.0] - 2026-12-25

First public release. LookupX is a Go fulltext/lookup search engine usable
as an embedded library or as an HTTP server with a web admin console.

### Added

- Embedded engine: unified BM25 ranking for term/match/multi_match/
  query_string/bool/phrase/fuzzy (field + clause boosts, configurable
  k1/b, explain trees), geo, suggest/spellcheck, percolator,
  more-like-this, collapse/rescore/function-score, hybrid RRF,
  aggregations, search_after, atomic batches, partial update,
  delete/update-by-query. Query-side analysis everywhere; Porter
  stemmer, Devanagari-correct tokenizer, ASCII folding, per-field
  synonyms. Silently-wrong behaviors fixed: dead Boost, unindexed
  Compound, contains false positives, keyword-field silent empties,
  field-name magic, facets/sort dropping ranking, Bool should semantics.
- Storage: compressed checksummed segment codec (73.6% smaller than
  previous gob+gzip in tests), strict WAL recovery with torn-tail
  truncation, durability modes with safe defaults, file locking,
  reader leases, path containment, validated atomic restore,
  force-merge/TTL sweep, backup/restore/rollback/retention, fuzz
  targets for decoders.
- HTTP server (`lookupx serve`): multi-index API under `/v1` with bulk
  NDJSON, doc CRUD, delete-by-query, msearch, aliases, clone/reindex,
  suggest/analyze, OpenAPI, cursor pagination, idempotency keys;
  embedded web console; split API-key scopes, setup token, loopback
  default, TLS/mTLS, SSRF/SQL/path guards, audit log, rate limiting.
  Breaking vs internal builds: nested error model, create-index 409,
  delete-missing 404, setup token required, private datasource targets
  denied by default (`LOOKUPX_ALLOW_PRIVATE_DATASOURCES=1` to allow),
  compact/repair require `--yes`.
- BCL configuration with reusable blocks and datasources: SQL table/query
  (MySQL/PostgreSQL/SQLite, keyset-paged with resume), CSV/TSV/XLSX/JSON/
  JSONL files, HTTP. DSNs are environment-only.
- Examples: `examples/basic` (embedded), `examples/http_server` (curl
  walkthrough), `examples/sql_ingest`, `examples/file_ingest`,
  `examples/bcl-reuse`.
- Benchmark harness: generic Zipf text corpus generator, LookupX/Lucene/
  Elasticsearch runners with top-K result verification and percentiles,
  methodology in `BENCHMARKS.md`.
- Release engineering: CI (build/vet/gofmt/test/race on Linux/macOS/Windows,
  coverage, govulncheck), GoReleaser config, Dockerfile + compose, generic
  systemd unit.

### Changed

- Repository scrubbed for public release: private deployment material,
  customer configuration, and internal work logs removed; default config is
  now a generic products/articles example; packaging uses an allowlist so
  secrets and local state cannot be shipped in a ZIP.
- README rewritten as a landing page; detail split into `docs/`.

### Known limitations

See `docs/limitations.md` and `ROADMAP.md`. In particular: no
distributed replication/HA yet, common-term ranked queries and
positional-postings heap are the known weak spots, and no Lucene
comparison was run for this release (no Java on the measurement VM) —
benchmark claims are limited to what `BENCHMARKS.md` reproduces.

[Unreleased]: https://github.com/oarkflow/lookupx/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/oarkflow/lookupx/releases/tag/v0.1.0
