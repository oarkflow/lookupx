# Limitations (honest list)

LookupX is pre-1.0. What remains after 0.2.0, tracked in `../ROADMAP.md`:

## Search

- Title-phrase over huge intersections ~1.9 ms at 100k docs (positional
  verification). Common-term BM25 is fixed (226 µs at 100k, exact
  block-ordered pruning — see `../BENCHMARKS.md`).
- Nested/has_child/has_parent/sparse-map scan stored docs (source must
  be retained; no inner_hits, no routing/cascade deletes). Intervals
  has no prefix/wildcard/fuzzy sub-rules. MultiMatch best/most-fields
  distinction is scoring-only; QueryString precedence is left-to-right.
- Sorted/extended searches score all filtered candidates (no block-max
  pruning on that path).
- Analyzer: no full ICU (transliteration is a documented subset:
  Greek/Cyrillic/Devanagari/Latin-extended; CJK/Arabic pass through),
  Metaphone+Soundex but no Double Metaphone, Snowball-style stemmers
  are abbreviated (not bit-exact).
- Point-in-time is a full-copy snapshot (memory ∝ live docs), not
  segment-level. Percolator evaluates candidates on a 1-doc index.

## Scale and distribution

- Replication is async single-primary WAL shipping with promotion +
  term fencing. **No consensus/election/quorum**; unshipped writes are
  lost on promotion; do not truncate WAL past minimum ack.
- Heap still dominated by positional postings map entries
  (~3.7 KB/doc at 100k with phrase on title+body; arena compaction
  −15% on Freeze). Flat positional representation is roadmap work.
- Compressed generations (`FileMMapSegmentStore{Compressed:true}`)
  trade mmap zero-copy for ~3–9% of mapped size. Default remains mmap.
- Mapped `SaveIndex` still encodes under read lock (compressed encode
  does not). No incremental segment flush / tiered merge yet.
- Partition serving ~225–422 allocs/query; candidate-bitmap pooling
  helpers exist, call sites not all converted.

## Ingestion

- CDC polling cannot see in-place updates without `updated_at` bump or
  hard deletes without tombstones. Exactly-once = at-least-once +
  idempotent apply + watermark-after-apply.
- No Kafka/NATS client bundled (zero new deps): bridge via HTTP NDJSON
  / file queue or implement `QueueConsumer`.
- Parquet subset: flat schemas, PLAIN/dictionary, snappy/gzip,
  data-page v1 (nested/DELTA/v2/INT96 error explicitly; dictionary
  path unit-tested, no pyarrow fixture yet). Avro OCF: null/deflate
  (snappy/xz/zstd error), logical types decode as primitives.
- GCS needs caller-supplied OAuth token (no service-account JWT flow).
- BCL reload path for extended datasources emits upserts only;
  continuous deletes via ChangeFeed/queue APIs.

## API and operations

- SDKs: Go (compiles+tests), TypeScript (Node-verified, no tsc run),
  Python (verified vs fake server). No generated-from-OpenAPI pipeline.
- Package split (zero-dependency core module) not done; engine +
  server remain one module (`pkg/`, package `lookupx`), Go 1.27.4 floor.
- On-disk formats may change pre-1.0; legacy loads need explicit opt-in.

## Performance claims

No Lucene comparison has been run (no Java on the measurement VM);
no "outperforms Lucene" claim is made. Run `make bench-compare` +
`make bench-verify` on stated hardware per `../BENCHMARKS.md`.
