# LookupX Roadmap

Status at 0.2.0: exact lookup 0-alloc, BM25/Bool/vector rewritten,
common-term top-K exact-pruned (226 µs at 100k generic corpus),
multi-level HNSW recall@10 1.000 on test corpus, full query/agg/
analyzer/ingestion/replication surface. No Lucene comparison run yet
(needs Java 21 + Maven); no "outperforms Lucene" claim.

## Done in 0.2.0

- [x] Span/intervals/terms-set/rank-feature/nested/has_child/
      has_parent/sparse-vector; percentiles/significant/filter/global
      aggs + post_filter; sort-key search_after; PIT; indexed +
      persisted percolator.
- [x] Composable analyzers, phonetic, transliteration, language
      stemmers; partition stats on analyzed terms.
- [x] CDC, queues, S3/GCS/Azure, Parquet/Avro readers, BCL kinds.
- [x] WAL-shipping replication + HTTP endpoints + CLI.
- [x] HTTP wire for all types, OpenAPI, Go/TS/Python SDKs.
- [x] Vendored web assets, strict CSP, air-gapped console.
- [x] Multi-level HNSW + diversity neighbor selection.
- [x] Compressed generations, positions arena, block-ordered pruning.

## Next

- [ ] Lucene 10.x comparison on stated hardware, publish raw JSON.
- [ ] Flat positional postings (kill map-entry heap); phrase
      intersection pruning for common-term phrases.
- [ ] Incremental segment flush + tiered merge; mapped encode
      outside lock; partition serving alloc pooling call sites.
- [ ] Consensus HA (election/quorum) or keep async replication
      explicitly scoped; failover automation.
- [ ] Package split: zero-dependency core module.
- [ ] Double Metaphone, fuller ICU transliteration, bit-exact
      Snowball stemmers.
- [ ] Kafka/NATS consumers, GCS service-account auth, Parquet
      nested/DELTA/v2 + pyarrow fixture, Avro snappy/zstd.
- [ ] Segment-level PIT, inner_hits, intervals sub-rules.

## Non-goals for now

- Claiming to outperform Lucene/Elasticsearch beyond reproduced
  workloads. Elasticsearch DSL compatibility.
