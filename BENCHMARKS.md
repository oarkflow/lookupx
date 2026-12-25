# Benchmarks

LookupX aims to be fast with low allocations and low CPU/memory/storage.
This document defines how that is measured. **No performance claim —
especially "outperforms Lucene" — is made beyond what a run of this
harness on stated hardware actually shows.** Results tables are filled
from measured runs only; placeholders are marked as such.

## Two kinds of numbers

1. **Go micro-benchmarks** (in-process, allocation-focused):

   ```bash
   make bench        # indexing + search, -benchmem, -count=3
   ```

   Compare runs with `benchstat` (`go install golang.org/x/perf/cmd/benchstat@latest`).
   Report ns/op, B/op, allocs/op. Shared/loaded machines give directional
   numbers only — say so.

2. **Cross-engine harness** (`bench/`, see [bench/README.md](bench/README.md)):
   same generic Zipf text corpus, same fields, same queries, same limits
   for LookupX, Lucene, and optionally Elasticsearch.

## Fairness rules (all must hold before publishing a comparison)

- **Same corpus and queries** for every engine (`cmd/benchgen` or the
  shared CPT fixture generator in `bench/scala/generate_fulltext_fixture.py`,
  fixed seed; state rows and seed).
- **Equal fields and analysis:** `title`/`body` analyzed text,
  `sku`/`category` keyword, `price` numeric point, id stored. If one
  engine indexes extra derived structures (prefix/n-gram postings), that
  cost must appear in its indexing time, index size, and RSS — and be
  disclosed.
- **Equal durability:** state commit/fsync/merge policy per engine
  (e.g. Lucene `commit()` to `MMapDirectory`, no force-merge unless a
  separate merged variant is reported; LookupX memory vs persisted mode
  labelled as such — a RAM directory is not "disk").
- **Verified results:** every runner emits `top_ids`; run
  `make bench-verify`. Page lengths and ordered IDs must match for every
  query, including ranked queries. A faster wrong answer loses.
- **Percentiles, not just averages:** p50/p95/p99 per query, plus QPS at
  stated concurrency when measured. Single-query average-only tables are
  not publishable.
- **Repetitions and variance:** at least 3 repetitions (5 preferred);
  report spread, not the best run. Warmup stated (100 loops in harness).
- **Cold vs warm labelled:** restart/dropped-cache numbers separate from
  warm numbers.
- **Size and memory alongside speed:** index bytes on disk, peak RSS
  during indexing and serving, build wall time.
- **Current comparator versions:** Lucene 10.x (pinned in
  `bench/lucene/pom.xml`, verify current before publishing), stated
  Elasticsearch/Tantivy versions, Java/Go versions, hardware
  (CPU, RAM, disk), OS.
- **Relevance where ranking is compared:** top-K overlap at minimum;
  nDCG/recall on a judged corpus (e.g. MS MARCO/BEIR subset) before any
  relevance claim.

## Reproduce

```bash
make benchdata ROWS=100000
make bench-compare ROWS=100000 LOOPS=1000
make bench-verify
make bench
```

Raw runner JSON lands in `benchdata/`; publish it with any results table.

## Results

### Measured 2026-12-25 on a shared Core i9-13900K with Go 1.27.5

The [full report](bench/results/clear-fulltext-benchmark-2026-12-25.md)
covers Clear, Lucene 10.4.0 and Elasticsearch 9.0.0. LookupX led Lucene
in 28 of 28 warm p50 and p95 comparisons and 25 of 28 at p99. All 84
paired pages matched in order under the documented merge policy. Lucene
built the 1M index faster and used less peak process memory. These numbers
come from synthetic data. Older measurements follow.

**Go micro-benchmarks, 10k docs** (`-benchtime=300ms`, before = pre-overhaul
code on the same VM/harness):

| Benchmark | Before | After | Allocs after |
|---|---:|---:|---:|
| Exact unique | 229 ns | ~290 ns | 0 |
| Prefix | 563 ns | ~980 ns* | 0 |
| Contains | 542 ns | ~1,010 ns* | 0 |
| Count | 68 ns | 73 ns | 0 |
| Terms IN | 13.4 µs | 12.5 µs | 0 |
| Range | 5.0 µs | 6.0 µs | 0 |
| Bool filter | 164 µs | **17 µs** | 0 |
| GlobalTerm BM25 | 731 µs | **75–91 µs** | 114 |
| Vector filtered | 286 µs | **69 µs** | 2 |
| Fuzzy (now BM25-ranked) | 1.45 µs unranked | 63 µs ranked | 39 |
| Phrase (now BM25-ranked) | 2.3 µs unranked | 83 µs ranked | 36 |
| Generic map upsert | 825 ns | ~1,490 ns | 0 |
| Typed field-handle upsert | 830 ns | ~894 ns | 0 |

\* Prefix/Contains after-numbers were measured under load; exact paths
remain 0-alloc. Fuzzy/Phrase now return BM25-ranked results instead of
unranked DocID order — that is the cost shown. Generic-map upsert now
validates (admission, numeric/geo/vector) in a single pass; the typed
field-handle path is the recommended hot path.

**Generic Zipf corpus** (`bench/gencorpus.py --seed 42`, fields
sku/title/body/category/price, body 20–80 tokens, phrase positions on
title+body, 100 warmup + 100 loops):

| Rows | Index time | Heap delta | Query | avg | p95 |
|---:|---:|---:|---|---:|---:|
| 20k | 1.02 s | 81 MB | exact-composite | 0.8 µs | 0.8 µs |
| 20k | | | text-or-common | 1.58 ms | 1.67 ms |
| 20k | | | text-or-tail | 1.02 ms | 1.16 ms |
| 20k | | | title-phrase | 0.28 ms | 0.31 ms |
| 100k | 5.88 s (17k rows/s) | 371 MB | exact-composite | 0.8 µs | 0.8 µs |
| 100k | | | category-term | 1.7 µs | 1.8 µs |
| 100k | | | sku-prefix | 0.6 µs | 0.5 µs |
| 100k | | | text-or-common | 9.6 ms | 13.8 ms |
| 100k | | | text-or-tail | 0.69 ms | 0.72 ms |
| 100k | | | title-phrase | 1.59 ms | 1.67 ms |
| 100k | | | price-range | 27 µs | 31 µs |

Common-term ranked queries were the weak spot in 0.1.0 (~9.6 ms);
0.2.0 exact block-ordered pruning brings text-or-common at 100k to
**226 µs avg / 244 µs p95** (same corpus/harness, shared VM).
Title-phrase at 100k is ~1.9 ms (positional verification over a huge
intersection). Heap is dominated by
positional postings (`map[term]map[doc][]uint32`); disabling `phrase`
on long fields cuts both heap and indexing time materially.

**Persisted size:** compressed codec segment is 73.6% smaller than the
previous gob+gzip format on a 5k-doc synthetic corpus (113 KB vs
430 KB, measured in tests). The mmap serving format is still
uncompressed (33.8 MB store for 20k docs / 11 MB JSONL) — migrating
mapped partitions to the codec is roadmap work.

## Known limitations of the current harness

- Elasticsearch runner pays HTTP+JSON per query (labelled, not hidden);
  it emits `top_ids` and percentiles like the other runners.
- No concurrency sweep, cold-cache mode, or relevance judgments yet.
- `contains` excluded from defaults: wildcard vs n-gram is not fair.

### Clear FullTextDao comparison

The Clear adapter and current fixture results are documented in
[`bench/results/clear-fulltext-benchmark-2026-12-25.md`](bench/results/clear-fulltext-benchmark-2026-12-25.md).
An initial mismatch on the `offic` description prefix came from the benchmark
loader sending a declared text field through keyword ingestion. The loader now
uses text ingestion, and all four fixture queries return the same ordered IDs
from both engines. LookupX was faster on these fixture queries; the earlier
production-data exact/prefix comparison remains evidence for only those two
specific production queries, so a broad overall winner claim still needs
repeated full-corpus runs.
