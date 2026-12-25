# Clear FullTextDao and LookupX benchmark summary

Run date: 2026-12-25. This report combines a fresh, shared 10,000-row fixture
run with the previous same-production-corpus comparison. It checks the Clear
implementation under `~/Projects/clear/clear/fulltext`, especially
`FullTextDao.indexCpt` and `FullTextDao.searchCpt`.

## Fresh fixture run

Both runners read the same JSONL rows and query manifest. Each query had 100
warmups and 2,000 timed calls. Latencies below are per-call p50/p95/p99.
Clear used Lucene 10.4.0 with `ByteBuffersDirectory` and `StandardAnalyzer`;
LookupX used its embedded in-memory index. These are fixture-level directional
measurements, not production data or repeated process-level runs.

| Query | Clear p50 / p95 / p99 (ms) | LookupX p50 / p95 / p99 (ms) | Hits | Ordered IDs |
|---|---:|---:|---:|---|
| Exact code `992000`, work item 100100 | 0.146 / 0.267 / 0.495 | 0.0047 / 0.0147 / 0.0299 | 1 / 1 | Same |
| Code prefix `992`, work item 100100 | 1.231 / 5.231 / 5.361 | 0.0238 / 0.0486 / 0.1253 | 63 / 63 | Same |
| Description token prefix `establ`, work item 100100 | 2.839 / 11.927 / 12.178 | 0.270 / 0.325 / 0.524 | 100 / 100 | Same |
| Description token prefix `offic`, work item 100100 | 2.824 / 11.759 / 12.034 | 0.058 / 0.118 / 0.188 | 100 / 100 | Same |

The first LookupX run reported zero `offic` hits because the benchmark
loader had declared `client_proc_desc` as text but mistakenly passed it to
`AddKeyword`. That also made `establ` match only as a prefix of the whole
description, not as a token prefix. The loader now uses `AddText` for this
field. After that correction, all four query counts and ordered IDs match.

On this fixture LookupX p50 is about 31x faster for exact code, 52x for code
prefix, 11x for `establ`, and 48x for `offic`. These comparisons are still
fixture-level and do not establish a production-wide winner.

Single-run indexing measurements were 0.428 s for Clear (23.4k rows/s) and
0.236 s for LookupX (42.4k rows/s). The schemas and physical structures are
not fully equal: Clear adds its CPT code variants and stores its production
result fields; LookupX indexes all fixture fields plus its benchmark composite
field. Treat the build comparison as directional.

## Production corpus evidence already available

The previous same-day, same-source comparison indexed 2,162,852 Clear rows.
It is documented in [`fulltext-lookupx-2026-11-17.md`](fulltext-lookupx-2026-11-17.md).
That run measured:

| Measure | Clear Lucene | LookupX | Result |
|---|---:|---:|---|
| Index wall time | 14.26 s | 11.23 s | LookupX 1.27x faster |
| Index process peak RSS | 873 MiB | 3,407 MiB | LookupX used about 3.9x more |
| Persisted index bytes | 106,590,483 | 234,072,101 | LookupX used 2.20x more |
| CPT exact search sample | 1.499 ms avg | 0.174 ms avg | LookupX 8.6x faster; same 10 IDs |
| CPT text prefix `offic` sample | 2.988 ms avg | 0.698 ms warm avg | LookupX 4.3x faster; same 100 IDs and order |

The production comparison used one representative exact query and one prefix
query with 500 calls, not a multi-query percentile suite. It is useful evidence
for those cases, but it does not override the fresh fixture mismatch above or
prove broad correctness/relevance parity. The December 5 follow-up also found
warm prefix p50/p95 varied with settings and machine conditions; it did not
include a paired Lucene comparison.

## Answer: is LookupX the winner?

**LookupX wins the measured search-speed cases, but there is no overall winner
yet.** The production comparison showed faster search and indexing for the
queries and run measured, while LookupX used more peak memory and persisted
space. The corrected fixture suite now matches all four query result lists.
Repeat the suite with at least three independent paired process runs on the
full production corpus before making an overall winner claim.

## Reproduction

See the `Clear FullTextDao benchmark` section in [`../README.md`](../README.md).
The fresh fixture outputs were generated under `/tmp/lookupx-clear-bench` and
are intentionally not committed as benchmark data.
