# LookupX throughput follow-up, 2026-12-05

The 2,162,854-row, nine-index Clear corpus was rebuilt in disk mode against the
same configured SQL sources. Both profiles indexed every row with zero skips.
The runs were sequential on the same machine; the lower-memory profile ran
first. Startup time is from the service's `server_listening` log to
`index_startup_complete`.

## Build and warm search

| Profile | Prefixes | Batch rows | Partition cache | Nine-index startup |
| --- | --- | ---: | ---: | ---: |
| Throughput defaults (current) | All configured prefixes | 32,768 | 256 MiB | 25 s |
| Previous memory-tuned settings | Text prefix minimum 3 | 16,384 | 128 MiB | 29 s |

Warm query timings are server-side `query_search` log durations for 500 requests
per case, after 20 warmups. They include the same multi-clause request,
100-result limit, and CPT index. Each profile returned 10 exact-query hits and
100 hits for each prefix case.

| CPT query case | Throughput defaults p50 / p95 | Previous memory settings p50 / p95 |
| --- | ---: | ---: |
| Exact `99213` | 1.367 / 1.887 ms | 0.871 / 1.339 ms |
| Text prefix `offic` | 1.161 / 2.122 ms | 1.115 / 1.697 ms |
| Broad text prefix `o`, filtered by work item | 2.289 / 3.512 ms | 2.766 / 3.645 ms |

The smaller batch/cache/prefix profile was slower to finish indexing and slower
for the broad prefix, while it was faster for exact search. This is a workload
trade-off, not a universal speedup. The settings have been restored to the
throughput defaults because the goal is overall indexing and search speed:
32,768-row batches, all configured text prefixes, and a 256 MiB partition
metadata budget. The alias-option validation improvement remains.

## Benchmark notes

- The warm-query runner is [`lookupx_http_load.py`](../scala/lookupx_http_load.py).
  It now accepts `--api-key` for protected local services and supports the
  current response shape. Server-side timings come from `query_search` logs;
  HTTP timing also includes local request and response overhead.
- These are one 500-request sample per case and profile, run sequentially. OS
  page-cache warmth and machine load were not controlled, so rerun before using
  small differences to make a deployment decision.
- Lucene's prior Clear comparison measured direct DAO calls, while this follow-up
  measured LookupX service search calls. The exact measurements are not an
  apples-to-apples cross-engine result. The existing [Clear/Lucene comparison](fulltext-lookupx-2026-11-17.md)
  remains the reference for that earlier two-query comparison.
- No query ranking or full result-identity parity was checked by this run.

## Isolated text-prefix setting, 2026-12-05

To isolate the prefix-index trade-off, I compared the default full-prefix
configuration (32,768-row batches, 256 MiB partition cache) with a profile that
sets `min_prefix 3` only for text fields while keeping the same batch and cache
settings. Both indexed 1,320,180 CPT rows with no skips. The service was
restarted for each profile; each query case had 20 warmups and 500 measured
requests at concurrency 1. The runner records both server-side query latency
and end-to-end HTTP latency, and uses `skip_total` to match the lookup fast
path. Results below are server-side p50/p95 in milliseconds.

| Profile / run | Exact `99213` | Text prefix `offic` | Broad prefix `o` + work-item filter |
| --- | ---: | ---: | ---: |
| Full prefixes, batch 32K | 0.859 / 1.532 | 0.282 / 0.432 | 0.664 / 0.829 |
| Text min-prefix 3, batch 32K, run 1 | 1.041 / 1.793 | 1.160 / 1.775 | 2.424 / 3.625 |
| Text min-prefix 3, batch 32K, repeat | 1.045 / 1.655 | 1.014 / 1.670 | 0.631 / 0.832 |

The repeated min-prefix run confirms a roughly 1 ms p50 for `offic`, versus
0.28 ms with full prefixes. Its broad-prefix result varied substantially
between runs, so I do not treat the apparent broad-query gain as established.
The full-prefix profile also built all nine indexes in about 28 seconds; the
min-prefix profile took about 25–27 seconds. That is a small indexing win
against a clear regression for the measured `offic` lookup. One `/usr/bin/time`
sample reported peak RSS of 1.69 GiB for full prefixes and 2.11 GiB for
min-prefix 3; these single-run high-water values are too noisy to claim a
resource win for either profile. I therefore kept the defaults: full prefixes,
32K batches, and 256 MiB cache. This favors search speed for the measured
workload while preserving one-character text-prefix support.

These are local single-concurrency measurements, not proof of superiority to
Lucene or other engines. The machine's page cache and load were not controlled;
the spread in min-prefix broad-query results shows why more repetitions and a
fixed benchmark host are needed before changing resource settings.
