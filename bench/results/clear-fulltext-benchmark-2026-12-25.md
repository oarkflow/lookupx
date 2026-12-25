# LookupX, Lucene, Clear and Elasticsearch

**LookupX had lower warm p50 and p95 latency in all 28 comparisons with Lucene 10.4.0** on these synthetic datasets. It won 25 of 28 at p99. Lucene built the 1M index faster and had lower peak process memory.

All 84 paired checks (28 cases × 3 runs) passed for page length and ordered IDs. Each 10K autocomplete page also matched Clear’s production search method. The 10K general suite matched Elasticsearch in all three runs. The checks cover the requested page, including ranking and offset. They do not compare scores or every match beyond the page.

[Raw runs including IDs and resource measurements](clear-fulltext-runs-2026-12-25.jsonl) · [Reproduction instructions](../README.md#charge-master-query-type-benchmark)

## Clear autocomplete at 10K rows

Work item 100100. All query timings are **p50 / p95 / p99 in µs** unless otherwise labelled. Each percentile is the median of three process percentiles, except for the single Clear DAO reference run. Each query had 100 warmups and 2,000 measured calls.

| Prefix | Hits | LookupX | Lucene | Clear DAO |
| --- | ---: | ---: | ---: | ---: |
| 992000 | 1 | 3.29 / 3.66 / 6.13 | 16.71 / 104.47 / 151.90 | 140.42 / 251.68 / 339.11 |
| 992 | 63 | 18.98 / 35.72 / 99.66 | 39.71 / 78.64 / 114.83 | 1,205.09 / 2,229.83 / 5,177.18 |
| establ | 100 | 18.05 / 50.67 / 146.20 | 19.54 / 54.11 / 70.75 | 2,821.07 / 10,459.68 / 12,129.71 |
| offic | 100 | 14.32 / 31.81 / 85.88 | 15.88 / 70.52 / 76.18 | 2,801.67 / 9,838.12 / 11,784.82 |

Clear’s `FullTextDao.searchCpt` in `~/Projects/clear/clear/fulltext` executes five stages, reads stored documents and deduplicates results. The two embedded engines execute one filtered query. Clear’s adapter uses its production search method and a synthetic RAM index. SQL and startup indexing are outside the comparison.

The benchmark indexes `client_proc_desc` as text. All three engines returned the same first 100 IDs for `offic`. The fixture makes owner and work item identical. Clear uses FILTER for the work item and the prefix stage. The embedded comparison uses constant-score prefixes, matching Lucene PrefixQuery. The two description wins at p50 are narrow. Lucene won both at p99.

### Scored prefix searches

The earlier LookupX runner used BM25 on text prefixes. These separate `-rank-prefixes` runs keep that behavior. Both versions returned Clear’s ordered pages. LookupX improved on both description prefixes but remained slower than Lucene’s constant-score prefixes.

| Ranked prefix | Before | LookupX |
| --- | ---: | ---: |
| 992000 | 4.25 / 13.20 / 20.58 | 2.31 / 3.79 / 5.81 |
| 992 | 23.84 / 34.97 / 89.13 | 10.83 / 30.67 / 118.41 |
| establ | 270.05 / 298.84 / 544.59 | 32.53 / 72.98 / 179.67 |
| offic | 58.17 / 77.27 / 191.70 | 27.14 / 55.77 / 91.58 |

## Query latency by dataset size

“Before” uses the core from commit `076dc70` compiled with the same updated Go runner. The range column shows the lowest and highest LookupX p50 across the three runs. Speedup divides Lucene p50 by LookupX p50 using unrounded values.

### 10K rows

| Query | Hits | Before p50 | LookupX p50 / p95 / p99 | LookupX p50 range | Lucene p50 / p95 / p99 | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| exact-composite | 1 | 0.73 | 0.72 / 0.77 / 0.83 | 0.69–1.22 | 35.96 / 125.62 / 323.87 | 50.09× |
| exact-cpt-code | 1 | 0.97 | 0.97 / 1.04 / 1.18 | 0.96–1.77 | 20.99 / 64.82 / 134.61 | 21.70× |
| cpt-code-prefix | 50 | 23.47 | 10.08 / 34.12 / 81.89 | 9.77–18.27 | 48.60 / 110.91 / 147.10 | 4.82× |
| cpt-code-contains | 7 | 116.73 | 4.16 / 6.34 / 10.56 | 4.12–8.52 | 80.39 / 190.05 / 440.31 | 19.32× |
| description-phrase | 50 | 14.90 | 18.13 / 38.32 / 79.22 | 18.03–18.64 | 45.84 / 258.38 / 416.10 | 2.53× |
| description-or | 50 | 16.15 | 20.04 / 22.44 / 32.04 | 19.93–20.07 | 51.48 / 81.08 / 108.99 | 2.57× |
| price-range | 50 | 4.94 | 10.04 / 10.62 / 16.09 | 10.04–10.19 | 12.50 / 31.70 / 53.93 | 1.24× |
| status-offset-page | 25 | 1.20 | 2.66 / 2.73 / 2.96 | 2.65–2.67 | 16.73 / 21.26 / 35.69 | 6.28× |

### 100K rows

| Query | Hits | Before p50 | LookupX p50 / p95 / p99 | LookupX p50 range | Lucene p50 / p95 / p99 | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| exact-composite | 1 | 0.23 | 0.23 / 0.23 / 0.23 | 0.14–0.90 | 12.92 / 52.59 / 90.51 | 56.43× |
| exact-cpt-code | 1 | 1.57 | 1.55 / 1.56 / 1.57 | 0.87–8.20 | 22.64 / 72.42 / 118.19 | 14.60× |
| cpt-code-prefix | 50 | 11.89 | 4.18 / 6.55 / 9.04 | 3.98–20.18 | 53.87 / 212.21 / 294.12 | 12.87× |
| cpt-code-contains | 50 | 457.87 | 11.40 / 14.01 / 19.64 | 9.30–15.47 | 712.45 / 1,227.83 / 3,688.70 | 62.49× |
| description-phrase | 50 | 12.28 | 17.31 / 21.24 / 24.38 | 16.84–35.33 | 61.77 / 205.58 / 293.70 | 3.57× |
| description-or | 50 | 80.64 | 34.76 / 92.79 / 179.00 | 31.49–45.49 | 67.52 / 119.54 / 170.02 | 1.94× |
| price-range | 50 | 60.67 | 10.05 / 10.52 / 16.56 | 10.05–10.10 | 34.03 / 102.06 / 133.58 | 3.39× |
| status-offset-page | 25 | 3.84 | 6.80 / 6.90 / 11.06 | 6.80–6.81 | 20.39 / 25.49 / 43.74 | 3.00× |

### 1M rows

| Query | Hits | Before p50 | LookupX p50 / p95 / p99 | LookupX p50 range | Lucene p50 / p95 / p99 | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| exact-composite | 1 | 0.70 | 0.25 / 0.28 / 0.34 | 0.14–1.25 | 43.74 / 63.52 / 92.90 | 172.19× |
| exact-cpt-code | 1 | 27.50 | 10.05 / 10.71 / 10.72 | 5.91–52.20 | 70.27 / 97.52 / 125.16 | 6.99× |
| cpt-code-prefix | 50 | 81.57 | 20.80 / 22.42 / 24.91 | 10.64–41.83 | 117.01 / 217.24 / 247.68 | 5.63× |
| cpt-code-contains | 50 | 6,955.10 | 31.63 / 35.99 / 43.36 | 31.22–32.08 | 6,898.90 / 7,188.13 / 7,222.74 | 218.12× |
| description-phrase | 50 | 86.90 | 41.45 / 48.47 / 55.22 | 41.41–42.87 | 202.73 / 242.36 / 264.22 | 4.89× |
| description-or | 50 | 154.30 | 64.05 / 70.73 / 79.63 | 61.20–65.38 | 346.93 / 399.52 / 542.80 | 5.42× |
| price-range | 50 | 148.53 | 2.02 / 2.05 / 2.11 | 1.91–9.99 | 224.31 / 299.10 / 354.25 | 110.82× |
| status-offset-page | 25 | 6.98 | 6.92 / 8.85 / 11.95 | 6.75–34.65 | 52.23 / 81.13 / 106.72 | 7.54× |

The largest 1M improvement came from reusing substring postings. A new substring still scans the dictionary on fields without n-grams. The cache holds up to eight entries and 1 MiB of bitmap data per field. Term writes invalidate that field’s entries. LookupX also intersects sorted postings, reuses keyword filters and stops scoring when the first page reaches a proven maximum. Broad ranges can count from the sorted numeric column and stop scanning once the page is full.

Compared with the previous core, several smaller cases slowed down, including 10K range, phrase, OR text and pagination, plus 100K phrase and pagination. Lucene won the 100K OR-text p99. Latency varied substantially across runs, including on unchanged paths. Three runs are insufficient to resolve small differences.

## Index build and process memory

Medians of three general-suite runs. Index time includes reading and decoding JSONL. RSS covers the whole process, including Maven and the JVM for Lucene. Retained Go heap and Lucene directory bytes measure different things and appear separately in the raw files.

| Rows | Before build (s) | LookupX build (s) | Lucene build (s) | LookupX peak MiB | Lucene peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10K | 0.232 | 0.243 | 0.582 | 43.4 | 1,097.3 |
| 100K | 1.238 | 1.537 | 1.340 | 201.0 | 1,150.0 |
| 1M | 7.799 | 8.295 | 6.188 | 1,380.6 | 1,007.3 |

Lucene won build time at 100K and 1M. LookupX used about 37% more peak RSS at 1M. LookupX maintains keyword prefix postings, phrase postings and numeric columns. Lucene uses a RAM directory, StandardAnalyzer for text, keyword fields and numeric points. Both index a synthetic composite key. Both engines ran in memory.

## Elasticsearch 9.0.0 at 10K rows

Three fresh indices on one local Docker node with a 512 MiB JVM heap. The Elasticsearch column measures the Go HTTP client including JSON and transport. LookupX is embedded. These times describe the two deployment paths and cannot isolate Elasticsearch engine time.

| Query | LookupX | Elasticsearch client |
| --- | ---: | ---: |
| exact-composite | 0.72 / 0.77 / 0.83 | 2,270.06 / 3,058.65 / 3,339.71 |
| exact-cpt-code | 0.97 / 1.04 / 1.18 | 2,221.25 / 2,866.65 / 3,119.67 |
| cpt-code-prefix | 10.08 / 34.12 / 81.89 | 4,338.40 / 6,304.59 / 6,760.23 |
| cpt-code-contains | 4.16 / 6.34 / 10.56 | 4,002.66 / 5,096.90 / 5,396.65 |
| description-phrase | 18.13 / 38.32 / 79.22 | 3,836.29 / 5,426.43 / 5,971.80 |
| description-or | 20.04 / 22.44 / 32.04 | 3,948.82 / 5,755.44 / 6,075.93 |
| price-range | 10.04 / 10.62 / 16.09 | 3,770.68 / 5,375.87 / 5,764.47 |
| status-offset-page | 2.66 / 2.73 / 2.96 | 3,021.17 / 3,981.20 / 4,190.94 |

## How to interpret the results

- Runs on 2026-12-25 used Linux x86-64, Intel Core i9-13900K, 32 logical CPUs, about 61.5 GiB RAM, Go 1.27.5, Corretto 21.0.12.1 and the Java vector module. The shared host was unpinned. Engine order rotated between paired repetitions. Some background work overlapped the largest run.
- Each general query used 100 warmups and 1,000 measured calls at 10K and 100K, or 100 at 1M. The 1M p99 estimate is coarse. Query construction was outside timing. Lucene resolves external IDs after timing. LookupX returns them in its timed call. The verifier checks the final page emitted by each process.
- The deterministic fixture has unique IDs, four description templates and 16 work items. Ties are common. Lucene’s default merge policy reordered internal IDs at 1M and five capped pages differed. The measured Lucene runner uses `LogDocMergePolicy` to merge adjacent segments, preserving input order in this single-writer run. The verifier rejects the old mismatches. Other merge policies can still select different tied IDs.
- The original sorted-search experiment exposed a separate LookupX API bug. `SearchInto` returned the caller’s original slice on the extended path. It now returns the same page as `Result.Hits`. The timed queries use native ordering.
- The [earlier 2,162,852-row production run](fulltext-lookupx-2026-11-17.md) used a different workload and older code. These new synthetic measurements do not establish production relevance, cold latency, disk size or performance under concurrent load.
