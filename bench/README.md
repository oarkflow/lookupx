# Apple-to-Apple LookupX, Lucene, and Elasticsearch Benchmark

This harness compares LookupX, Lucene, and Elasticsearch using the same generated JSONL dataset,
the same query manifest, the same field list, and the same limit/loop count.

It intentionally avoids Dataset/Dataset/DatasetC hardcoding. Field names are provided by
flags. The default fields only mirror the user's example shape:
`term,group_id,date_key`.

## Generate dataset

```bash
go run ./cmd/benchgen -rows 100000 -out /tmp/lookupx-bench -fields term,group_id,date_key
```

## Run LookupX

```bash
go run ./cmd/benchlookupx \
  -data /tmp/lookupx-bench/dataset.jsonl \
  -queries /tmp/lookupx-bench/queries.jsonl \
  -fields term,group_id,date_key \
  -loops 10000
```

## Run Lucene

Requires Java 21+ and Maven. Lucene is pinned to the same 10.4.0 version
used by Clear FullTextDao. The runner reports per-query p50/p95/p99 and top
IDs; its result pages can be checked with `bench/verify.py`.

```bash
cd bench/lucene
mvn -q compile exec:java -Dexec.args="--data /tmp/lookupx-bench/dataset.jsonl --queries /tmp/lookupx-bench/queries.jsonl --fields term,group_id,date_key --loops 10000"
```

## Run Elasticsearch

Run against an Elasticsearch 8.x/9.x endpoint with permission to replace the
benchmark index. The runner disables replicas and automatic refresh during
bulk loading, refreshes once, then measures the same exact composite-key and
popular single-field queries.

```bash
make bench-elasticsearch ELASTIC_URL=http://localhost:9200 ROWS=100000 LOOPS=1000
```

Run LookupX and Elasticsearch sequentially on the same generated dataset with:

```bash
make bench-compare-elasticsearch ELASTIC_URL=http://localhost:9200 ROWS=1000000 LOOPS=1000
```

For API key authentication, set `ELASTIC_API_KEY`; results are written to
`benchdata/elasticsearch-result.json`. The runner uses the same generated data
and query manifest and reports load time, store/heap use, and query timings.

## Apples-to-apples rules

- Same dataset file.
- Same query file.
- Same fields.
- Same query manifest and result page size.
- Same loop count.
- Same machine/JDK/Go environment.
- Report indexing and query latency separately.

Lucene uses `StringField` for keywords and `StandardAnalyzer` for text. Do not compare LookupX exact lookup against Lucene full-text analyzed
queries unless you also switch LookupX to text analysis mode.

Elasticsearch is also queried through a precomputed exact composite keyword
field, with `_source` disabled to align with LookupX's `DisableSource` mode.
The manifest exercises an exact composite key and a popular term. Elasticsearch
`took` has millisecond precision and can round sub-millisecond work to zero;
`avg_client_nanos` also includes local HTTP and JSON overhead. LookupX's
`avg_nanos` is in-process. Index timing includes Elasticsearch bulk HTTP
transport, while LookupX reads the JSONL stream in-process. LookupX reports
retained Go heap after GC; Elasticsearch reports primary store bytes and JVM
heap. Those memory values measure different layers and are not directly equal.
Both runners exclude 100 warmup queries before timing the configured loop count.

A recorded 1M-row local baseline and its hardware/configuration limitations are
in [`results/lookupx-vs-elasticsearch-2026-11-16.md`](results/lookupx-vs-elasticsearch-2026-11-16.md).

## Charge master query-type benchmark

`python3 bench/cpt_charge_master.py --out /tmp/lookupx-cpt-bench` generates a
deterministic 10K fixture and a shared manifest for exact composite, exact,
prefix, contains, phrase, OR text, numeric range, and offset page queries. Run
both in-process engines and verify result sets with:

```bash
make bench-compare-cpt BENCH_DIR=/tmp/lookupx-cpt-10k ROWS=10000 LOOPS=1000
make bench-compare-cpt BENCH_DIR=/tmp/lookupx-cpt-100k ROWS=100000 LOOPS=1000
make bench-compare-cpt BENCH_DIR=/tmp/lookupx-cpt-1m ROWS=1000000 LOOPS=100
```

Elasticsearch accepts the same fixture and manifest when an 8.x/9.x service is
available. It is measured over HTTP, so client-side percentiles include
transport and JSON costs. Use `bench/verify.py` for the two in-process runner
JSON outputs. It rejects missing queries, duplicate IDs, wrong page lengths
and any difference in ordered IDs, including ranked searches. The synthetic
manifest includes expected page lengths. Python 3.10 or newer is required.

For the report, run three times per size with separate output directories,
rotating the order of the runners. The Lucene runner uses LogDocMergePolicy
so tied results retain input order with a single writer. Both engines
break ties by internal document ID. Default Lucene merges can reorder
equally scored hits. Keep the merge policy with any published results.

To run Elasticsearch against the same generated 10K inputs, use a dedicated
benchmark index. The command replaces that index.

```bash
go run ./cmd/benchelasticsearch -url http://localhost:9200 -index lookupx-cpt-bench \
  -data /tmp/lookupx-cpt-10k/dataset.jsonl -queries /tmp/lookupx-cpt-10k/queries.jsonl \
  -fields cpt_code,patient_status,event_dos,work_item_id,owner_id,client_proc_desc,category,price \
  -loops 1000 > /tmp/lookupx-cpt-10k/elastic.json
python3 bench/verify.py /tmp/lookupx-cpt-10k/lookupx-result.json /tmp/lookupx-cpt-10k/elastic.json \
  --queries /tmp/lookupx-cpt-10k/queries.jsonl
```

## Clear FullTextDao benchmark

This adapter calls Clear's production `FullTextDao.searchCpt` against a
shared fixture and reports per-query average, p50, p95, p99, hit count, and
ordered IDs. It uses the Lucene field layout from `indexCpt`; SQL export time
is excluded. The Clear source tree is required at `$CLEAR_FULLTEXT_DIR`.

```bash
python3 bench/scala/generate_fulltext_fixture.py --rows 10000 --out /tmp/lookupx-clear-bench
go run ./cmd/benchlookupx \
  -data /tmp/lookupx-clear-bench/dataset.jsonl \
  -queries /tmp/lookupx-clear-bench/queries.jsonl \
  -fields cpt_code,patient_status,event_dos,work_item_id,owner_id,client_proc_desc,category,price \
  -loops 2000
cd "$CLEAR_FULLTEXT_DIR"
sbt -batch \
  'set Compile / unmanagedSources += file("/absolute/path/to/lookupx/bench/scala/FullTextBench.scala")' \
  'runMain clear.dao.FullTextBench --data /tmp/lookupx-clear-bench/dataset.jsonl --queries /tmp/lookupx-clear-bench/queries.jsonl --loops 2000'
```

The generator intentionally makes `owner_id` equal to `work_item_id` so the
LookupX runner can apply the same work-item filter. The default uses constant
scores for filtered prefixes. Add `-rank-prefixes` to the Go command to
measure BM25 text prefixes separately. Full results and the
correctness gate from the 2026-12-25 fixture run are in
[`results/clear-fulltext-benchmark-2026-12-25.md`](results/clear-fulltext-benchmark-2026-12-25.md).
