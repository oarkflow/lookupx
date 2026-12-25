# Benchmarks

Methodology, fairness rules, reproduction steps, and results live in
[`../BENCHMARKS.md`](../BENCHMARKS.md); harness details in
[`../bench/README.md`](../bench/README.md).

Short version:

```bash
make bench            # Go micro-benchmarks, -benchmem -count=3
make bench-compare ROWS=100000 LOOPS=1000
make bench-verify     # top-K ID verification — required before comparing
```

No "outperforms Lucene" claim is made beyond workloads reproduced by
that harness on stated hardware, with verified results, percentiles,
equal fields/durability, and index size/RSS reported alongside speed.
