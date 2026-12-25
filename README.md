# LookupX

LookupX is a fulltext and lookup search engine in Go, usable as an
**embedded library** or as an **HTTP server** with a web admin console.
It is built for fast exact lookup and ranked text search with low
allocations on hot paths, and for importing data from SQL, files, and
HTTP sources through declarative BCL configuration.

> Status: pre-1.0 (v0.1.0). APIs and on-disk formats may change between
> minor releases. Known limitations are listed honestly in
> [docs/limitations.md](docs/limitations.md) and [ROADMAP.md](ROADMAP.md).

## Quick start — embedded

```bash
go get github.com/oarkflow/lookupx
go run ./examples/basic
```

```go
package main

import (
	"fmt"
	"log"

	lookupx "github.com/oarkflow/lookupx/pkg"
)

func main() {
	ix, err := lookupx.New(lookupx.Config{
		Schema: lookupx.Schema{Fields: map[string]lookupx.FieldOptions{
			"title":    {Kind: lookupx.FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"category": {Kind: lookupx.FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer ix.Close()

	_ = ix.Upsert("p1", lookupx.Document{"title": "Wireless keyboard", "category": "keyboards"})
	_ = ix.Upsert("p2", lookupx.Document{"title": "Wireless mouse", "category": "mice"})

	res := ix.Search(lookupx.SearchRequest{
		Query:    lookupx.GlobalTerm{Words: []string{"wireless"}},
		WithDocs: true,
		Facets:   []string{"category"},
	})
	fmt.Println(res.Total, res.Hits[0].Doc["title"], res.Facets["category"])
}
```

More examples: `examples/file_ingest` (JSON Lines import),
`examples/sql_ingest` (SQL datasource), `examples/bcl-reuse`
(configuration reuse), `examples/http_server` (curl walkthrough).

## Quick start — server

```bash
cp .env.example .env     # set LOOKUPX_SESSION_SECRET (>=32 chars) + LOOKUPX_API_KEY
chmod 600 .env
go run ./cmd/lookupx serve -addr 127.0.0.1:8089
```

Open <http://127.0.0.1:8089/> for the web console (first visit creates
the admin account). The default config defines generic `products` and
`articles` indexes; start empty with `-config ""`. Docker and systemd
deployment: [deploy/README.md](deploy/README.md).

```bash
LOOKUPX_API_KEY=<your key> ./examples/http_server/curl.sh
```

## Features

- **Fields:** keyword, text, int, float, bool, time, geo, vector;
  per-field indexed/stored, prefix/suffix/n-gram/fuzzy/phrase structures,
  facetable, sortable, unique, TTL, multi-value, nested-object flattening.
- **Queries:** BM25-ranked term/match/multi_match/query_string/bool
  (Lucene should semantics, min_should_match), phrase/proximity with
  total slop, fuzzy (Damerau, AUTO), wildcard/regexp, prefix/suffix/
  contains (verified), range, geo distance/bbox, exists, facets +
  aggregations (terms/range/histogram/date/stats/cardinality), sort,
  search_after, collapse, rescore, function-score, dis_max, boosting,
  constant-score, percolator, more-like-this, suggest/spellcheck,
  hybrid lexical+vector RRF, CIDR, score explain, highlighting.
- **Analysis:** query-side analysis for every query type; Porter stemmer,
  stopwords with position gaps, ASCII folding, CJK bigrams, Devanagari-
  correct tokenization, per-field synonyms at query time.
- **Durability:** WAL with durability modes (off/batch/sync; batch +
  strict recovery by default), checksummed compressed segments,
  validated atomic restore, file locking, reader leases, force-merge,
  backup/restore/rollback/retention, partitioned disk mode.
- **Ingestion:** BCL configuration with reusable blocks; SQL table/query
  datasources (MySQL/PostgreSQL/SQLite, keyset-paged resumable imports),
  CSV/TSV/XLSX/JSON/JSONL file upload, HTTP datasource. DSNs come from
  the environment only.
- **Server:** multi-index HTTP API under `/v1` (bulk NDJSON, doc CRUD,
  delete-by-query, msearch, aliases, suggest/analyze, OpenAPI at
  `/openapi.json`), embedded web console, Argon2id admin accounts with
  one-time setup token, split API-key scopes
  (search/docs/index/datasource), per-index key scoping, SSRF/SQL/path
  guards, Prometheus metrics, `/healthz` + `/readyz`, rate limiting,
  loopback bind by default, native TLS/mTLS.
- **Low-allocation hot paths:** reusable-buffer search APIs
  (`SearchInto`, `CollectTerm`, `EachTerm`) for exact/prefix/contains/
  count lookup loops.

Not yet: distributed replication/HA, nested/parent-child joins, span/
intervals, generated SDKs, CDC/queue ingestion. Shard/replica helpers
are experimental. See [ROADMAP.md](ROADMAP.md) and
[docs/limitations.md](docs/limitations.md).

## Benchmarks

Exact/prefix/contains/count lookup and typed indexing are the strongest
paths today (0 allocs warmed). Common-term ranked query at 100k docs:
226 µs avg after exact block-ordered pruning (was 9.6 ms in 0.1.0).
Positional-postings heap and common-term phrase verification are the
known weak spots. **No "outperforms Lucene" claim is made beyond
what the harness in this repo reproduces** — same corpus/fields/queries,
verified top-K IDs, percentiles, equal durability, current Lucene 10.x,
stated hardware, index size and RSS next to speed.

```bash
make bench                                  # Go benchmarks, -benchmem -count=3
make bench-compare ROWS=100000 LOOPS=1000   # LookupX vs Lucene, shared corpus
make bench-verify                           # top-K verification (required)
```

Methodology and results: [BENCHMARKS.md](BENCHMARKS.md),
[bench/README.md](bench/README.md).

## Architecture

```text
            ┌──────────────────────────── cmd/lookupx ───────────────────────────┐
            │  CLI: serve · demo · search · validate · repair · compact · plan   │
            └───────────────┬───────────────────────────────────┬────────────────┘
                            │                                   │
                  BCL config (config/)                 HTTP API + web console
                  datasources: SQL/file/HTTP           auth · API keys · metrics
                            │                                   │
            ┌───────────────▼───────────────────────────────────▼────────────────┐
            │ pkg/  engine: schema · analyzers · postings/bitmaps · BM25 ·      │
            │       facets/sort · vector ANN · WAL · snapshots · generations · │
            │       partitioned disk serving                                   │
            └──────────────────────────────────────────────────────────────────┘
```

One Go module: `github.com/oarkflow/lookupx`, engine in `pkg/`
(package `lookupx`). The server uses the `fh` HTTP framework and `bcl`
configuration language from the same ecosystem.

## Documentation

- [Getting started](docs/getting-started.md)
- [Query guide](docs/query-dsl.md)
- [HTTP API](docs/http-api.md)
- [Configuration (BCL)](docs/config.md)
- [Operations](docs/operations.md)
- [Benchmarks](docs/benchmarks.md) · [Limitations](docs/limitations.md)
- [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md)

## Development

```bash
go test ./...
make verify     # gofmt + vet + tests + race
make example    # examples/basic
make zip        # allowlist ZIP (no secrets/local state)
```

Contributions welcome — see [CONTRIBUTING.md](CONTRIBUTING.md).
Security reports: [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
