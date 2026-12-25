# Getting started

LookupX can be used two ways: as an **embedded Go library** or as an
**HTTP server** with a web admin console. Both use the same engine.

## Embedded library

```bash
go get github.com/oarkflow/lookupx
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

Runnable version with ranked/fuzzy/boolean searches:

```bash
go run ./examples/basic
go run ./examples/file_ingest   # JSON Lines import
go run ./examples/sql_ingest    # SQL datasource pattern (env DSN)
go run ./examples/bcl-reuse     # BCL config reuse
```

Field kinds: `FieldKeyword`, `FieldText`, `FieldInt`, `FieldFloat`,
`FieldBool`, `FieldTime`, `FieldVector`. Per-field options control
indexing, stored values, prefix/suffix/n-gram/fuzzy/phrase structures,
faceting, sorting, analyzers, and term-search participation. See
[query-dsl.md](query-dsl.md).

## HTTP server

```bash
cp .env.example .env     # set LOOKUPX_SESSION_SECRET (>=32 chars) + LOOKUPX_API_KEY
chmod 600 .env
go run ./cmd/lookupx serve -addr 127.0.0.1:8089
```

- Web console: <http://127.0.0.1:8089/> — first visit creates the admin
  account (or set `LOOKUPX_ADMIN_USERNAME`/`LOOKUPX_ADMIN_PASSWORD`).
- The default config (`config/lookupx.bcl`) defines generic `products`
  and `articles` indexes. Start empty with `-config ""`.
- API walkthrough: `examples/http_server/curl.sh`, reference:
  [http-api.md](http-api.md). Configuration: [config.md](config.md).
  Deployment: [operations.md](operations.md) and `deploy/README.md`.

## CLI

```bash
go run ./cmd/lookupx --help
go run ./cmd/lookupx demo -rows 10000
```

Commands include `serve`, `demo`, `search`, `persist-demo`,
`restore-search`, `validate`, `repair`, `compact`, `generations`, and
`plan`. Run `--help` for the current list and flags.
