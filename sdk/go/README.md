# LookupX Go client

Typed, standard-library-only client for the LookupX HTTP API.

```bash
go get github.com/oarkflow/lookupx/sdk/go
```

> The module's `go` directive matches the server repo toolchain
> (1.27.4); the client code itself uses no post-1.21 language features,
> so lowering the directive in a vendored copy is safe.

```go
package main

import (
	"context"
	"fmt"
	"log"

	lookupx "github.com/oarkflow/lookupx/sdk/go"
)

func main() {
	ctx := context.Background()
	c := lookupx.New("http://127.0.0.1:8089", "YOUR_API_KEY")

	err := c.CreateIndex(ctx, lookupx.CreateIndexRequest{
		ID: "products",
		Fields: map[string]lookupx.FieldOptions{
			"title":    {Kind: "text", Indexed: true, Stored: true, Lowercase: true, Phrase: true},
			"category": {Kind: "keyword", Indexed: true, Stored: true, Lowercase: true, Facetable: true},
			"price":    {Kind: "float", Indexed: true, Stored: true, Sortable: true},
		},
	})
	if err != nil {
		log.Fatal(err) // *lookupx.Error carries Status/Code/Message/RequestID
	}

	_, err = c.Bulk(ctx, "products", map[string]lookupx.Document{
		"p1": {"title": "Wireless mechanical keyboard", "category": "keyboards", "price": 120},
		"p2": {"title": "Wireless ergonomic mouse", "category": "mice", "price": 45},
	})
	if err != nil {
		log.Fatal(err)
	}

	res, err := c.Search(ctx, "products", lookupx.Query{
		Type: "multi_match", Fields: []string{"title"}, Text: "wireless keyboard",
		Verbose: true, Limit: 10,
		Aggregations: []lookupx.Aggregation{{Name: "by_category", Field: "category", Type: "terms"}},
		Highlight:    &lookupx.Highlight{Fields: []string{"title"}},
		Explain:      true,
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, hit := range res.Hits {
		fmt.Printf("%.3f %v\n", hit.Score, hit.Doc["title"])
	}
	fmt.Println("total", res.Total, "aggs", res.Aggregations["by_category"].Buckets)
}
```

Covered: health, index create/delete/list, doc upsert/get/patch/delete,
bulk NDJSON, search (full query DSL), count, delete-by-query, suggest,
analyze, percolator register/delete/match. Full query reference:
`docs/http-api.md` in the server repository.
