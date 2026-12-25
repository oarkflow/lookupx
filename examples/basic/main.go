// Command basic is the embedded LookupX quick start: create an index,
// upsert documents, then run ranked, faceted, fuzzy, and exact searches.
//
// Run from the repository root:
//
//	go run ./examples/basic
package main

import (
	"fmt"
	"log"

	lookupx "github.com/oarkflow/lookupx/pkg"
)

func main() {
	ix, err := lookupx.New(lookupx.Config{
		Schema: lookupx.Schema{Fields: map[string]lookupx.FieldOptions{
			"sku":         {Kind: lookupx.FieldKeyword, Indexed: true, Stored: true, Lookup: true, Prefix: true, Lowercase: true},
			"title":       {Kind: lookupx.FieldText, Indexed: true, Stored: true, Lowercase: true, Fuzzy: true, Phrase: true, TermSearch: true},
			"description": {Kind: lookupx.FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"category":    {Kind: lookupx.FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true, Sortable: true},
			"price":       {Kind: lookupx.FieldFloat, Indexed: true, Stored: true, Sortable: true},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer ix.Close()

	docs := map[string]lookupx.Document{
		"p1": {"sku": "KB-100", "title": "Wireless mechanical keyboard", "description": "Hot-swappable switches, aluminium frame, bluetooth and USB-C", "category": "keyboards", "price": 89.0},
		"p2": {"sku": "KB-200", "title": "Wired gaming keyboard", "description": "Low-latency wired keyboard with per-key RGB lighting", "category": "keyboards", "price": 129.0},
		"p3": {"sku": "MS-100", "title": "Wireless ergonomic mouse", "description": "Vertical wireless mouse that reduces wrist strain", "category": "mice", "price": 49.0},
		"p4": {"sku": "MN-100", "title": "27 inch 4K monitor", "description": "USB-C monitor with height-adjustable stand", "category": "monitors", "price": 399.0},
	}
	for id, doc := range docs {
		if err := ix.Upsert(id, doc); err != nil {
			log.Fatal(err)
		}
	}

	// Ranked fulltext search (BM25) across term-search fields, with facets.
	res := ix.Search(lookupx.SearchRequest{
		Query:    lookupx.MultiMatch{Fields: []string{"title", "description"}, FieldBoosts: map[string]float64{"title": 2}, Text: "wireless keyboard"},
		Limit:    10,
		WithDocs: true,
		Facets:   []string{"category"},
	})
	fmt.Printf("ranked search 'wireless keyboard': %d hits\n", res.Total)
	for _, hit := range res.Hits {
		fmt.Printf("  %-4s score=%.3f  %v\n", hit.ID, hit.Score, hit.Doc["title"])
	}
	fmt.Printf("  facets[category]: %v\n", res.Facets["category"])

	// Exact lookup by keyword field.
	res = ix.Search(lookupx.SearchRequest{
		Query:    lookupx.Term{Field: "sku", Value: "kb-200"},
		WithDocs: true,
	})
	fmt.Printf("exact sku=kb-200: %d hits", res.Total)
	if len(res.Hits) > 0 {
		fmt.Printf(" -> %v", res.Hits[0].Doc["title"])
	}
	fmt.Println()

	// Fuzzy title search tolerates a typo.
	res = ix.Search(lookupx.SearchRequest{
		Query:    lookupx.Fuzzy{Field: "title", Value: "keybord", Distance: 1},
		WithDocs: true,
	})
	fmt.Printf("fuzzy title~keybord: %d hits\n", res.Total)
	for _, hit := range res.Hits {
		fmt.Printf("  %-4s %v\n", hit.ID, hit.Doc["title"])
	}

	// Boolean + range filter, sorted by price.
	res = ix.Search(lookupx.SearchRequest{
		Query: lookupx.Bool{
			Filter: []lookupx.Query{
				lookupx.Term{Field: "category", Value: "keyboards"},
				lookupx.Range{Field: "price", LTE: 100.0},
			},
		},
		Sort:     []lookupx.SortField{{Field: "price"}},
		WithDocs: true,
	})
	fmt.Printf("keyboards under 100, by price: %d hits\n", res.Total)
	for _, hit := range res.Hits {
		fmt.Printf("  %-4s %v ($%v)\n", hit.ID, hit.Doc["title"], hit.Doc["price"])
	}
}
