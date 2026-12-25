// Command file_ingest loads JSON Lines documents into an embedded index
// and searches them. It is the simplest file-import pattern; the server
// also accepts CSV/TSV/XLSX/JSON/JSONL uploads over HTTP.
//
// Run from the repository root:
//
//	go run ./examples/file_ingest
//	go run ./examples/file_ingest -file examples/data/products.jsonl -q wireless
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	lookupx "github.com/oarkflow/lookupx/pkg"
)

func main() {
	file := flag.String("file", "examples/data/products.jsonl", "JSON Lines file, one document per line, with an id field")
	query := flag.String("q", "wireless", "space-separated search words")
	flag.Parse()

	ix, err := lookupx.New(lookupx.Config{
		Schema: lookupx.Schema{Fields: map[string]lookupx.FieldOptions{
			"sku":         {Kind: lookupx.FieldKeyword, Indexed: true, Stored: true, Lookup: true, Lowercase: true},
			"title":       {Kind: lookupx.FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"description": {Kind: lookupx.FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"category":    {Kind: lookupx.FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true},
			"price":       {Kind: lookupx.FieldFloat, Indexed: true, Stored: true, Sortable: true},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer ix.Close()

	f, err := os.Open(*file)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()

	n := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var doc lookupx.Document
		if err := json.Unmarshal([]byte(line), &doc); err != nil {
			log.Fatalf("line %d: %v", n+1, err)
		}
		id, _ := doc["id"].(string)
		if id == "" {
			log.Fatalf("line %d: missing string id", n+1)
		}
		delete(doc, "id")
		if err := ix.Upsert(id, doc); err != nil {
			log.Fatal(err)
		}
		n++
	}
	if err := sc.Err(); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("indexed %d documents from %s\n", n, *file)

	res := ix.Search(lookupx.SearchRequest{
		Query:    lookupx.GlobalTerm{Words: strings.Fields(strings.ToLower(*query))},
		Limit:    10,
		WithDocs: true,
		Facets:   []string{"category"},
	})
	fmt.Printf("search %q: %d hits\n", *query, res.Total)
	for _, hit := range res.Hits {
		fmt.Printf("  %-4s score=%.3f  %v\n", hit.ID, hit.Score, hit.Doc["title"])
	}
	fmt.Printf("facets[category]: %v\n", res.Facets["category"])
}
