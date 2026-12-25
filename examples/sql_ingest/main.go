// Command sql_ingest shows the SQL datasource pattern: a BCL config whose
// DSN comes only from the environment (no built-in fallback credential),
// parsed and built into a multi-index manager.
//
// Without DATABASE_URL it validates the config shape and exits. With a
// reachable database it builds the manager and reloads the index:
//
//	DATABASE_URL='postgres://user:pass@localhost:5432/shop?sslmode=disable' \
//	  go run ./examples/sql_ingest
//
// The query must return a stable id column; add seq_column + page_size in
// the datasource for keyset-paged, resumable imports of large tables
// (see docs/config.md). The database user needs SELECT only.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	lookupx "github.com/oarkflow/lookupx/pkg"
)

const configBCL = `
datasource "products_db" {
  kind "sql_query"
  driver "postgres"
  dsn env("DATABASE_URL")
  id_column "id"
  query {
    string "SELECT id, sku, title, description, category, price FROM products"
  }
  column "sku"         { field "sku"         kind "keyword" }
  column "title"       { field "title"       kind "text" }
  column "description" { field "description" kind "text" }
  column "category"    { field "category"    kind "keyword" }
  column "price"       { field "price"       kind "float" }
}

index "products" {
  schema "record"
  datasource "products_db"
  schema_field "sku"         { kind "keyword" indexed true stored true lookup true lowercase true }
  schema_field "title"       { kind "text"    indexed true stored true lowercase true term_search true }
  schema_field "description" { kind "text"    indexed true stored true lowercase true term_search true }
  schema_field "category"    { kind "keyword" indexed true stored true lowercase true facetable true }
  schema_field "price"       { kind "float"   indexed true stored true sortable true }
}
`

func main() {
	if os.Getenv("DATABASE_URL") == "" {
		fmt.Println("DATABASE_URL is not set; validating config shape only.")
		fmt.Println("Set DATABASE_URL to a PostgreSQL DSN with SELECT access to run the import.")
		// Parse with a placeholder so env() interpolation succeeds; the
		// placeholder is never connected to.
		os.Setenv("DATABASE_URL", "postgres://localhost/lookupx")
		cfg, err := lookupx.ParseBCLBytes([]byte(configBCL), nil)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("config OK: %d datasource(s), %d index(es)\n", len(cfg.Datasources), len(cfg.Indexes))
		return
	}

	cfg, err := lookupx.ParseBCLBytes([]byte(configBCL), nil)
	if err != nil {
		log.Fatal(err)
	}
	mgr, err := lookupx.BuildFromBCLConfig(context.Background(), cfg, nil)
	if err != nil {
		log.Fatal(err)
	}
	stats, err := mgr.Reload(context.Background(), "products")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("reloaded products: %+v\n", stats)

	ix, ok := mgr.Get("products")
	if !ok {
		log.Fatal("products index not registered")
	}
	res := ix.Search(lookupx.SearchRequest{
		Query:    lookupx.GlobalTerm{Words: []string{"wireless"}},
		Limit:    10,
		WithDocs: true,
	})
	fmt.Printf("search 'wireless': %d hits\n", res.Total)
	for _, hit := range res.Hits {
		fmt.Printf("  %s score=%.3f %v\n", hit.ID, hit.Score, hit.Doc["title"])
	}
}
