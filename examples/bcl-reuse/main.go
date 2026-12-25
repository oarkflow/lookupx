// Command bcl-reuse verifies BCL variable references and reusable block
// spreads against the generic products example in config.bcl. It parses
// the config and checks the resolved datasources and indexes; it does not
// connect to a database and never prints the DSN value.
//
// Run from the repository root:
//
//	go run ./examples/bcl-reuse
package main

import (
	"fmt"
	"os"

	"github.com/oarkflow/bcl"
)

type config struct {
	Datasources []datasource `bcl:"datasource,block"`
	Indexes     []index      `bcl:"index,block"`
}

type datasource struct {
	ID      string   `bcl:",id"`
	Kind    string   `bcl:"kind"`
	Driver  string   `bcl:"driver"`
	DSN     string   `bcl:"dsn"`
	Query   string   `bcl:"query"`
	Columns []column `bcl:"column,block"`
}

type index struct {
	ID         string        `bcl:",id"`
	Schema     string        `bcl:"schema"`
	Datasource string        `bcl:"datasource"`
	Fields     []schemaField `bcl:"schema_field,block"`
	Bulk       bulkSettings  `bcl:"bulk"`
}

type column struct {
	ID         string `bcl:",id"`
	Kind       string `bcl:"kind"`
	Normalized bool   `bcl:"normalized"`
}

type schemaField struct {
	ID         string `bcl:",id"`
	Kind       string `bcl:"kind"`
	Indexed    bool   `bcl:"indexed"`
	Stored     bool   `bcl:"stored"`
	Lookup     bool   `bcl:"lookup"`
	Lowercase  bool   `bcl:"lowercase"`
	Prefix     bool   `bcl:"prefix"`
	TermSearch bool   `bcl:"term_search"`
}

type bulkSettings struct {
	BatchSize int `bcl:"batch_size"`
}

func main() {
	path := "examples/bcl-reuse/config.bcl"
	if len(os.Args) > 1 {
		path = os.Args[1]
	}
	data, err := os.ReadFile(path)
	if err != nil {
		fail("read config", err)
	}

	var cfg config
	if err := bcl.Unmarshal(data, &cfg); err != nil {
		fail("parse config", err)
	}
	if len(cfg.Datasources) == 0 || len(cfg.Indexes) == 0 {
		fail("verify config", fmt.Errorf("found %d datasources and %d indexes", len(cfg.Datasources), len(cfg.Indexes)))
	}

	wantDSN := os.Getenv("DATABASE_URL")
	for _, ds := range cfg.Datasources {
		if ds.DSN != wantDSN {
			fail("verify DSN", fmt.Errorf("datasource %q DSN does not match DATABASE_URL environment value", ds.ID))
		}
		columns := make(map[string]column, len(ds.Columns))
		for _, col := range ds.Columns {
			columns[col.ID] = col
		}
		for _, id := range []string{"sku", "title", "description"} {
			if _, ok := columns[id]; !ok {
				fail("verify shared datasource columns", fmt.Errorf("datasource %q missing %q", ds.ID, id))
			}
		}
		if ds.ID == "archive" {
			if _, ok := columns["archived"]; !ok {
				fail("verify datasource-local column", fmt.Errorf("datasource %q missing archived", ds.ID))
			}
		}
	}

	for _, idx := range cfg.Indexes {
		if idx.Schema != "record" {
			fail("verify shared index defaults", fmt.Errorf("index %q schema is %q", idx.ID, idx.Schema))
		}
		fields := make(map[string]schemaField, len(idx.Fields))
		for _, field := range idx.Fields {
			fields[field.ID] = field
		}
		if sku, ok := fields["sku"]; !ok || sku.Kind != "keyword" || !sku.Indexed || !sku.Stored || !sku.TermSearch {
			fail("verify shared schema fields", fmt.Errorf("index %q has invalid or missing sku field", idx.ID))
		}
		for _, id := range []string{"title", "description"} {
			field, ok := fields[id]
			if !ok || field.Kind != "text" || !field.Indexed || !field.Stored || !field.TermSearch {
				fail("verify shared schema fields", fmt.Errorf("index %q has invalid or missing field %q", idx.ID, id))
			}
		}
		if idx.Bulk.BatchSize != 32768 {
			fail("verify shared bulk settings", fmt.Errorf("index %q has batch_size %d", idx.ID, idx.Bulk.BatchSize))
		}
	}

	fmt.Printf("OK: %d datasources and %d indexes resolve shared variables, columns, schema fields, defaults, and bulk settings\n", len(cfg.Datasources), len(cfg.Indexes))
}

func fail(step string, err error) {
	fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
	os.Exit(1)
}
