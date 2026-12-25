//go:build !race

package lookupx

import (
	"strconv"
	"testing"
)

// Race instrumentation deliberately discards pooled workspaces. Measure
// warmed, reusable destination buffers in a normal build.
func TestReusableSearchAllocations(t *testing.T) {
	cfg := reviewConfig()
	cfg.Schema.Fields["price"] = FieldOptions{Kind: FieldInt}
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	for i := 0; i < 100; i++ {
		if err := ix.Upsert(strconv.Itoa(i), Document{"kind": "red", "price": i}); err != nil {
			t.Fatal(err)
		}
	}
	var term Query = Term{"kind", "red"}
	bound := Range{Field: "price", GTE: 15, LT: 90}
	dst := make([]Hit, 0, 8)
	for _, q := range []Query{
		term, Prefix{"kind", "re"}, Terms{"kind", []string{"red", "red"}}, bound,
		Bool{Must: []Query{term}, Filter: []Query{bound}},
		Bool{Filter: []Query{term, bound}},
		Bool{Filter: []Query{term, bound}, MustNot: []Query{Term{"kind", "blue"}}},
		And{term, bound},
		Or{term},
		Not{Term{"kind", "blue"}},
		Not{Range{Field: "price", GTE: 1000}},
	} {
		req := SearchRequest{Query: q, Limit: 8}
		if n := testing.AllocsPerRun(100, func() {
			_, hits := ix.SearchInto(req, dst)
			if len(hits) != 8 {
				t.Fatal("unexpected page length")
			}
		}); n != 0 {
			t.Errorf("%T: %.2f allocations per search", q, n)
		}
	}
	if n := testing.AllocsPerRun(100, func() {
		if ix.Count(term) != 100 {
			t.Fatal("count")
		}
	}); n != 0 {
		t.Errorf("count: %.2f allocations", n)
	}
}
