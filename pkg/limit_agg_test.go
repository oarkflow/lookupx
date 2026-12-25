package lookupx

import (
	"fmt"
	"math"
	"testing"
)

func aggTestIndex(t *testing.T) *Index {
	t.Helper()
	ix, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body":     {Kind: FieldText, Indexed: true, Lowercase: true, TermSearch: true},
		"category": {Kind: FieldKeyword, Indexed: true, Lowercase: true, Facetable: true},
		"tags":     {Kind: FieldKeyword, Indexed: true, Lowercase: true},
		"price":    {Kind: FieldFloat, Indexed: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ix.Close() })
	for i := 1; i <= 100; i++ {
		cat := "books"
		if i > 50 {
			cat = "games"
		}
		tags := []any{"common"}
		if cat == "games" {
			tags = append(tags, "rare-in-books")
		}
		if i <= 5 {
			tags = append(tags, "rare-in-books")
		}
		if err := ix.Upsert(fmt.Sprintf("d%d", i), Document{
			"body": "product", "category": cat, "price": float64(i), "tags": tags,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return ix
}

func TestPercentilesAgg(t *testing.T) {
	ix := aggTestIndex(t)
	_, structured := ix.SearchExtended(SearchRequest{
		Query: MatchAll{},
		Aggregations2: []AggRequest2{{
			Name: "pct", Field: "price", Type: "percentiles",
			Percents: []float64{50, 95, 99},
		}},
	})
	pct := structured["pct"].Percentiles
	if math.Abs(pct["50"]-50.5) > 0.01 || math.Abs(pct["95"]-95.05) > 0.1 || math.Abs(pct["99"]-99.01) > 0.1 {
		t.Fatalf("exact percentiles: %v", pct)
	}
	// approx sketch within tolerance
	_, structured = ix.SearchExtended(SearchRequest{
		Query: MatchAll{},
		Aggregations2: []AggRequest2{{
			Name: "pct", Field: "price", Type: "percentiles", Approx: true,
			Percents: []float64{50, 95},
		}},
	})
	pct = structured["pct"].Percentiles
	if math.Abs(pct["50"]-50.5) > 3 || math.Abs(pct["95"]-95.05) > 3 {
		t.Fatalf("approx percentiles: %v", pct)
	}
	// legacy AggRequest type
	res := ix.Search(SearchRequest{
		Query:        MatchAll{},
		Aggregations: []AggRequest{{Name: "pct", Field: "price", Type: "percentiles"}},
	})
	if len(res.Aggregations["pct"].Buckets) != 7 {
		t.Fatalf("legacy percentiles buckets: %+v", res.Aggregations["pct"])
	}
}

func TestSignificantTermsAgg(t *testing.T) {
	ix := aggTestIndex(t)
	_, structured := ix.SearchExtended(SearchRequest{
		Query: Term{Field: "category", Value: "games"},
		Aggregations2: []AggRequest2{{
			Name: "sig", Field: "tags", Type: "significant_terms", Size: 5,
		}},
	})
	sig := structured["sig"].Significant
	if len(sig) == 0 || sig[0].Value != "rare-in-books" {
		t.Fatalf("significant terms: %+v", sig)
	}
	if sig[0].Count != 50 || sig[0].Background != 55 {
		t.Fatalf("significant counts: %+v", sig[0])
	}
}

func TestFilterGlobalAggAndPostFilter(t *testing.T) {
	ix := aggTestIndex(t)
	res, structured := ix.SearchExtended(SearchRequest{
		Query:      Term{Field: "category", Value: "books"},
		PostFilter: Range{Field: "price", LTE: 10.0},
		Facets:     []string{"category"},
		Aggregations2: []AggRequest2{
			{
				Name: "cheap", Type: "filter",
				Filter: Range{Field: "price", LT: 10.0},
				Sub:    []AggRequest2{{Name: "avg_price", Field: "price", Type: "stats"}},
			},
			{
				Name: "all", Type: "global",
				Sub: []AggRequest2{{Name: "cats", Field: "category", Type: "terms"}},
			},
			{
				Name: "by_cat", Field: "category", Type: "terms",
				Sub: []AggRequest2{{Name: "pct", Field: "price", Type: "percentiles", Percents: []float64{50}}},
			},
		},
	})
	// post_filter narrows hits to price<=10 within books (10 docs),
	// facets/aggs still over all 50 books.
	if res.Total != 10 {
		t.Fatalf("post_filter total %d", res.Total)
	}
	if len(res.Facets["category"]) != 1 || res.Facets["category"][0].Count != 50 {
		t.Fatalf("facets should ignore post_filter: %+v", res.Facets)
	}
	cheap := structured["cheap"]
	if cheap.DocCount != 9 || cheap.Sub["avg_price"].Stats == nil || cheap.Sub["avg_price"].Stats.Avg != 5 {
		t.Fatalf("filter agg: %+v", cheap)
	}
	all := structured["all"]
	if all.DocCount != 100 || len(all.Sub["cats"].Buckets) != 2 {
		t.Fatalf("global agg: %+v", all)
	}
	byCat := structured["by_cat"]
	if len(byCat.Buckets) != 1 || len(byCat.BucketSubs) != 1 ||
		math.Abs(byCat.BucketSubs[0]["pct"].Percentiles["50"]-25.5) > 0.01 {
		t.Fatalf("terms sub-agg: %+v", byCat)
	}
	// flattened legacy view present
	if _, ok := res.Aggregations["cheap.avg_price"]; !ok {
		t.Fatalf("flattened sub agg missing: %v", res.Aggregations)
	}
}
