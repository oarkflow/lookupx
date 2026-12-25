package lookupx

import (
	"math"
	"strings"
	"testing"
)

func coreIndex(t *testing.T, fields map[string]FieldOptions) *Index {
	t.Helper()
	ix, err := New(Config{Schema: Schema{Fields: fields}})
	if err != nil {
		t.Fatal(err)
	}
	return ix
}

func mustUpsert(t *testing.T, ix *Index, id string, doc Document) {
	t.Helper()
	if err := ix.Upsert(id, doc); err != nil {
		t.Fatal(err)
	}
}

func hitIDs(res Result) []string {
	out := make([]string, len(res.Hits))
	for i, h := range res.Hits {
		out[i] = h.ID
	}
	return out
}

func TestCoreAnalyzerDevanagariAndFolding(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"body": "काठमाडौं नेपालको राजधानी हो"})
	mustUpsert(t, ix, "2", Document{"body": "café résumé hello-world end. price 3.14"})
	toks := ix.Analyze("body", "काठमाडौं नेपालको")
	if len(toks) != 2 || toks[0].Term != "काठमाडौं" {
		t.Fatalf("devanagari tokens fragmented: %+v", toks)
	}
	if res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "काठमाडौं"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("devanagari search total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "cafe"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("ascii folding total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "world"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("hyphen split total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "3.14"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("decimal token total=%d", res.Total)
	}
}

func TestCoreStemQueryAnalysisAndStopwordPositions(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, Analyzer: "stem", Phrase: true},
	})
	mustUpsert(t, ix, "1", Document{"body": "running quickly"})
	mustUpsert(t, ix, "2", Document{"body": "state of the art design"})
	if res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "runs"}, Limit: 10}); res.Total != 1 || res.Hits[0].ID != "1" {
		t.Fatalf("stem query: %+v", res)
	}
	// Phrase with stopword gap: "state art" must not match "state of the art" at slop 0.
	if res := ix.Search(SearchRequest{Query: Phrase{Field: "body", Value: "state art"}, Limit: 10}); res.Total != 0 {
		t.Fatalf("stopword gap phrase total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Phrase{Field: "body", Value: "state of the art"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("full phrase total=%d", res.Total)
	}
}

func TestCoreUnknownAnalyzerAndLowercaseFalse(t *testing.T) {
	if _, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Analyzer: "nope"},
	}}}); err == nil {
		t.Fatal("unknown analyzer must error")
	}
	ix := coreIndex(t, map[string]FieldOptions{
		"code": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: false},
	})
	mustUpsert(t, ix, "1", Document{"code": "AbC"})
	if res := ix.Search(SearchRequest{Query: Term{Field: "code", Value: "abc"}, Limit: 10}); res.Total != 0 {
		t.Fatalf("Lowercase:false ignored, total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Term{Field: "code", Value: "AbC"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("exact case total=%d", res.Total)
	}
}

func TestCoreBoolShouldSemantics(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body":   {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"status": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"body": "alpha beta", "status": "active"})
	mustUpsert(t, ix, "2", Document{"body": "alpha", "status": "active"})
	mustUpsert(t, ix, "3", Document{"body": "beta", "status": "archived"})
	// Must + Should: should optional, boosts doc 1 above doc 2.
	res := ix.Search(SearchRequest{Query: Bool{
		Must:   []Query{Term{Field: "status", Value: "active"}},
		Should: []Query{Term{Field: "body", Value: "beta"}},
	}, Limit: 10})
	if res.Total != 2 || res.Hits[0].ID != "1" {
		t.Fatalf("bool should optional: total=%d hits=%v", res.Total, hitIDs(res))
	}
	// Percent min_should_match.
	res = ix.Search(SearchRequest{Query: Bool{
		Should:                []Query{Term{Field: "body", Value: "alpha"}, Term{Field: "body", Value: "beta"}},
		MinShouldMatchPercent: 100,
	}, Limit: 10})
	if res.Total != 1 || res.Hits[0].ID != "1" {
		t.Fatalf("msm percent: total=%d hits=%v", res.Total, hitIDs(res))
	}
	// Simple OR default vs AND operator.
	if res := ix.Search(SearchRequest{Query: Simple("body", "alpha gamma"), Limit: 10}); res.Total != 2 {
		t.Fatalf("simple OR total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: SimpleWithOperator("body", "alpha beta", "and"), Limit: 10}); res.Total != 1 {
		t.Fatalf("simple AND total=%d", res.Total)
	}
}

func TestCoreRankingBoostFacetsSort(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"title": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, Boost: 3},
		"body":  {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"cat":   {Kind: FieldKeyword, Indexed: true, Stored: true, Facetable: true, Lowercase: true},
		"price": {Kind: FieldFloat, Sortable: true},
	})
	mustUpsert(t, ix, "1", Document{"title": "engine", "body": "filler words here", "cat": "a", "price": 30.0})
	mustUpsert(t, ix, "2", Document{"title": "other", "body": "engine engine engine", "cat": "b", "price": 10.0})
	mustUpsert(t, ix, "3", Document{"title": "other", "body": "engine", "cat": "a"})
	res := ix.Search(SearchRequest{Query: GlobalTerm{Words: []string{"engine"}}, Limit: 10, Facets: []string{"cat"}})
	if res.Total != 3 || res.Hits[0].ID != "1" {
		t.Fatalf("field boost ranking: %v", hitIDs(res))
	}
	if len(res.Facets["cat"]) != 2 {
		t.Fatalf("facets dropped: %+v", res.Facets)
	}
	// Explicit sort overrides order, scores still computed, missing last even desc.
	res = ix.Search(SearchRequest{Query: GlobalTerm{Words: []string{"engine"}}, Limit: 10,
		Sort: []SortField{{Field: "price", Desc: true, Missing: "last"}}})
	if got := hitIDs(res); got[0] != "1" || got[1] != "2" || got[2] != "3" {
		t.Fatalf("sort missing desc: %v", got)
	}
	if res.Hits[0].Score <= 0 {
		t.Fatalf("score not computed under sort: %+v", res.Hits[0])
	}
	// _score sort.
	res = ix.Search(SearchRequest{Query: Term{Field: "body", Value: "engine"}, Limit: 10,
		Sort: []SortField{{Field: "_score", Desc: true}}})
	if res.Hits[0].ID != "2" {
		t.Fatalf("_score sort: %v", hitIDs(res))
	}
	// Explain contains idf/tf/boost.
	res = ix.Search(SearchRequest{Query: Term{Field: "title", Value: "engine"}, Limit: 10, Explain: true})
	if len(res.Hits) == 0 || !strings.Contains(res.Hits[0].Explanation, "idf=") || !strings.Contains(res.Hits[0].Explanation, "boost=3") {
		t.Fatalf("explain: %+v", res.Hits)
	}
}

func TestCoreCompoundAndContainsVerification(t *testing.T) {
	ix, err := New(Config{
		Schema: Schema{Fields: map[string]FieldOptions{
			"tenant": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
			"status": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
			"email":  {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Ngram: true, MinGram: 3, MaxGram: 3},
		}},
		Compounds: [][]string{{"tenant", "status"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	mustUpsert(t, ix, "1", Document{"tenant": "acme", "status": "active", "email": "abcxbcd@example.com"})
	mustUpsert(t, ix, "2", Document{"tenant": "acme", "status": "archived", "email": "abcd@example.com"})
	res := ix.Search(SearchRequest{Query: Compound{Fields: []string{"tenant", "status"}, Values: []string{"acme", "active"}}, Limit: 10})
	if res.Total != 1 || res.Hits[0].ID != "1" {
		t.Fatalf("compound: total=%d hits=%v", res.Total, hitIDs(res))
	}
	// "abcd" grams {abc,bcd} both occur in doc1 without the substring: must not match.
	res = ix.Search(SearchRequest{Query: Contains{Field: "email", Value: "abcd"}, Limit: 10})
	if res.Total != 1 || res.Hits[0].ID != "2" {
		t.Fatalf("contains false positive: total=%d hits=%v", res.Total, hitIDs(res))
	}
	// Keyword prefix/suffix/fuzzy without opt-in: dictionary fallback.
	if res := ix.Search(SearchRequest{Query: Prefix{Field: "tenant", Value: "ac"}, Limit: 10}); res.Total != 2 {
		t.Fatalf("prefix fallback total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Suffix{Field: "tenant", Value: "me"}, Limit: 10}); res.Total != 2 {
		t.Fatalf("suffix fallback total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: Fuzzy{Field: "tenant", Value: "acmf", Distance: 1}, Limit: 10}); res.Total != 2 {
		t.Fatalf("fuzzy fallback total=%d", res.Total)
	}
}

func TestCoreExistsValidationNestedClone(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"name":  {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
		"price": {Kind: FieldFloat, Sortable: true},
		"addr":  {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"name": "", "price": 5.0})
	mustUpsert(t, ix, "2", Document{"name": "x"})
	if res := ix.Search(SearchRequest{Query: Exists{Field: "name"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("exists empty total=%d", res.Total)
	}
	if err := ix.Upsert("3", Document{"price": math.NaN()}); err == nil {
		t.Fatal("NaN must be rejected")
	}
	if err := ix.Upsert("3", Document{"price": "not-a-number"}); err == nil {
		t.Fatal("invalid numeric must be rejected")
	}
	nested := Document{"addr": map[string]any{"city": "ktm"}}
	// addr.city is not in schema; nested flattening must not index garbage.
	mustUpsert(t, ix, "4", nested)
	nested["addr"].(map[string]any)["city"] = "mutated"
	doc, _ := ix.Get("4")
	if doc["addr"].(map[string]any)["city"] != "ktm" {
		t.Fatalf("deep clone failed: %+v", doc)
	}
	if _, err := ix.SearchE(SearchRequest{Query: Term{Field: "nope", Value: "x"}}); err == nil {
		t.Fatal("unknown field must error via SearchE")
	}
}

func TestCoreGeoSuggestHybrid(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"loc":  {Kind: FieldGeo, Stored: true},
		"vec":  {Kind: FieldVector, Dim: 2},
	})
	mustUpsert(t, ix, "ktm", Document{"body": "search engine fast", "loc": "27.7172,85.3240", "vec": []float64{1, 0}})
	mustUpsert(t, ix, "pkr", Document{"body": "search slow", "loc": "28.2096,83.9856", "vec": []float64{0, 1}})
	res := ix.Search(SearchRequest{Query: GeoDistance{Field: "loc", Lat: 27.7172, Lon: 85.3240, RadiusKm: 50}, Limit: 10})
	if res.Total != 1 || res.Hits[0].ID != "ktm" {
		t.Fatalf("geo distance: %+v", res)
	}
	res = ix.Search(SearchRequest{Query: MatchAll{}, Limit: 10, Sort: []SortField{{Field: "loc", Lat: 28.2096, Lon: 83.9856}}})
	if res.Hits[0].ID != "pkr" {
		t.Fatalf("geo sort: %v", hitIDs(res))
	}
	sug := ix.Suggest("body", "sea", 5)
	if len(sug) == 0 || sug[0].Term != "search" {
		t.Fatalf("suggest: %+v", sug)
	}
	spell := ix.Spellcheck("body", "serach", 5)
	if len(spell) == 0 || spell[0].Term != "search" {
		t.Fatalf("spellcheck transposition: %+v", spell)
	}
	hybrid := ix.HybridSearch(
		SearchRequest{Query: Term{Field: "body", Value: "engine"}},
		VectorQuery{Field: "vec", Vector: []float64{1, 0}, K: 2, Metric: "cosine"}, 60, 2)
	if len(hybrid.Hits) == 0 || hybrid.Hits[0].ID != "ktm" {
		t.Fatalf("hybrid: %+v", hybrid.Hits)
	}
	if recall := ix.VectorRecall("vec", []float64{1, 0}, 1, "cosine"); recall != 1 {
		t.Fatalf("recall=%v", recall)
	}
}

func TestCoreHighlightEscaped(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"body": "<script>alert(1)</script> engine नेपाल"})
	res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "engine"}, Limit: 10,
		Highlight: &HighlightOptions{Fields: []string{"body"}}})
	if len(res.Hits) == 0 || len(res.Hits[0].Highlights) == 0 {
		t.Fatalf("no highlights: %+v", res.Hits)
	}
	frag := res.Hits[0].Highlights[0].Fragments[0]
	if strings.Contains(frag, "<script>") || !strings.Contains(frag, "<mark>engine</mark>") {
		t.Fatalf("highlight not escaped: %s", frag)
	}
}

func TestCoreMatchQueryStringConstantDisMax(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"title": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"body":  {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"title": "fast engine", "body": "slow"})
	mustUpsert(t, ix, "2", Document{"title": "slow", "body": "fast engine"})
	if res := ix.Search(SearchRequest{Query: Match{Field: "title", Text: "fast engine", Operator: "and"}, Limit: 10}); res.Total != 1 {
		t.Fatalf("match and total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: MultiMatch{Fields: []string{"title", "body"}, Text: "engine"}, Limit: 10}); res.Total != 2 {
		t.Fatalf("multimatch total=%d", res.Total)
	}
	if res := ix.Search(SearchRequest{Query: QueryString{DefaultField: "title", Query: "+fast -slow"}, Limit: 10}); res.Total != 1 || res.Hits[0].ID != "1" {
		t.Fatalf("querystring: %+v", res)
	}
	res := ix.Search(SearchRequest{Query: ConstantScore{Q: Term{Field: "title", Value: "fast"}, Score: 7}, Limit: 10})
	if len(res.Hits) == 0 || res.Hits[0].Score != 7 {
		t.Fatalf("constant score: %+v", res.Hits)
	}
	res = ix.Search(SearchRequest{Query: DisMax{Queries: []Query{
		Term{Field: "title", Value: "engine"}, Term{Field: "body", Value: "engine"}}, TieBreaker: 0.1}, Limit: 10})
	if res.Total != 2 {
		t.Fatalf("dismax total=%d", res.Total)
	}
}

func TestCoreAggregationsMultiValue(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"tags":  {Kind: FieldKeyword, Indexed: true, Stored: true, Facetable: true, Lowercase: true},
		"price": {Kind: FieldFloat, Sortable: true, Facetable: true},
	})
	mustUpsert(t, ix, "1", Document{"tags": []any{"a", "b"}, "price": []any{5.0, 50.0}})
	mustUpsert(t, ix, "2", Document{"tags": []any{"a"}, "price": 15.0})
	res := ix.Search(SearchRequest{Query: MatchAll{}, Limit: 10, Facets: []string{"tags"},
		Aggregations: []AggRequest{
			{Name: "price_stats", Field: "price", Type: "stats"},
			{Name: "tag_card", Field: "tags", Type: "cardinality"},
		}})
	counts := map[string]int{}
	for _, b := range res.Facets["tags"] {
		counts[b.Value] = b.Count
	}
	if counts["a"] != 2 || counts["b"] != 1 {
		t.Fatalf("multi-value facets: %+v", counts)
	}
	if res.Aggregations["price_stats"].Stats == nil || res.Aggregations["price_stats"].Stats.Max != 50 {
		t.Fatalf("stats agg: %+v", res.Aggregations)
	}
	if res.Aggregations["tag_card"].Cardinality != 2 {
		t.Fatalf("cardinality: %+v", res.Aggregations)
	}
	// Sort mode max uses the largest multi-value.
	res = ix.Search(SearchRequest{Query: MatchAll{}, Limit: 10, Sort: []SortField{{Field: "price", Mode: "max"}}})
	if res.Hits[0].ID != "2" {
		t.Fatalf("sort mode max: %v", hitIDs(res))
	}
}

func TestCoreSearchAfterUpdateDeleteByQuery(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body":   {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"status": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
	})
	for i := 0; i < 5; i++ {
		mustUpsert(t, ix, string(rune('a'+i)), Document{"body": "engine", "status": "active"})
	}
	page1 := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "engine"}, Limit: 2})
	page2 := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "engine"}, Limit: 2, SearchAfter: page1.NextSearchAfter})
	seen := map[string]bool{}
	for _, h := range append(page1.Hits, page2.Hits...) {
		if seen[h.ID] {
			t.Fatalf("search_after duplicate %s", h.ID)
		}
		seen[h.ID] = true
	}
	if len(seen) != 4 {
		t.Fatalf("search_after pages: %v", seen)
	}
	if err := ix.Update("a", Document{"status": "archived"}); err != nil {
		t.Fatal(err)
	}
	doc, _ := ix.Get("a")
	if doc["status"] != "archived" || doc["body"] != "engine" {
		t.Fatalf("partial update: %+v", doc)
	}
	n, err := ix.DeleteByQuery(Term{Field: "status", Value: "active"})
	if err != nil || n != 4 {
		t.Fatalf("delete by query n=%d err=%v", n, err)
	}
}

func TestCoreStructures(t *testing.T) {
	f := NewFST()
	f.Add("search", 5)
	f.Add("sea", 10)
	f.Add("seal", 1)
	if got := f.Complete("sea", 2); len(got) != 2 || got[0] != "sea" || got[1] != "search" {
		t.Fatalf("fst weighted complete: %v", got)
	}
	c := NewCuckoo(1024)
	for i := 0; i < 500; i++ {
		if !c.Add(string(rune(i)) + "-key") {
			t.Fatalf("cuckoo add %d failed", i)
		}
	}
	if !c.Has(string(rune(42)) + "-key") {
		t.Fatal("cuckoo has")
	}
	if !c.Delete(string(rune(42))+"-key") || c.Has(string(rune(42))+"-key") {
		t.Fatal("cuckoo delete")
	}
	keys := []string{"a", "bb", "ccc", "dddd", "eeeee"}
	p := NewPerfectHash(keys)
	for i, k := range keys {
		if v, ok := p.Get(k); !ok || v != i {
			t.Fatalf("perfect hash %s -> %d,%v", k, v, ok)
		}
	}
	if _, ok := p.Get("missing"); ok {
		t.Fatal("perfect hash false positive")
	}
	rr := NewReverseRadix()
	rr.Add("काठमाडौं", "1")
	if got := rr.Suffix("डौं"); len(got) != 1 {
		t.Fatalf("reverse radix utf8: %v", got)
	}
}

func TestCoreShardMerge(t *testing.T) {
	mk := func() *Index {
		return coreIndex(t, map[string]FieldOptions{
			"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
			"cat":  {Kind: FieldKeyword, Indexed: true, Stored: true, Facetable: true, Lowercase: true},
		})
	}
	s1, s2 := mk(), mk()
	mustUpsert(t, s1, "1", Document{"body": "engine", "cat": "a"})
	mustUpsert(t, s2, "2", Document{"body": "engine engine engine", "cat": "a"})
	res := NewShardSet(s1, s2).Search(SearchRequest{Query: Term{Field: "body", Value: "engine"}, Limit: 10, Facets: []string{"cat"}})
	if res.Total != 2 || res.Hits[0].ID != "2" {
		t.Fatalf("shard merge: total=%d hits=%v", res.Total, hitIDs(res))
	}
	if len(res.Facets["cat"]) != 1 || res.Facets["cat"][0].Count != 2 {
		t.Fatalf("shard facets: %+v", res.Facets)
	}
}

func TestCorePercolatorMoreLikeThisCollapse(t *testing.T) {
	ix := coreIndex(t, map[string]FieldOptions{
		"body":  {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
		"group": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
	})
	mustUpsert(t, ix, "1", Document{"body": "golang search engine", "group": "g1"})
	mustUpsert(t, ix, "2", Document{"body": "golang search", "group": "g1"})
	mustUpsert(t, ix, "3", Document{"body": "cooking recipes", "group": "g2"})
	res := ix.Search(SearchRequest{Query: Term{Field: "body", Value: "golang"}, Limit: 10, CollapseField: "group"})
	if len(res.Hits) != 1 || res.CollapsedTotal != 1 {
		t.Fatalf("collapse: %+v", res)
	}
	mlt := ix.Search(SearchRequest{Query: MoreLikeThis{Fields: []string{"body"}, LikeID: "1"}, Limit: 10})
	if len(mlt.Hits) == 0 || mlt.Hits[0].ID != "2" {
		t.Fatalf("more like this: %+v", mlt.Hits)
	}
	perc := NewPercolator(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
	}}})
	perc.Register("q1", Term{Field: "body", Value: "golang"})
	perc.Register("q2", Term{Field: "body", Value: "cooking"})
	matched, err := perc.Match(Document{"body": "golang release"})
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 1 || matched[0] != "q1" {
		t.Fatalf("percolator: %v", matched)
	}
}
