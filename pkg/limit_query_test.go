package lookupx

import (
	"fmt"
	"testing"
	"time"
)

func limitTestIndex(t *testing.T) *Index {
	t.Helper()
	ix, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body":      {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
		"title":     {Kind: FieldText, Indexed: true, Lowercase: true},
		"tags":      {Kind: FieldKeyword, Indexed: true, Lowercase: true},
		"required":  {Kind: FieldInt, Indexed: true},
		"price":     {Kind: FieldFloat, Indexed: true},
		"pagerank":  {Kind: FieldFloat, Indexed: true},
		"join":      {Kind: FieldKeyword, Indexed: true, Lowercase: true},
		"parent_id": {Kind: FieldKeyword, Indexed: true},
		"emb":       {Kind: FieldKeyword, StoredOnly: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ix.Close() })
	return ix
}

func limitHitIDs(res Result) map[string]bool {
	out := map[string]bool{}
	for _, h := range res.Hits {
		out[h.ID] = true
	}
	return out
}

func TestSpanQueries(t *testing.T) {
	ix := limitTestIndex(t)
	docs := map[string]string{
		"a": "the quick brown fox jumps",
		"b": "quick fox",
		"c": "fox quick brown",
		"d": "quick red red red fox",
		"e": "nothing here",
	}
	for id, body := range docs {
		if err := ix.Upsert(id, Document{"body": body}); err != nil {
			t.Fatal(err)
		}
	}
	// span_term
	res := ix.Search(SearchRequest{Query: SpanTerm{Field: "body", Value: "quick"}, Limit: 10})
	if res.Total != 4 {
		t.Fatalf("span_term total %d hits %+v", res.Total, res.Hits)
	}
	// span_near in order slop 1: a (quick _ fox), b (adjacent)
	res = ix.Search(SearchRequest{Query: SpanNear{
		Clauses: []SpanQuery{SpanTerm{Field: "body", Value: "quick"}, SpanTerm{Field: "body", Value: "fox"}},
		Slop:    1, InOrder: true,
	}, Limit: 10})
	ids := limitHitIDs(res)
	if !ids["a"] || !ids["b"] || ids["c"] || ids["d"] {
		t.Fatalf("span_near ordered slop1: %+v", ids)
	}
	if res.Hits[0].Score <= 0 {
		t.Fatalf("span_near should be BM25 scored: %+v", res.Hits)
	}
	// unordered slop 1 adds c
	res = ix.Search(SearchRequest{Query: SpanNear{
		Clauses: []SpanQuery{SpanTerm{Field: "body", Value: "quick"}, SpanTerm{Field: "body", Value: "fox"}},
		Slop:    1,
	}, Limit: 10})
	if !limitHitIDs(res)["c"] || limitHitIDs(res)["d"] {
		t.Fatalf("span_near unordered: %+v", limitHitIDs(res))
	}
	// span_or
	res = ix.Search(SearchRequest{Query: SpanOr{Clauses: []SpanQuery{
		SpanTerm{Field: "body", Value: "jumps"}, SpanTerm{Field: "body", Value: "nothing"},
	}}, Limit: 10})
	if res.Total != 2 {
		t.Fatalf("span_or total %d", res.Total)
	}
	// span_not: quick not within 1 after... exclude brown overlapping window
	res = ix.Search(SearchRequest{Query: SpanNot{
		Include: SpanTerm{Field: "body", Value: "quick"},
		Exclude: SpanTerm{Field: "body", Value: "brown"},
		Pre:     1, Post: 1,
	}, Limit: 10})
	ids = limitHitIDs(res)
	if ids["a"] || ids["c"] || !ids["b"] || !ids["d"] {
		t.Fatalf("span_not: %+v", ids)
	}
	// validation
	if err := ix.ValidateQuery(SpanNear{Clauses: []SpanQuery{
		SpanTerm{Field: "body", Value: "x"}, SpanTerm{Field: "title", Value: "y"},
	}}); err == nil {
		t.Fatal("span_near mixed fields should fail validation")
	}
	if err := ix.ValidateQuery(SpanTerm{Field: "nope", Value: "x"}); err == nil {
		t.Fatal("span_term unknown field should fail")
	}
}

func TestSpanTextFallbackNoPhrase(t *testing.T) {
	ix := limitTestIndex(t) // title has no Phrase:true
	_ = ix.Upsert("a", Document{"title": "quick brown fox"})
	_ = ix.Upsert("b", Document{"title": "fox quick"})
	res := ix.Search(SearchRequest{Query: SpanNear{
		Clauses: []SpanQuery{SpanTerm{Field: "title", Value: "quick"}, SpanTerm{Field: "title", Value: "fox"}},
		Slop:    1, InOrder: true,
	}, Limit: 10})
	ids := limitHitIDs(res)
	if !ids["a"] || ids["b"] {
		t.Fatalf("span fallback: %+v", ids)
	}
}

func TestIntervalsQuery(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("a", Document{"body": "quick brown fox jumps high"})
	_ = ix.Upsert("b", Document{"body": "fox quick"})
	_ = ix.Upsert("c", Document{"body": "quick red red red fox"})
	// match max_gaps 1 ordered
	res := ix.Search(SearchRequest{Query: Intervals{Field: "body", Rule: IntervalsMatch{
		Query: "quick fox", MaxGaps: 1, Ordered: true,
	}}, Limit: 10})
	if !limitHitIDs(res)["a"] || limitHitIDs(res)["b"] || limitHitIDs(res)["c"] {
		t.Fatalf("intervals match: %+v", limitHitIDs(res))
	}
	// all_of: (quick fox within 1) AND jumps within 2 of that
	res = ix.Search(SearchRequest{Query: Intervals{Field: "body", Rule: IntervalsAllOf{
		MaxGaps: 2, Ordered: true,
		Rules: []IntervalsRule{
			IntervalsMatch{Query: "quick fox", MaxGaps: 1, Ordered: true},
			IntervalsMatch{Query: "jumps", MaxGaps: 0, Ordered: true},
		},
	}}, Limit: 10})
	if res.Total != 1 || !limitHitIDs(res)["a"] {
		t.Fatalf("intervals all_of: %+v", limitHitIDs(res))
	}
	// any_of
	res = ix.Search(SearchRequest{Query: Intervals{Field: "body", Rule: IntervalsAnyOf{
		Rules: []IntervalsRule{
			IntervalsMatch{Query: "jumps"},
			IntervalsMatch{Query: "red"},
		},
	}}, Limit: 10})
	if res.Total != 2 {
		t.Fatalf("intervals any_of total %d", res.Total)
	}
	if err := ix.ValidateQuery(Intervals{Field: "body", Rule: IntervalsMatch{Query: " "}}); err == nil {
		t.Fatal("intervals empty match should fail")
	}
}

func TestTermsSetQuery(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("a", Document{"tags": []any{"red", "blue", "green"}, "required": 2})
	_ = ix.Upsert("b", Document{"tags": []any{"red"}, "required": 2})
	_ = ix.Upsert("c", Document{"tags": []any{"blue", "green"}, "required": 3})
	_ = ix.Upsert("d", Document{"tags": []any{"red", "blue"}}) // no required field
	res := ix.Search(SearchRequest{Query: TermsSet{
		Field: "tags", Terms: []string{"red", "blue", "green"},
		MinimumShouldMatchField: "required",
	}, Limit: 10})
	ids := limitHitIDs(res)
	if !ids["a"] || ids["b"] || ids["c"] || ids["d"] {
		t.Fatalf("terms_set msm_field: %+v", ids)
	}
	res = ix.Search(SearchRequest{Query: TermsSet{
		Field: "tags", Terms: []string{"red", "blue", "green"}, MinimumShouldMatch: 2,
	}, Limit: 10})
	ids = limitHitIDs(res)
	if !ids["a"] || !ids["c"] || !ids["d"] || ids["b"] {
		t.Fatalf("terms_set count: %+v", ids)
	}
	if res.Hits[0].ID != "a" {
		t.Fatalf("terms_set score should rank 3-match first: %+v", res.Hits)
	}
}

func TestRankFeatureQuery(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("a", Document{"body": "search engine", "pagerank": 100.0})
	_ = ix.Upsert("b", Document{"body": "search engine", "pagerank": 1.0})
	_ = ix.Upsert("c", Document{"body": "search engine"})
	// saturation alone
	res := ix.Search(SearchRequest{Query: RankFeature{Field: "pagerank", Pivot: 8}, Limit: 10})
	if res.Total != 2 || res.Hits[0].ID != "a" {
		t.Fatalf("rank_feature saturation: %+v", res.Hits)
	}
	// combined with match: pagerank breaks tie
	res = ix.Search(SearchRequest{Query: Bool{
		Must:   []Query{Match{Field: "body", Text: "search"}},
		Should: []Query{RankFeature{Field: "pagerank", Function: "log", ScalingFactor: 1, Boost: 2}},
	}, Limit: 10})
	if res.Hits[0].ID != "a" {
		t.Fatalf("rank_feature combined: %+v", res.Hits)
	}
	if err := ix.ValidateQuery(RankFeature{Field: "pagerank", Function: "bogus"}); err == nil {
		t.Fatal("rank_feature bad function should fail")
	}
}

func TestSparseVectorQuery(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("a", Document{"emb": map[string]any{"x": 1.0, "y": 2.0}})
	_ = ix.Upsert("b", Document{"emb": map[string]any{"x": 0.1, "z": 5.0}})
	_ = ix.Upsert("c", Document{"emb": map[string]any{"z": 1.0}})
	res := ix.Search(SearchRequest{Query: SparseVector{
		Field: "emb", Vector: map[string]float64{"x": 1, "y": 1},
	}, Limit: 10})
	if res.Total != 2 || res.Hits[0].ID != "a" || res.Hits[0].Score != 3 {
		t.Fatalf("sparse map: %+v", res.Hits)
	}
	// text-field term weights
	_ = ix.Upsert("d", Document{"body": "apple apple banana"})
	_ = ix.Upsert("e", Document{"body": "banana"})
	res = ix.Search(SearchRequest{Query: SparseVector{
		Field: "body", Vector: map[string]float64{"apple": 2, "banana": 1},
	}, Limit: 10})
	if res.Hits[0].ID != "d" {
		t.Fatalf("sparse text: %+v", res.Hits)
	}
}

func TestNestedQuery(t *testing.T) {
	ix := limitTestIndex(t)
	// a: alice wrote "great", bob wrote "bad" — same-object binding:
	// author=alice AND text=bad must NOT match a.
	_ = ix.Upsert("a", Document{"comments": []any{
		map[string]any{"author": "alice", "text": "great"},
		map[string]any{"author": "bob", "text": "bad"},
	}})
	_ = ix.Upsert("b", Document{"comments": []any{
		map[string]any{"author": "alice", "text": "bad"},
	}})
	res := ix.Search(SearchRequest{Query: Nested{
		Path: "comments",
		Query: Bool{Must: []Query{
			Term{Field: "author", Value: "alice"},
			Term{Field: "text", Value: "bad"},
		}},
	}, Limit: 10})
	ids := limitHitIDs(res)
	if ids["a"] || !ids["b"] {
		t.Fatalf("nested same-object: %+v", ids)
	}
	res = ix.Search(SearchRequest{Query: Nested{
		Path:  "comments",
		Query: Term{Field: "comments.author", Value: "alice"},
	}, Limit: 10})
	if res.Total != 2 {
		t.Fatalf("nested qualified field total %d", res.Total)
	}
}

func TestHasChildHasParent(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("q1", Document{"join": "question", "body": "how search works"})
	_ = ix.Upsert("q2", Document{"join": "question", "body": "unanswered topic"})
	_ = ix.Upsert("a1", Document{"join": "answer", "parent_id": "q1", "body": "inverted index"})
	_ = ix.Upsert("a2", Document{"join": "answer", "parent_id": "q1", "body": "bm25 ranking"})
	_ = ix.Upsert("a3", Document{"join": "answer", "parent_id": "q2", "body": "spam"})
	res := ix.Search(SearchRequest{Query: HasChild{
		ChildType: "answer", ParentType: "question",
		Query: Match{Field: "body", Text: "index"},
	}, Limit: 10})
	if res.Total != 1 || !limitHitIDs(res)["q1"] {
		t.Fatalf("has_child: %+v", limitHitIDs(res))
	}
	res = ix.Search(SearchRequest{Query: HasChild{
		ChildType: "answer", ParentType: "question", MinChildren: 2,
	}, Limit: 10})
	if res.Total != 1 || !limitHitIDs(res)["q1"] {
		t.Fatalf("has_child min: %+v", limitHitIDs(res))
	}
	res = ix.Search(SearchRequest{Query: HasParent{
		ParentType: "question", ChildType: "answer",
		Query: Match{Field: "body", Text: "search"},
	}, Limit: 10})
	ids := limitHitIDs(res)
	if !ids["a1"] || !ids["a2"] || ids["a3"] {
		t.Fatalf("has_parent: %+v", ids)
	}
}

func TestSortKeySearchAfter(t *testing.T) {
	ix := limitTestIndex(t)
	for i := 0; i < 10; i++ {
		doc := Document{"body": "item", "price": float64(i % 3)} // ties
		if i == 9 {
			doc = Document{"body": "item"} // missing price
		}
		_ = ix.Upsert(fmt.Sprintf("d%d", i), doc)
	}
	sortFields := []SortField{{Field: "price"}, {Field: "body"}}
	var seen []string
	cursor := ""
	for page := 0; page < 6; page++ {
		res := ix.Search(SearchRequest{
			Query: MatchAll{}, Sort: sortFields, Limit: 3, SearchAfter: cursor,
		})
		if len(res.Hits) == 0 {
			break
		}
		for _, h := range res.Hits {
			seen = append(seen, h.ID)
		}
		cursor = res.NextSearchAfter
		if cursor == "" {
			t.Fatal("sort search must emit cursor")
		}
	}
	if len(seen) != 10 {
		t.Fatalf("paginated %d docs: %v", len(seen), seen)
	}
	uniq := map[string]bool{}
	for _, id := range seen {
		if uniq[id] {
			t.Fatalf("duplicate across pages: %v", seen)
		}
		uniq[id] = true
	}
	// missing price sorts last by default
	if seen[len(seen)-1] != "d9" {
		t.Fatalf("missing should be last: %v", seen)
	}
	// desc + missing first
	res := ix.Search(SearchRequest{
		Query: MatchAll{}, Limit: 3,
		Sort: []SortField{{Field: "price", Desc: true, Missing: "first"}},
	})
	if res.Hits[0].ID != "d9" {
		t.Fatalf("missing first desc: %+v", res.Hits)
	}
}

func TestPointInTime(t *testing.T) {
	ix := limitTestIndex(t)
	_ = ix.Upsert("a", Document{"body": "frozen view"})
	_ = ix.Upsert("b", Document{"body": "frozen view"})
	pit, err := ix.OpenPointInTime(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer pit.Close()
	// mutate source after open
	_ = ix.Upsert("c", Document{"body": "frozen view"})
	_ = ix.Delete("a")
	res := ix.Search(SearchRequest{
		Query: Match{Field: "body", Text: "frozen"}, PointInTime: pit.ID, Limit: 10,
	})
	ids := limitHitIDs(res)
	if !ids["a"] || !ids["b"] || ids["c"] {
		t.Fatalf("pit frozen: %+v", ids)
	}
	res2, err := pit.Search(SearchRequest{Query: MatchAll{}, Limit: 10})
	if err != nil || res2.Total != 2 {
		t.Fatalf("pit search: %v %+v", err, res2)
	}
	pit.Close()
	if _, err := pit.Search(SearchRequest{Query: MatchAll{}}); err == nil {
		t.Fatal("closed pit should error")
	}
}

func TestIndexedPercolator(t *testing.T) {
	cfg := Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body":  {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true},
		"price": {Kind: FieldFloat, Indexed: true},
	}}}
	p := NewIndexedPercolator(cfg)
	for i := 0; i < 200; i++ {
		p.Register(fmt.Sprintf("q%d", i), Match{
			Field: "body", Text: fmt.Sprintf("uniqueterm%d common", i), Operator: "and",
		})
	}
	p.Register("range-only", Range{Field: "price", LT: 10.0})
	p.Register("phrase", Phrase{Field: "body", Value: "brown fox"})
	out, err := p.Match(Document{"body": "uniqueterm7 common brown fox", "price": 5.0})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, id := range out {
		got[id] = true
	}
	if !got["q7"] || !got["range-only"] || !got["phrase"] || len(out) != 3 {
		t.Fatalf("percolator matches: %v", out)
	}
	cands, total := p.LastMatchStats()
	if total != 202 || cands > 5 {
		t.Fatalf("percolator should prune: candidates=%d total=%d", cands, total)
	}
	// unregister + re-register
	p.Unregister("q7")
	out, _ = p.Match(Document{"body": "uniqueterm7 common", "price": 50.0})
	for _, id := range out {
		if id == "q7" {
			t.Fatal("unregistered query matched")
		}
	}
}
