package lookupx

import "testing"

func TestLimitWireBuilders(t *testing.T) {
	cases := []WireQuery{
		{Type: "span_term", Field: "body", Value: "quick"},
		{Type: "span_near", Slop: 2, Ordered: true, Queries: []WireQuery{
			{Type: "span_term", Field: "body", Value: "quick"},
			{Type: "span_term", Field: "body", Value: "fox"},
		}},
		{Type: "intervals", Field: "body", Params: map[string]any{
			"match": map[string]any{"query": "quick fox", "max_gaps": float64(2), "ordered": true},
		}},
		{Type: "terms_set", Field: "tags", Values: []string{"a", "b"}, MinShouldMatch: 2},
		{Type: "rank_feature", Field: "pagerank", Params: map[string]any{"function": "saturation", "pivot": float64(10)}},
		{Type: "sparse_vector", Field: "vec", Params: map[string]any{
			"query_vector": map[string]any{"x": float64(1.5)},
		}},
		{Type: "nested", Params: map[string]any{"path": "comments"},
			Inner: &WireQuery{Type: "term", Field: "author", Value: "amy"}},
		{Type: "has_child", Params: map[string]any{"type": "comment"},
			Inner: &WireQuery{Type: "term", Field: "body", Value: "hi"}},
	}
	for _, w := range cases {
		q := w.ToQuery()
		if q == nil {
			t.Fatalf("%s: nil query", w.Type)
		}
		if _, isNone := q.(MatchNone); isNone {
			t.Fatalf("%s: builder failed (MatchNone)", w.Type)
		}
	}
	// Bad params must error in builder (validation path).
	if _, err := buildRegisteredWireQuery(WireQuery{Type: "span_term"}); err == nil {
		t.Fatal("span_term without field/value should error")
	}
}
