package lookupx

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func limitWireServer(t *testing.T) *MultiServer {
	t.Helper()
	mgr := NewMultiIndexManager()
	_, err := mgr.Register(IndexDefinition{ID: "products", Config: Config{Schema: Schema{Fields: map[string]FieldOptions{
		"title":       {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, Phrase: true, TermSearch: true},
		"description": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
		"category":    {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true},
		"brand":       {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true},
		"price":       {Kind: FieldFloat, Indexed: true, Stored: true, Sortable: true},
		"location":    {Kind: FieldGeo, Indexed: true, Stored: true},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	ix, _ := mgr.Get("products")
	docs := map[string]Document{
		"p1": {"title": "Wireless mechanical keyboard", "description": "Ergonomic wireless keyboard for office", "category": "keyboards", "brand": "acme", "price": 120.0, "location": []any{27.71, 85.32}},
		"p2": {"title": "Wired gaming keyboard", "description": "RGB mechanical switches", "category": "keyboards", "brand": "acme", "price": 80.0, "location": []any{27.72, 85.33}},
		"p3": {"title": "Wireless ergonomic mouse", "description": "Silent wireless mouse", "category": "mice", "brand": "globex", "price": 45.0, "location": []any{28.20, 83.99}},
		"p4": {"title": "USB cable", "description": "Braided cable", "category": "cables", "brand": "globex", "price": 9.0, "location": []any{27.70, 85.31}},
	}
	for id, doc := range docs {
		if err := ix.Upsert(id, doc); err != nil {
			t.Fatal(err)
		}
	}
	return &MultiServer{Manager: mgr, DataDir: t.TempDir()}
}

func limitSearch(t *testing.T, srv *MultiServer, body string) (int, map[string]any) {
	t.Helper()
	status, raw, _ := fixDo(t, srv, http.MethodPost, "/v1/indexes/products/search", body, nil)
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("search %s: status %d non-JSON %q", body, status, raw)
	}
	return status, out
}

func limitHitTitles(out map[string]any) []string {
	var titles []string
	hits, _ := out["hits"].([]any)
	for _, h := range hits {
		hit, _ := h.(map[string]any)
		doc, _ := hit["doc"].(map[string]any)
		if title, ok := doc["title"].(string); ok {
			titles = append(titles, title)
		}
	}
	return titles
}

func TestLimitHTTPWireQueryTypes(t *testing.T) {
	srv := limitWireServer(t)
	cases := []struct {
		name     string
		body     string
		wantMin  int
		contains string
	}{
		{"match", `{"type":"match","field":"title","text":"wireless keyboard","verbose":true}`, 3, "Wireless mechanical keyboard"},
		{"match_and", `{"type":"match","field":"title","text":"wireless keyboard","operator":"and","verbose":true}`, 1, "Wireless mechanical keyboard"},
		{"multi_match", `{"type":"multi_match","fields":["title","description"],"text":"wireless","field_boosts":{"title":2},"verbose":true}`, 2, ""},
		{"multi_match_phrase", `{"type":"multi_match","fields":["title"],"text":"wireless mechanical","match_type":"phrase","verbose":true}`, 1, "Wireless mechanical keyboard"},
		{"query_string", `{"type":"query_string","fields":["title"],"query_text":"+wireless -mouse","verbose":true}`, 1, "Wireless mechanical keyboard"},
		{"bool", `{"type":"bool","must":[{"type":"match","field":"title","text":"keyboard"}],"filter":[{"type":"range","field":"price","lte":100}],"must_not":[{"type":"term","field":"brand","value":"globex"}],"verbose":true}`, 1, "Wired gaming keyboard"},
		{"bool_should_percent", `{"type":"bool","should":[{"type":"term","field":"category","value":"mice"},{"type":"term","field":"category","value":"cables"}],"min_should_match_percent":50,"verbose":true}`, 2, ""},
		{"phrase", `{"type":"phrase","field":"title","value":"wireless mechanical","verbose":true}`, 1, "Wireless mechanical keyboard"},
		{"fuzzy", `{"type":"fuzzy","field":"title","value":"keybord","distance":1,"verbose":true}`, 1, ""},
		{"fuzzy_match_auto", `{"type":"fuzzy_match","field":"title","value":"keybord","auto":true,"prefix_length":3,"verbose":true}`, 1, ""},
		{"wildcard", `{"type":"wildcard","field":"title","pattern":"key*","verbose":true}`, 2, ""},
		{"regexp", `{"type":"regexp","field":"title","pattern":"key.*","verbose":true}`, 2, ""},
		{"geo_distance", `{"type":"geo_distance","field":"location","lat":27.71,"lon":85.32,"radius_km":5,"verbose":true}`, 3, ""},
		{"geo_bbox", `{"type":"geo_bbox","field":"location","min_lat":27.69,"max_lat":27.73,"min_lon":85.30,"max_lon":85.34,"verbose":true}`, 3, ""},
		{"constant_score", `{"type":"constant_score","score":2.5,"inner":{"type":"term","field":"category","value":"mice"},"verbose":true}`, 1, "Wireless ergonomic mouse"},
		{"dis_max", `{"type":"dis_max","tie_breaker":0.3,"queries":[{"type":"match","field":"title","text":"wireless"},{"type":"match","field":"description","text":"wireless"}],"verbose":true}`, 2, ""},
		{"boosting", `{"type":"boosting","negative_boost":0.2,"positive":{"type":"match","field":"title","text":"keyboard"},"negative":{"type":"term","field":"brand","value":"acme"},"verbose":true}`, 2, ""},
		{"function_score", `{"type":"function_score","field":"price","modifier":"field_value_factor","factor":0.01,"inner":{"type":"match","field":"title","text":"keyboard"},"verbose":true}`, 2, ""},
		{"more_like_this_doc", `{"type":"more_like_this","fields":["title"],"doc":{"title":"wireless keyboard"},"verbose":true}`, 1, ""},
		{"more_like_this_id", `{"type":"more_like_this","fields":["title"],"like_id":"p1","verbose":true}`, 1, ""},
		{"match_none", `{"type":"match_none","verbose":true}`, 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, out := limitSearch(t, srv, tc.body)
			if status != 200 {
				t.Fatalf("status %d body %v", status, out)
			}
			titles := limitHitTitles(out)
			if len(titles) < tc.wantMin {
				t.Fatalf("hits %v want >= %d (out %v)", titles, tc.wantMin, out)
			}
			if tc.contains != "" {
				found := false
				for _, title := range titles {
					if title == tc.contains {
						found = true
					}
				}
				if !found {
					t.Fatalf("hits %v missing %q", titles, tc.contains)
				}
			}
		})
	}
}

func TestLimitHTTPWireRequestOptions(t *testing.T) {
	srv := limitWireServer(t)

	// Aggregations + facets + explain + highlight in one request.
	status, out := limitSearch(t, srv, `{"type":"match","field":"title","text":"wireless keyboard","verbose":true,"explain":true,"highlight":{"fields":["title"]},"facets":["category"],"aggregations":[{"name":"by_brand","field":"brand","type":"terms"},{"name":"price_stats","field":"price","type":"stats"},{"name":"price_hist","field":"price","type":"histogram","interval":50}]}`)
	if status != 200 {
		t.Fatalf("aggs status %d %v", status, out)
	}
	aggs, _ := out["aggregations"].(map[string]any)
	if aggs["by_brand"] == nil || aggs["price_stats"] == nil || aggs["price_hist"] == nil {
		t.Fatalf("missing aggregations: %v", out)
	}
	if out["facets"] == nil {
		t.Fatalf("missing facets: %v", out)
	}
	hits, _ := out["hits"].([]any)
	if len(hits) == 0 {
		t.Fatal("no hits")
	}
	first, _ := hits[0].(map[string]any)
	if first["explanation"] == nil || first["explanation"] == "" {
		t.Fatalf("missing explanation: %v", first)
	}
	if first["highlights"] == nil {
		t.Fatalf("missing highlights: %v", first)
	}

	// Collapse by brand: 4 docs, 2 brands.
	status, out = limitSearch(t, srv, `{"type":"match_all","collapse_field":"brand","verbose":true,"limit":10}`)
	if status != 200 || len(limitHitTitles(out)) != 2 {
		t.Fatalf("collapse status %d titles %v out %v", status, limitHitTitles(out), out)
	}

	// Rescore.
	status, out = limitSearch(t, srv, `{"type":"match","field":"title","text":"keyboard","rescore":{"type":"term","field":"category","value":"keyboards"},"rescore_window":10,"verbose":true}`)
	if status != 200 || len(limitHitTitles(out)) != 2 {
		t.Fatalf("rescore status %d %v", status, out)
	}

	// search_after pagination.
	status, page1 := limitSearch(t, srv, `{"type":"match","field":"title","text":"wireless keyboard mouse cable","limit":2,"verbose":true}`)
	if status != 200 {
		t.Fatalf("page1 %d %v", status, page1)
	}
	cursor, _ := page1["next_search_after"].(string)
	if cursor == "" {
		t.Fatalf("no next_search_after in %v", page1)
	}
	body := `{"type":"match","field":"title","text":"wireless keyboard mouse cable","limit":2,"verbose":true,"search_after":"` + cursor + `"}`
	status, page2 := limitSearch(t, srv, body)
	if status != 200 || len(limitHitTitles(page2)) == 0 {
		t.Fatalf("page2 %d %v", status, page2)
	}
	for _, a := range limitHitTitles(page1) {
		for _, b := range limitHitTitles(page2) {
			if a == b {
				t.Fatalf("search_after overlap %q page1 %v page2 %v", a, limitHitTitles(page1), limitHitTitles(page2))
			}
		}
	}

	// post_filter: hits filtered to mice, aggregations over all matches.
	status, out = limitSearch(t, srv, `{"type":"match","field":"title","text":"wireless","verbose":true,"aggregations":[{"name":"by_category","field":"category","type":"terms"}],"post_filter":{"type":"term","field":"category","value":"mice"}}`)
	if status != 200 {
		t.Fatalf("post_filter %d %v", status, out)
	}
	titles := limitHitTitles(out)
	if len(titles) != 1 || titles[0] != "Wireless ergonomic mouse" {
		t.Fatalf("post_filter hits %v", titles)
	}
	aggs, _ = out["aggregations"].(map[string]any)
	byCat, _ := aggs["by_category"].(map[string]any)
	buckets, _ := byCat["buckets"].([]any)
	if len(buckets) < 2 {
		t.Fatalf("post_filter must not narrow aggregations, buckets %v", buckets)
	}
}

func TestLimitHTTPWireValidation(t *testing.T) {
	srv := limitWireServer(t)
	bad := []string{
		`{"type":"nope"}`,
		`{"type":"match","field":"nope","text":"x"}`,
		`{"type":"match","field":"title"}`,
		`{"type":"match","field":"title","text":"x","operator":"xor"}`,
		`{"type":"multi_match","text":"x"}`,
		`{"type":"multi_match","fields":["title"],"text":"x","match_type":"bogus"}`,
		`{"type":"query_string","query_text":"x"}`,
		`{"type":"regexp","field":"title","pattern":"["}`,
		`{"type":"geo_distance","field":"location","lat":91,"lon":0,"radius_km":1}`,
		`{"type":"geo_distance","field":"location","lat":0,"lon":0}`,
		`{"type":"geo_bbox","field":"location","min_lat":10,"max_lat":5,"min_lon":0,"max_lon":1}`,
		`{"type":"constant_score"}`,
		`{"type":"dis_max","queries":[]}`,
		`{"type":"boosting","positive":{"type":"match_all"}}`,
		`{"type":"function_score","field":"price","modifier":"bogus","inner":{"type":"match_all"}}`,
		`{"type":"more_like_this","fields":["title"]}`,
		`{"type":"term","field":"category","value":"mice","params":{"x":1}}`,
		`{"type":"match_all","aggregations":[{"field":"nope","type":"terms"}]}`,
		`{"type":"match_all","aggregations":[{"field":"brand","type":"bogus_agg"}]}`,
		`{"type":"match_all","collapse_field":"nope"}`,
		`{"type":"match_all","highlight":{"fields":["nope"]}}`,
		`{"type":"match_all","unknown_json_field":1}`,
		`{"type":"bool","must":[{"type":"match","field":"nope","text":"x"}]}`,
	}
	for _, body := range bad {
		status, out := limitSearch(t, srv, body)
		if status != 400 {
			t.Errorf("body %s: status %d want 400 (%v)", body, status, out)
		}
	}
}

func TestLimitHTTPPercolator(t *testing.T) {
	srv := limitWireServer(t)
	status, raw, _ := fixDo(t, srv, http.MethodPut, "/v1/indexes/products/percolator/queries/q1",
		`{"query":{"type":"match","field":"title","text":"wireless keyboard","operator":"and"}}`, nil)
	if status != 200 {
		t.Fatalf("register %d %s", status, raw)
	}
	status, raw, _ = fixDo(t, srv, http.MethodPut, "/v1/indexes/products/percolator/queries/q2",
		`{"query":{"type":"range","field":"price","lte":50}}`, nil)
	if status != 200 {
		t.Fatalf("register q2 %d %s", status, raw)
	}
	status, raw, _ = fixDo(t, srv, http.MethodGet, "/v1/indexes/products/percolator/queries", "", nil)
	if status != 200 || !strings.Contains(raw, "q1") || !strings.Contains(raw, "q2") {
		t.Fatalf("list %d %s", status, raw)
	}
	status, raw, _ = fixDo(t, srv, http.MethodPost, "/v1/indexes/products/percolator/match",
		`{"doc":{"title":"Wireless keyboard sale","category":"keyboards","brand":"acme","price":30}}`, nil)
	if status != 200 || !strings.Contains(raw, "q1") || !strings.Contains(raw, "q2") {
		t.Fatalf("match %d %s", status, raw)
	}
	status, raw, _ = fixDo(t, srv, http.MethodPost, "/v1/indexes/products/percolator/match",
		`{"doc":{"title":"USB hub","category":"cables","brand":"globex","price":200}}`, nil)
	if status != 200 || strings.Contains(raw, "q1") {
		t.Fatalf("non-match %d %s", status, raw)
	}
	status, _, _ = fixDo(t, srv, http.MethodDelete, "/v1/indexes/products/percolator/queries/q1", "", nil)
	if status != 200 {
		t.Fatalf("delete %d", status)
	}
	status, _, _ = fixDo(t, srv, http.MethodDelete, "/v1/indexes/products/percolator/queries/q1", "", nil)
	if status != 404 {
		t.Fatalf("delete missing %d want 404", status)
	}
	// Invalid query rejected at registration.
	status, _, _ = fixDo(t, srv, http.MethodPut, "/v1/indexes/products/percolator/queries/bad",
		`{"query":{"type":"match","field":"nope","text":"x"}}`, nil)
	if status != 400 {
		t.Fatalf("register invalid %d want 400", status)
	}
	// Scope classification.
	if got := requiredScopeFor("PUT", "/v1/indexes/products/percolator/queries/q1"); got != ScopeDocsWrite {
		t.Fatalf("register scope %s", got)
	}
	if got := requiredScopeFor("POST", "/v1/indexes/products/percolator/match"); got != ScopeSearchRead {
		t.Fatalf("match scope %s", got)
	}
	if got := requiredScopeFor("GET", "/v1/indexes/products/percolator/queries"); got != ScopeSearchRead {
		t.Fatalf("list scope %s", got)
	}
}

func TestLimitHTTPWireExtensionRegistry(t *testing.T) {
	RegisterWireQueryType("test_ext_term", func(w WireQuery) (Query, error) {
		v, _ := w.Params["value"].(string)
		if w.Field == "" || v == "" {
			return nil, errTestExt
		}
		return Term{Field: w.Field, Value: v}, nil
	})
	srv := limitWireServer(t)
	status, out := limitSearch(t, srv, `{"type":"test_ext_term","field":"category","params":{"value":"mice"},"verbose":true}`)
	if status != 200 || len(limitHitTitles(out)) != 1 {
		t.Fatalf("extension query %d %v", status, out)
	}
	status, _ = limitSearch(t, srv, `{"type":"test_ext_term","field":"category","params":{},"verbose":true}`)
	if status != 400 {
		t.Fatalf("extension bad params %d want 400", status)
	}
}

var errTestExt = &testExtError{}

type testExtError struct{}

func (*testExtError) Error() string { return "test_ext_term requires field and params.value" }
