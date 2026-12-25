package lookupx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func fakeServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/v1/indexes", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "test-key" {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"ok":false,"status":401,"error":{"code":"unauthorized","message":"bad key","request_id":"r1"}}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["id"] != "products" {
			t.Errorf("create body %v", body)
		}
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"ok":true,"id":"products"}`))
	})
	mux.HandleFunc("/v1/indexes/products/search", func(w http.ResponseWriter, r *http.Request) {
		var q Query
		_ = json.NewDecoder(r.Body).Decode(&q)
		if q.Type != "match" || q.Text != "wireless" {
			t.Errorf("search query %+v", q)
		}
		_, _ = w.Write([]byte(`{"total":1,"hits":[{"doc_id":1,"score":2.5,"doc":{"title":"Wireless keyboard"}}],"aggregations":{"by_brand":{"buckets":[{"value":"acme","count":1}]}}}`))
	})
	mux.HandleFunc("/v1/indexes/products/bulk", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(raw), `"_id":"p1"`) {
			t.Errorf("bulk body %s", raw)
		}
		_, _ = w.Write([]byte(`{"ok":true,"indexed":1,"deleted":0,"failed":0,"items":[{"id":"p1","action":"index","ok":true}]}`))
	})
	mux.HandleFunc("/v1/indexes/products/docs/p1", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			_, _ = w.Write([]byte(`{"ok":true}`))
		case http.MethodGet:
			_, _ = w.Write([]byte(`{"id":"p1","doc":{"title":"Wireless keyboard"}}`))
		case http.MethodDelete:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	})
	mux.HandleFunc("/v1/indexes/products/suggest", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"suggestions":[{"term":"wireless","count":3}]}`))
	})
	mux.HandleFunc("/v1/indexes/products/percolator/match", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"index":"products","matches":["q1"]}`))
	})
	return httptest.NewServer(mux)
}

func TestClientAgainstFakeServer(t *testing.T) {
	srv := fakeServer(t)
	defer srv.Close()
	ctx := context.Background()
	c := New(srv.URL, "test-key")

	if err := c.Health(ctx); err != nil {
		t.Fatal(err)
	}
	err := c.CreateIndex(ctx, CreateIndexRequest{ID: "products", Fields: map[string]FieldOptions{
		"title": {Kind: "text", Indexed: true, Stored: true, Lowercase: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.IndexDoc(ctx, "products", "p1", Document{"title": "Wireless keyboard"}); err != nil {
		t.Fatal(err)
	}
	doc, err := c.GetDoc(ctx, "products", "p1")
	if err != nil || doc["title"] != "Wireless keyboard" {
		t.Fatalf("get %v %v", doc, err)
	}
	bulk, err := c.Bulk(ctx, "products", map[string]Document{"p1": {"title": "Wireless keyboard"}})
	if err != nil || bulk.Indexed != 1 || !bulk.OK {
		t.Fatalf("bulk %+v %v", bulk, err)
	}
	res, err := c.Search(ctx, "products", Query{
		Type: "match", Field: "title", Text: "wireless", Verbose: true,
		Aggregations: []Aggregation{{Name: "by_brand", Field: "brand", Type: "terms"}},
	})
	if err != nil || res.Total != 1 || res.Hits[0].Score != 2.5 || len(res.Aggregations["by_brand"].Buckets) != 1 {
		t.Fatalf("search %+v %v", res, err)
	}
	sug, err := c.Suggest(ctx, "products", "title", "wire", 5)
	if err != nil || len(sug) != 1 {
		t.Fatalf("suggest %v %v", sug, err)
	}
	matches, err := c.PercolatorMatch(ctx, "products", Document{"title": "Wireless keyboard"})
	if err != nil || len(matches) != 1 || matches[0] != "q1" {
		t.Fatalf("percolator %v %v", matches, err)
	}
	if err := c.DeleteDoc(ctx, "products", "p1"); err != nil {
		t.Fatal(err)
	}

	// Error model.
	bad := New(srv.URL, "wrong")
	err = bad.CreateIndex(ctx, CreateIndexRequest{ID: "products", Schema: "record"})
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != 401 || apiErr.Code != "unauthorized" || apiErr.RequestID != "r1" {
		t.Fatalf("error model %v", err)
	}
}
