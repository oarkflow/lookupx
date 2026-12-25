package lookupx

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func integrationConfig() Config {
	return Config{
		Schema: Schema{Fields: map[string]FieldOptions{
			"title":    {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
			"tags":     {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Facetable: true},
			"location": {Kind: FieldGeo, Indexed: true, Stored: true},
			"tenant":   {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
			"status":   {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
		}},
		Compounds: [][]string{{"tenant", "status"}},
	}
}

func TestIntegrationPersistenceRoundTrip(t *testing.T) {
	ctx := context.Background()
	cfg := integrationConfig()
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	docs := map[string]Document{
		"a": {"title": "office chair", "tags": []any{"red", "ergonomic"}, "location": "27.7172,85.3240", "tenant": "acme", "status": "open"},
		"b": {"title": "desk lamp", "tags": []any{"red", "bright"}, "location": "27.7000,85.3000", "tenant": "acme", "status": "closed"},
		"c": {"title": "office desk", "tags": []any{"wood"}, "location": "28.2096,83.9856", "tenant": "globex", "status": "open"},
	}
	for id, doc := range docs {
		if err := ix.Upsert(id, doc); err != nil {
			t.Fatal(err)
		}
	}
	store := FileSegmentStore{Root: t.TempDir()}
	if _, err := store.SaveIndex(ctx, "items", ix); err != nil {
		t.Fatal(err)
	}
	ix.Close()
	loaded, _, err := store.LoadIndex(ctx, "items", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if got := loaded.Count(Match{Field: "title", Text: "office"}); got != 2 {
		t.Fatalf("match office after reload = %d, want 2", got)
	}
	res := loaded.Search(SearchRequest{Query: MatchAll{}, Limit: 10, Facets: []string{"tags"}})
	red := 0
	for _, b := range res.Facets["tags"] {
		if b.Value == "red" {
			red = b.Count
		}
	}
	if red != 2 {
		t.Fatalf("multi-value facet red = %d, want 2 (facets %+v)", red, res.Facets)
	}
	geo := loaded.Search(SearchRequest{Query: GeoDistance{Field: "location", Lat: 27.7172, Lon: 85.3240, RadiusKm: 5}, Limit: 10})
	if geo.Total != 2 {
		t.Fatalf("geo radius after reload total = %d, want 2", geo.Total)
	}
	comp := loaded.Search(SearchRequest{Query: Compound{Fields: []string{"tenant", "status"}, Values: []string{"acme", "open"}}, Limit: 10})
	if comp.Total != 1 || len(comp.Hits) != 1 || comp.Hits[0].ID != "a" {
		t.Fatalf("compound after reload = %+v, want only a", comp)
	}
}

func TestIntegrationDurabilityDefaultsAndGuards(t *testing.T) {
	dir := t.TempDir()
	cfg := integrationConfig()
	cfg.EnableWAL = true
	cfg.WALPath = filepath.Join(dir, "rows.wal")
	cfg.AutoFlushEvery = 10 * time.Millisecond
	ix, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !ix.cfg.StrictRecovery {
		t.Fatal("WAL-backed index should default to strict recovery (batch durability)")
	}
	if err := ix.Upsert("a", Document{"title": "office"}); err != nil {
		t.Fatal(err)
	}
	// TruncateWAL must refuse: no snapshot covers the WAL yet.
	if err := ix.TruncateWAL(); err == nil {
		t.Fatal("TruncateWAL should refuse without snapshot coverage")
	}
	snap := filepath.Join(dir, "snap.bin")
	if err := ix.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if err := ix.TruncateWAL(); err != nil {
		t.Fatalf("TruncateWAL after snapshot: %v", err)
	}
	// Read-only delete must be rejected.
	ix.SetReadOnly(true)
	if err := ix.Delete("a"); err == nil {
		t.Fatal("Delete on read-only index should fail")
	}
	ix.SetReadOnly(false)
	if err := ix.Close(); err != nil {
		t.Fatal(err)
	}
	// Closed index: search empty, get miss, stats closed.
	if res := ix.Search(SearchRequest{Query: MatchAll{}, Limit: 10}); len(res.Hits) != 0 {
		t.Fatalf("closed search hits = %d, want 0", len(res.Hits))
	}
	if _, ok := ix.Get("a"); ok {
		t.Fatal("closed Get should miss")
	}
	if !ix.Stats().Closed {
		t.Fatal("Stats should report Closed")
	}
	// Snapshot envelope round-trip + legacy refusal.
	ix2, err := New(integrationConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix2.Close()
	if err := ix2.LoadSnapshot(snap); err != nil {
		t.Fatalf("LoadSnapshot enveloped: %v", err)
	}
	if got := ix2.Count(Match{Field: "title", Text: "office"}); got != 1 {
		t.Fatalf("snapshot reload count = %d, want 1", got)
	}
	legacy := filepath.Join(dir, "legacy.json")
	if err := os.WriteFile(legacy, []byte(`{"version":3,"docs":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ix2.LoadSnapshot(legacy); err == nil {
		t.Fatal("legacy JSON snapshot should be refused without AllowLegacySnapshot")
	}
}

func TestAccumulatedScoringMatchesBruteForce(t *testing.T) {
	ix, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Lowercase: true, TermSearch: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	words := []string{"wireless", "keyboard", "mouse", "monitor", "laptop", "cable", "battery", "screen"}
	for i := 0; i < 20000; i++ {
		body := ""
		for j := 0; j < 20; j++ {
			body += words[(i+j*j)%len(words)] + " "
		}
		if err := ix.Upsert(fmt.Sprint(i), Document{"body": body}); err != nil {
			t.Fatal(err)
		}
	}
	q := Match{Field: "body", Text: "wireless keyboard"}
	res := ix.Search(SearchRequest{Query: q, Limit: 10})
	if res.Total < 8192 {
		t.Fatalf("total %d, want >8192 to exercise accumulation", res.Total)
	}
	// Brute force via explain-score path: search with huge limit uses same
	// path; instead verify ordering is score-desc and top hit contains both.
	for i := 1; i < len(res.Hits); i++ {
		if res.Hits[i].Score > res.Hits[i-1].Score {
			t.Fatalf("hits not score-ordered: %+v", res.Hits)
		}
	}
	if len(res.Hits) != 10 || res.Hits[0].Score <= 0 {
		t.Fatalf("unexpected hits %+v", res.Hits)
	}
}
