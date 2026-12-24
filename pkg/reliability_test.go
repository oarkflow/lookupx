package pkg

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func reviewConfig() Config {
	return Config{Schema: Schema{Fields: map[string]FieldOptions{
		"kind": {Kind: FieldKeyword, Lookup: true, Prefix: true, Stored: true},
		"body": {Kind: FieldText, Indexed: true, TermSearch: true, Prefix: true, Fuzzy: true, Phrase: true, Ngram: true, MinGram: 3, MaxGram: 3},
		"sku":  {Kind: FieldKeyword, Lookup: true, Unique: true},
	}}}
}

func TestQueryIsolationAndTotals(t *testing.T) {
	cfg := reviewConfig()

	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	for i := 0; i < 10; i++ {
		v := "red"
		if i > 6 {
			v = "blue"
		}
		if err := ix.Upsert(fmt.Sprint(i), Document{"kind": v, "body": "office visit", "sku": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	red := Term{"kind", "red"}
	for _, q := range []Query{red, Terms{"kind", []string{"red", "red"}}, Bool{Must: []Query{red}}, Prefix{"kind", "re"}} {
		for _, lim := range []int{2, 50} {
			res, h := ix.SearchInto(SearchRequest{Query: q, Limit: lim}, nil)
			if res.Total != 7 || len(h) != min(lim, 7) {
				t.Errorf("%T total=%d hits=%d", q, res.Total, len(h))
			}
		}
	}
	if ix.Count(Bool{Should: []Query{red, Term{"kind", "blue"}}}) != 10 || ix.Count(red) != 7 {
		t.Error("OR mutated shared posting")
	}
	var wg sync.WaitGroup
	for _, v := range []string{"off", "vis", "office"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				res, _ := ix.SearchInto(SearchRequest{Query: Contains{"body", v}, Limit: 2}, nil)
				if res.Total != 10 {
					t.Errorf("contains %s total %d", v, res.Total)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestRejectedRowAndRestoredRanking(t *testing.T) {
	cfg := reviewConfig()
	ix, _ := New(cfg)
	defer ix.Close()
	for _, id := range []string{"z", "a"} {
		v := "office visit"
		if id == "a" {
			v += " visit visit"
		}
		if err := ix.Upsert(id, Document{"body": v, "sku": id}); err != nil {
			t.Fatal(err)
		}
	}
	g := GlobalTerm{Words: []string{"visit"}}
	a := ix.Search(SearchRequest{Query: g, Limit: 1})
	b, _ := ix.SearchInto(SearchRequest{Query: g, Limit: 1}, nil)
	if a.Hits[0].ID != "a" || a.Hits[0].ID != b.Hits[0].ID || a.Hits[0].Score != b.Hits[0].Score {
		t.Errorf("ranking %v vs %v", a, b)
	}
	d, e := ix.persistentDump()
	if e != nil {
		t.Fatal(e)
	}
	iy, _ := New(cfg)
	defer iy.Close()
	if err := iy.restorePersistentDump(d); err != nil {
		t.Fatal(err)
	}
	for _, q := range []Query{Phrase{"body", "office visit", 0}, Fuzzy{"body", "offic", 1, 64}} {
		if iy.Count(q) != 2 {
			t.Errorf("%T lost on restore", q)
		}
	}
	fid := ix.FieldID("sku")
	err := ix.UpsertFast("a", func(w *RowWriter) { w.Keyword(fid, "z") })
	if err == nil || ix.Count(Term{"sku", "a"}) != 1 {
		t.Error("rejected replacement lost previous row")
	}
	w := ix.BeginFast("invalid")
	w.Keyword(fid, "z")
	if w.Commit() == nil || ix.Stats().LiveDocs != 2 || ix.Stats().Docs != 2 {
		t.Error("rejected fast row partially published")
	}
	rec := SourceRecord{ID: "invalid2", Seq: 1}
	rec.AddKeyword(fid, "z", true)
	if st, err := ix.IndexFrom(context.Background(), SliceSource{Records: []SourceRecord{rec}}, BulkOptions{SkipBadRecords: true}); err != nil || st.Skipped != 1 || ix.Stats().Docs != 2 {
		t.Errorf("skipped row published %v %v", st, err)
	}
}

func TestSnapshotWALBoundary(t *testing.T) {
	cfg := reviewConfig()
	cfg.EnableWAL = true
	cfg.StrictRecovery = true
	cfg.WALPath = filepath.Join(t.TempDir(), "test.wal")
	cfg.SnapshotPath = cfg.WALPath + ".json"
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = ix.Upsert("a", Document{"kind": "value"}); err != nil {
		t.Fatal(err)
	}
	if err = ix.SaveSnapshot(cfg.SnapshotPath); err != nil {
		t.Fatal(err)
	}
	if err = ix.Upsert("b", Document{"kind": "value"}); err != nil {
		t.Fatal(err)
	}
	ix.Close()
	iy, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer iy.Close()
	if iy.Stats().Docs != 2 || iy.walSeq != 2 {
		t.Errorf("replayed snapshot docs=%d seq=%d", iy.Stats().Docs, iy.walSeq)
	}
	if err = iy.Upsert("bad", Document{"kind": "unlogged", "invalid": func() {}}); err == nil || iy.Count(Term{"kind", "unlogged"}) != 0 {
		t.Error("failed WAL write was published")
	}
}

func TestPartitionPageConsistency(t *testing.T) {
	store, cfg, mans := partitionFixture(t, 12)
	seen := map[string]bool{}
	for offset := 0; offset < 36; offset++ {
		res, err := SearchPartitionedPersistentResult(context.Background(), store, mans, cfg, SearchRequest{Query: Term{"description", "office"}, Offset: offset, Limit: 1}, nil)
		if err != nil || len(res.Hits) != 1 || seen[res.Hits[0].ID] || res.Total != 36 {
			t.Fatalf("offset %d: %+v %v", offset, res, err)
		}
		seen[res.Hits[0].ID] = true
	}
}

func TestConfiguredIndexSearchParity(t *testing.T) {
	c, err := LoadBCLConfig("../config/lookupx.bcl", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	store := FileMMapSegmentStore{Root: t.TempDir()}
	defer ConfigurePartitionCache(256 << 20)
	_ = ConfigurePartitionCache(0)
	for _, id := range c.Indexes {
		cfg := id.ToConfig()
		cfg.InitialCapacity = 0
		ix, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var recs []SourceRecord
		for i, code := range []string{"99213", "A1234"} {
			r := SourceRecord{ID: fmt.Sprint(i), Seq: uint64(i + 1)}
			for _, ds := range c.Datasources {
				if ds.ID != id.DatasourceID {
					continue
				}
				for _, col := range ds.ResolveColumns() {
					fid := ix.FieldID(col.FieldName)
					switch col.FieldName {
					case "code":
						r.AddKeyword(fid, code, col.Normalized)
					case "code_no_period":
						r.AddKeyword(fid, strings.ToLower(code), col.Normalized)
					case "description", "fulltext":
						r.AddText(fid, "Office visit", col.Normalized)
					case "effective_date":
						r.AddUnixTime(fid, 1704067200)
					}
				}
			}
			recs = append(recs, r)
		}
		if _, err = ix.IndexFrom(ctx, SliceSource{Records: recs}, BulkOptions{}); err != nil {
			t.Fatal(err)
		}
		man, err := store.SaveIndex(ctx, id.ID, ix)
		if err != nil {
			t.Fatal(err)
		}

		for _, raw := range []string{"term=99213", "term=99&term_field=code", "code=A1234", "term=offic"} {
			q, err := ix.CompileDatasourceLookup(raw)
			if err != nil {
				t.Fatal(err)
			}
			res, e := SearchPartitionedPersistentResult(ctx, store, []PersistentManifest{man}, cfg, SearchRequest{Query: q, Limit: 10, WithDocs: true}, nil)
			if e != nil {
				t.Fatal(e)
			}
			want := 1
			if raw == "term=offic" {
				want = 2
			}
			if ix.Count(q) != want || res.Total != want {
				t.Errorf("%s %s memory=%d disk=%d expected=%d", id.ID, raw, ix.Count(q), res.Total, want)
			}
		}

		ix.Close()
	}
}

// Test all configured DOS rules using rows from different generations,
// including ties at the maximum. The database query is intentionally untouched.
func TestConfiguredDOSAcrossPartitions(t *testing.T) {
	config, err := LoadBCLConfig("../config/lookupx.bcl", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, idx := range config.Indexes {
		cfg := idx.ToConfig()
		if len(cfg.LookupRules) == 0 {
			continue
		}
		cfg.InitialCapacity = 0
		t.Run(idx.ID, func(t *testing.T) {
			router, e := New(cfg)
			if e != nil {
				t.Fatal(e)
			}
			defer router.Close()
			rows := make([]SourceRecord, 4)
			for j, day := range []int64{1577836800, 1704067200, 1640995200, 1704067200} {
				r := &rows[j]
				r.ID = fmt.Sprint(j)
				r.Seq = uint64(j + 1)
				r.AddKeyword(router.FieldID("code"), "A1234", false)
				r.AddUnixTime(router.FieldID("effective_date"), day)
			}
			src := SliceSource{Records: rows}
			if _, e = router.IndexFrom(ctx, src, BulkOptions{}); e != nil {
				t.Fatal(e)
			}
			store := FileMMapSegmentStore{Root: t.TempDir()}
			defer ConfigurePartitionCache(256 << 20)
			_ = ConfigurePartitionCache(0)
			built, e := BuildPartitionedPersistent(ctx, src, PartitionedBuildOptions{IndexID: idx.ID, Config: cfg, Store: store, RowsPerPartition: 2})
			if e != nil {
				t.Fatal(e)
			}
			for _, tc := range []struct {
				date string
				want int
			}{{"2021-01-01", 2}, {"2024-01-01", 2}, {"2025-01-01", 0}} {
				q, e := router.CompileDatasourceLookup("code=A1234&dos=" + tc.date)
				if e != nil {
					t.Fatal(e)
				}
				req := SearchRequest{Query: q, Limit: 10}
				got, e := SearchPartitionedPersistentResult(ctx, store, built.Manifests, cfg, req, nil)
				if e != nil || router.Count(q) != tc.want || got.Total != tc.want || len(got.Hits) != tc.want {
					t.Fatalf("DOS %s memory %d partitioned %+v err %v", tc.date, router.Count(q), got, e)
				}
				if tc.want > 0 && (got.Hits[0].ID != "1" || got.Hits[1].ID != "3") {
					t.Fatalf("wrong date selected: %v", got.Hits)
				}
			}
		})
	}
}
