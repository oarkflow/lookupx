package pkg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestPartitionCursorProjectionAndProfile(t *testing.T) {
	store, cfg, mans := partitionFixture(t, 12)
	ctx := context.Background()
	for _, q := range []Query{MatchAll{}, Term{"description", "office"}, GlobalTerm{Words: []string{"office"}}} {
		req := SearchRequest{Query: q, Limit: 5, WithDocs: true, Projection: []string{"code"}, Profile: true, Cursor: "*"}
		seen := map[string]bool{}
		for req.Cursor != "" {
			result, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
			if err != nil || result.Total != 36 || len(result.Hits) == 0 || len(result.Profile) == 0 {
				t.Fatalf("%T %v %+v", q, err, result)
			}
			for _, hit := range result.Hits {
				if seen[hit.ID] || len(hit.Doc) != 1 || hit.Doc["code"] == nil {
					t.Fatalf("%T invalid hit %+v", q, hit)
				}
				seen[hit.ID] = true
			}
			req.Cursor = result.NextCursor
			if req.Cursor != "" {
				other := append([]PersistentManifest(nil), mans...)
				other[0].Generation++
				if _, err := SearchPartitionedPersistentResult(ctx, store, other, cfg, req, nil); !errors.Is(err, ErrInvalidCursor) {
					t.Fatalf("stale cursor %v", err)
				}
			}
		}
		if len(seen) != 36 {
			t.Fatalf("%T missing rows: %d", q, len(seen))
		}
	}
}

func TestValidateCorruptPartition(t *testing.T) {
	store, cfg, mans := partitionFixture(t, 3)
	ctx := context.Background()
	dataset := PartitionDataset{Complete: true, Generations: mans}
	if report := ValidatePartitionDataset(ctx, dataset, cfg); !report.OK || report.Stats.LiveDocs != 9 {
		t.Fatalf("%+v", report)
	}
	path := filepath.Join(mans[0].Path, "segment.dat")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err = os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	if report := ValidatePartitionDataset(ctx, dataset, cfg); report.OK {
		t.Fatal("accepted corruption")
	}
	if _, err = SearchPartitionedPersistentResult(ctx, store, mans, cfg, SearchRequest{Query: Term{"code", "code-0"}}, nil); err == nil {
		t.Fatal("served corrupt data")
	}
}

func TestMutationCheckpointAndTypedRecovery(t *testing.T) {
	cfg := reviewConfig()
	cfg.WALPath = filepath.Join(t.TempDir(), "wal")
	cfg.EnableWAL = true
	cfg.StrictRecovery = true
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	op := ix.FieldID("sku")
	kind := ix.FieldID("kind")
	row := func(id, action, value string, seq uint64) SourceRecord {
		r := SourceRecord{ID: id, Seq: seq}
		r.AddKeyword(op, action, false)
		r.AddKeyword(kind, value, false)
		return r
	}
	records := []SourceRecord{row("a", "insert", "old", 1), row("a", "update", "new", 2), row("b", "upsert", "other", 3), row("a", "delete", "", 4)}
	src := func(rows []SourceRecord) ChangeSource { return ChangeSource{SliceSource{rows}, op} }
	ctx := context.Background()
	cp := FileCheckpoint{Path: cfg.WALPath + ".checkpoint"}
	opt := BulkOptions{Name: "fixture", Checkpoint: cp, Resume: true, CheckpointEvery: 1}
	if st, e := ix.ApplyMutations(ctx, src(records[:2]), opt); e != nil || st.LastSeq != 2 || ix.Count(Term{"kind", "new"}) != 1 {
		t.Fatalf("%v %+v", e, st)
	}
	if err = ix.Close(); err != nil {
		t.Fatal(err)
	}
	ix, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	if st, e := ix.ApplyMutations(ctx, src(records), opt); e != nil || st.Upserted != 1 || st.Deleted != 1 || ix.Stats().Docs != 3 || ix.Count(MatchAll{}) != 1 {
		t.Fatalf("%v %+v", e, st)
	}
	if _, e := ix.ApplyMutations(ctx, src([]SourceRecord{records[0], records[0]}), opt); e == nil {
		t.Fatal("duplicate seq")
	}
	if err = ix.wal.Close(); err != nil {
		t.Fatal(err)
	}
	opt.SkipBadRecords = true
	for _, action := range []string{"upsert", "delete"} {
		if _, e := ix.ApplyMutations(ctx, src([]SourceRecord{row("b", action, "invalid", 5)}), opt); e == nil {
			t.Fatal("ignored WAL failure")
		}
		seq, e := cp.Load(ctx, opt.Name)
		if e != nil || seq != 4 || ix.Count(Term{"kind", "other"}) != 1 {
			t.Fatalf("failed %s was committed %d %v", action, seq, e)
		}
	}
}

func TestSearchAgainstMutableReference(t *testing.T) {
	cfg := reviewConfig()
	cfg.Schema.Fields["price"] = FieldOptions{Kind: FieldInt, Indexed: true}
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	rng := rand.New(rand.NewSource(17))
	docs := map[string]int{}
	query := Bool{Must: []Query{Term{"kind", "red"}}, Filter: []Query{Range{Field: "price", GTE: 10, LT: 40}}}
	for i := 0; i < 500; i++ {
		id := fmt.Sprint(rng.Intn(75))
		if i%7 == 0 {
			delete(docs, id)
			if e := ix.Delete(id); e != nil {
				t.Fatal(e)
			}
		} else {
			price := rng.Intn(60)
			docs[id] = price
			if e := ix.Upsert(id, Document{"kind": []string{"red", "blue"}[price%2], "price": price}); e != nil {
				t.Fatal(e)
			}
		}
		if i%5 != 0 {
			continue
		}
		want := map[string]bool{}
		for k, p := range docs {
			if p%2 == 0 && p >= 10 && p < 40 {
				want[k] = true
			}
		}
		res := ix.Search(SearchRequest{Query: query, Limit: 100})
		if res.Total != len(want) || ix.Count(query) != len(want) {
			t.Fatalf("step %d want %d got %d count %d", i, len(want), res.Total, ix.Count(query))
		}
		for _, hit := range res.Hits {
			if !want[hit.ID] {
				t.Fatal(hit.ID)
			}
			delete(want, hit.ID)
		}
		if len(want) != 0 {
			t.Fatal(want)
		}
	}
}

func TestConcurrentPostingReadersAndReplacements(t *testing.T) {
	ix, err := New(reviewConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	var wg sync.WaitGroup
	for _, q := range []Query{Contains{"body", "office"}, Prefix{"body", "off"}, Fuzzy{"body", "offic", 1, 64}, Bool{Should: []Query{Term{"kind", "red"}, Term{"kind", "blue"}}}, GlobalTerm{Words: []string{"office"}}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				ix.Search(SearchRequest{Query: q, Limit: 3, WithDocs: true, Profile: true})
			}
		}()
	}
	for i := 0; i < 240; i++ {
		if err := ix.Upsert(fmt.Sprint(i%31), Document{"kind": []string{"red", "blue"}[i%2], "body": "office visit"}); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if err = ix.checkPostingsLocked(); err != nil {
		t.Fatal(err)
	}
}
func TestDiskHTTPPagingDiagnostics(t *testing.T) {
	store, cfg, mans := partitionFixture(t, 12)
	dataset := PartitionDataset{Complete: true, Root: store.Root, Generations: mans}
	if err := dataset.Save(filepath.Join(store.Root, "demo", "partitions.json")); err != nil {
		t.Fatal(err)
	}
	mgr := NewMultiIndexManager()
	mi, err := mgr.Register(IndexDefinition{ID: "demo", Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer mi.Index.Close()
	server := &MultiServer{Manager: mgr, Storage: "disk", DataDir: store.Root}
	call := func(method, path, body string, status int) string {
		t.Helper()
		rr := httptest.NewRecorder()
		serveFHTest(t, rr, server, fhTestRequest(t, method, path, body))
		if rr.Code != status {
			t.Fatalf("%s %d %s", path, rr.Code, rr.Body.String())
		}
		return rr.Body.String()
	}
	const base = "/v1/indexes/demo/"
	for _, result := range []string{
		call("GET", base+"lookup?code=code-1&projection=code&limit=3&profile=true&cursor=*", "", 200),
		call("POST", base+"search", `{"type":"term","field":"code","value":"code-1","projection":["code"],"limit":3,"profile":true,"cursor":"*"}`, 200),
	} {
		var response struct {
			Hits    []Document
			Profile []ProfileEvent
			Next    string `json:"next_cursor"`
		}
		if err = json.Unmarshal([]byte(result), &response); err != nil || len(response.Hits) != 3 || len(response.Profile) == 0 || response.Next == "" || len(response.Hits[0]) != 1 || response.Hits[0]["code"] != "code-1" {
			t.Fatalf("%v %s", err, result)
		}
	}
	call("POST", base+"search", `{"type":"typo"}`, 400)
	call("GET", base+"lookup?offset=-1", "", 400)
	call("GET", base+"lookup?cursor=stale", "", 400)
	if body := call("GET", base+"validate", "", 200); !strings.Contains(body, `"ok":true`) {
		t.Fatal(body)
	}
	if body := call("GET", "/metrics", "", 200); !strings.Contains(body, `lookupx_index_query_errors_total{index="demo"} 3`) {
		t.Fatal(body)
	}
}

func TestCompactionAndBatchRejection(t *testing.T) {
	ix, e := New(reviewConfig())
	if e != nil {
		t.Fatal(e)
	}
	defer ix.Close()
	sku, body := ix.FieldID("sku"), ix.FieldID("body")
	bw := ix.BeginBatchFast()
	w := bw.Begin("a")
	w.Keyword(sku, "unique")
	w.Text(body, "old value")
	w = bw.Begin("b")
	w.Keyword(sku, "unique")
	if bw.Commit() == nil || ix.Count(MatchAll{}) != 1 {
		t.Fatal("bad batch partially committed")
	}
	if e = ix.Upsert("a", Document{"sku": "new", "body": "new value"}); e != nil {
		t.Fatal(e)
	}
	before := ix.Search(SearchRequest{Query: Term{"body", "value"}})
	if e = <-ix.CompactAsync(context.Background()); e != nil {
		t.Fatal(e)
	}
	after := ix.Search(SearchRequest{Query: Term{"body", "value"}})
	if after.Total != 1 || before.Hits[0].DocID != after.Hits[0].DocID || ix.fields["body"].termOne["old"] != 0 || ix.fields["sku"].unique["unique"] != 0 {
		t.Fatalf("%v %v", before, after)
	}
	if e = ix.checkPostingsLocked(); e != nil {
		t.Fatal(e)
	}
}

func TestBuildRollbackAndFinalPartialBatch(t *testing.T) {
	ctx := context.Background()
	cfg := reviewConfig()
	root := t.TempDir()
	path := filepath.Join(root, "demo", "partitions.json")
	mgr := NewMultiIndexManager()
	mi, err := mgr.Register(IndexDefinition{ID: "demo", Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer mi.Index.Close()
	opt := PartitionedBuildOptions{IndexID: "demo", Config: cfg, Store: FileMMapSegmentStore{Root: root}, DatasetRoot: root, CatalogPath: path, RowsPerPartition: 4, PublishProgress: true, Bulk: BulkOptions{BatchSize: 3}}
	var original string
	for _, key := range []string{"red", "blue"} {
		rows := make([]SourceRecord, 5)
		for i := range rows {
			rows[i].ID = fmt.Sprint(i)
			rows[i].Seq = uint64(i + 1)
			rows[i].AddKeyword(mi.Index.FieldID("kind"), key, true)
		}
		st, e := BuildPartitionedPersistent(ctx, SliceSource{rows}, opt)
		if e != nil || len(st.Manifests) != 2 || st.Indexed != 5 || st.Manifests[1].Docs != 1 {
			t.Fatalf("%v %+v", e, st)
		}
		if key == "red" {
			original = st.BuildID
		}
	}
	if _, err = CleanupUnreferencedPartitionBuilds(root, "demo"); err != nil {
		t.Fatal(err)
	}
	if err = RollbackPartitionedIndex(ctx, mgr, root, "demo"); err != nil {
		t.Fatal(err)
	}
	dataset, e := loadServingCatalog(path)
	if e != nil || dataset.BuildID != original {
		t.Fatalf("rollback %v %+v", e, dataset)
	}
}
func TestPartitionRankingMatchesMergedCorpus(t *testing.T) {
	ctx := context.Background()
	cfg := reviewConfig()
	cfg.DisableSource = true
	merged, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer merged.Close()
	store := FileMMapSegmentStore{Root: t.TempDir()}
	_ = ConfigurePartitionCache(0)
	defer ConfigurePartitionCache(256 << 20)
	var mans []PersistentManifest
	for p, rows := range [][]string{{"office visit", "office visit visit", "office lab"}, {"visit", "office lab", "office lab", "lab"}} {
		part, e := New(cfg)
		if e != nil {
			t.Fatal(e)
		}
		for j, text := range rows {
			for _, ix := range []*Index{merged, part} {
				if e = ix.Upsert(fmt.Sprintf("%d-%d", p, j), Document{"body": text}); e != nil {
					t.Fatal(e)
				}
			}
		}
		man, e := store.SaveIndex(ctx, fmt.Sprint(p), part)
		if e != nil {
			t.Fatal(e)
		}
		mans = append(mans, man)
		part.Close()
	}
	req := SearchRequest{Query: GlobalTerm{Words: []string{"visit"}}, Limit: 10}
	want := merged.Search(req)
	got, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
	if err != nil || got.Total != 3 || len(got.Hits) != len(want.Hits) {
		t.Fatalf("%v %#v", err, got)
	}
	for i, h := range got.Hits {
		if h.ID != want.Hits[i].ID || h.Score != want.Hits[i].Score {
			t.Fatalf("hit %d got %v want %v", i, h, want.Hits[i])
		}
	}
}

func TestReplayTornTailAndClosedWriter(t *testing.T) {
	cfg := reviewConfig()
	cfg.EnableWAL = true
	cfg.WALPath = filepath.Join(t.TempDir(), "rows.wal")
	if err := os.WriteFile(cfg.WALPath, []byte(`{"seq":1`), 0600); err != nil {
		t.Fatal(err)
	}
	ix, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = ix.Upsert("a", Document{"kind": "red"}); err != nil {
		t.Fatal(err)
	}
	if err = ix.Close(); err != nil {
		t.Fatal(err)
	}
	if err = ix.Upsert("a", Document{"kind": "blue"}); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Count(Term{"kind", "red"}) != 1 {
		t.Fatal("torn record swallowed a valid append")
	}
}
