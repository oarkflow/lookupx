package lookupx

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

type countingPersistentStore struct {
	PersistentStore
	mu    sync.Mutex
	loads map[string]int
}

func (c *countingPersistentStore) LoadIndex(ctx context.Context, indexID string, cfg Config) (*Index, PersistentManifest, error) {
	c.mu.Lock()
	if c.loads == nil {
		c.loads = map[string]int{}
	}
	c.loads[indexID]++
	c.mu.Unlock()
	return c.PersistentStore.LoadIndex(ctx, indexID, cfg)
}

// A fuzzy ranked global-term search must not open every partition twice
// (once for corpus stats, once for the search) when length-bucketed fuzzy
// summaries and complete dictionaries can rule a partition out instead.
func TestFuzzyRankedSearchPrunesColdPartitions(t *testing.T) {
	ctx := context.Background()
	cfg := reviewConfig()
	cfg.DisableSource = true
	inner := FileMMapSegmentStore{Root: t.TempDir()}
	store := &countingPersistentStore{PersistentStore: inner}
	_ = ConfigurePartitionCache(0)
	defer ConfigurePartitionCache(256 << 20)
	var mans []PersistentManifest
	bodies := [][]string{
		{"lab result", "lab panel"},
		{"office visit", "office note"},
		{"billing code", "billing summary"},
	}
	for p, rows := range bodies {
		part, e := New(cfg)
		if e != nil {
			t.Fatal(e)
		}
		for j, text := range rows {
			if e = part.Upsert(fmt.Sprintf("%d-%d", p, j), Document{"body": text}); e != nil {
				t.Fatal(e)
			}
		}
		man, e := inner.SaveIndex(ctx, fmt.Sprint(p), part)
		if e != nil {
			t.Fatal(e)
		}
		mans = append(mans, man)
		part.Close()
	}
	req := SearchRequest{Query: GlobalTerm{Words: []string{"visit"}, Fuzzy: true}, Limit: 10}
	res, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) == 0 {
		t.Fatal("expected a match for the only partition containing \"visit\"")
	}
	// Each matching partition is opened once for stats and once for the
	// search at most; non-matching partitions must never be opened twice.
	for id, n := range store.loads {
		if n > 2 {
			t.Errorf("partition %s opened %d times, want at most 2", id, n)
		}
	}
}

// Fuzzy ranked search across partitions must rank identically to an
// equivalent single merged index, even when corpus statistics come from
// partition summaries instead of opening every partition.
func TestFuzzyPartitionRankingMatchesMergedCorpus(t *testing.T) {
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
	req := SearchRequest{Query: GlobalTerm{Words: []string{"vist"}, Fuzzy: true}, Limit: 10}
	want := merged.Search(req)
	got, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Total != want.Total || len(got.Hits) != len(want.Hits) {
		t.Fatalf("mismatch total got=%d want=%d hits got=%d want=%d", got.Total, want.Total, len(got.Hits), len(want.Hits))
	}
	for i, h := range got.Hits {
		if h.ID != want.Hits[i].ID || h.Score != want.Hits[i].Score {
			t.Fatalf("hit %d got %v want %v", i, h, want.Hits[i])
		}
	}
}
