package lookupx

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func TestHNSWMultiLevelRecall(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const n, dim, k = 5000, 32, 10
	vecs := make([][]float64, n)
	h := NewHNSW(16, "cosine")
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		center := i % 50
		for j := range v {
			v[j] = rng.NormFloat64()*0.3 + float64((center+j)%7)
		}
		vecs[i] = v
		h.Add(fmt.Sprint(i), v)
	}
	if h.Levels() < 2 {
		t.Fatalf("expected multi-level graph, max level %d", h.Levels())
	}
	totalRecall := 0.0
	queries := 50
	for qi := 0; qi < queries; qi++ {
		q := vecs[rng.Intn(n)]
		// exact top-k
		type sc struct {
			id    int
			score float64
		}
		var all []sc
		for i, v := range vecs {
			all = append(all, sc{i, cosine(q, v)})
		}
		sort.Slice(all, func(a, b int) bool { return all[a].score > all[b].score })
		exact := map[string]bool{}
		for _, s := range all[:k] {
			exact[fmt.Sprint(s.id)] = true
		}
		hits := h.Search(q, k)
		if len(hits) != k {
			t.Fatalf("hits %d want %d", len(hits), k)
		}
		found := 0
		for _, hit := range hits {
			if exact[hit.ID] {
				found++
			}
		}
		totalRecall += float64(found) / k
	}
	recall := totalRecall / float64(queries)
	t.Logf("HNSW recall@%d = %.3f levels=%d", k, recall, h.Levels())
	if recall < 0.9 {
		t.Fatalf("recall %.3f < 0.9", recall)
	}
	// Filtered exact path.
	allowed := map[string]struct{}{"1": {}, "2": {}, "3": {}}
	hits := h.SearchFiltered(vecs[0], 3, allowed)
	for _, hit := range hits {
		if _, ok := allowed[hit.ID]; !ok {
			t.Fatalf("filtered hit %s not allowed", hit.ID)
		}
	}
}
