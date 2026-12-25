package lookupx

import (
	"math/rand"
	"sort"
	"strconv"
	"testing"
)

// And, Or, Not and Bool{Should} with simple Term/Range clauses must match
// the generic bitmap evaluator used as ground truth, so the allocation-free
// fast paths in dispatchQuery never diverge from eval() semantics.
func TestAndOrNotDirectPathParity(t *testing.T) {
	cfg := reviewConfig()
	cfg.Schema.Fields["price"] = FieldOptions{Kind: FieldInt}
	cfg.Schema.Fields["tag"] = FieldOptions{Kind: FieldKeyword, Lookup: true}
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	rng := rand.New(rand.NewSource(1))
	kinds := []string{"red", "blue", "green"}
	tags := []string{"a", "b", "c"}
	for i := 0; i < 2000; i++ {
		if err := ix.Upsert(strconv.Itoa(i), Document{
			"kind":  kinds[rng.Intn(len(kinds))],
			"tag":   tags[rng.Intn(len(tags))],
			"price": rng.Intn(1000),
		}); err != nil {
			t.Fatal(err)
		}
	}
	collectIDs := func(q Query) []string {
		var ids []string
		ix.Each(q, func(id string, _ DocID) bool { ids = append(ids, id); return true })
		sort.Strings(ids)
		return ids
	}
	cases := []struct {
		name string
		q    Query
	}{
		{"and2", And{Term{"kind", "red"}, Range{Field: "price", GTE: 100, LT: 500}}},
		{"and3", And{Term{"kind", "red"}, Term{"tag", "a"}, Range{Field: "price", LT: 800}}},
		{"or2", Or{Term{"kind", "red"}, Term{"tag", "c"}}},
		{"or3", Or{Term{"kind", "red"}, Term{"kind", "blue"}, Term{"tag", "a"}}},
		{"not_term", Not{Term{"kind", "red"}}},
		{"not_range", Not{Range{Field: "price", GTE: 500}}},
		{"bool_should", Bool{Should: []Query{Term{"kind", "red"}, Term{"tag", "b"}}, MinShouldMatch: 1}},
	}
	for _, c := range cases {
		got := collectIDs(c.q)
		var want []string
		ix.mu.RLock()
		bm := c.q.eval(ix)
		bm.Each(func(id DocID) bool {
			if !ix.isDeletedOrExpiredLocked(id) {
				want = append(want, ix.externalID(id))
			}
			return true
		})
		ix.mu.RUnlock()
		sort.Strings(want)
		if len(got) != len(want) {
			t.Fatalf("%s: len mismatch got=%d want=%d", c.name, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: mismatch at %d got=%s want=%s", c.name, i, got[i], want[i])
			}
		}
	}
}
