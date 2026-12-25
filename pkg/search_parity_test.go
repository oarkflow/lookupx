package lookupx

import (
	"fmt"
	"slices"
	"testing"
)

func TestSearchIntoSortedPage(t *testing.T) {
	ix := limitTestIndex(t)
	for i := 0; i < 4; i++ {
		if err := ix.Upsert(fmt.Sprint(i), Document{"price": 4 - i}); err != nil {
			t.Fatal(err)
		}
	}
	for _, dst := range [][]Hit{nil, make([]Hit, 0, 4), make([]Hit, 1)} {
		res, hits := ix.SearchInto(SearchRequest{Query: MatchAll{}, Sort: []SortField{{Field: "price"}}, Limit: 2}, dst)
		if len(hits) != 2 || len(res.Hits) != 2 || &res.Hits[0] != &hits[0] || hits[0].ID != "3" || hits[1].ID != "2" {
			t.Fatalf("inconsistent sorted page: %+v / %+v", res.Hits, hits)
		}
	}
}

func TestContainsAllTermsAndInvalidation(t *testing.T) {
	ix := testIndex(t)
	defer ix.Close()
	for i := 0; i < 10001; i++ {
		code := fmt.Sprintf("item%05d", i)
		if err := ix.Upsert(code, Document{"sku": code, "status": code}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int) {
		t.Helper()
		for _, field := range []string{"sku", "status"} {
			q := Contains{field, "item"}
			q.eval(ix).Reset()
			if got := ix.Count(q); got != want {
				t.Fatalf("%s count = %d, want %d", field, got, want)
			}
		}
	}
	check(10001)
	if err := ix.Upsert("extra", Document{"sku": "item-extra", "status": "item-extra"}); err != nil {
		t.Fatal(err)
	}
	check(10002)
	if err := ix.Delete("extra"); err != nil {
		t.Fatal(err)
	}
	check(10001)
}

func TestSparseIntersectionBothOrders(t *testing.T) {
	for _, stride := range []int{2, 51} {
		a, b := NewBitmap(), NewBitmap()
		var want []DocID
		for i := 1; i < 3000; i++ {
			id := DocID(i * 64) // Keep both lists sparse.
			if i%3 == 0 {
				a.Add(id)
			}
			if i%stride == 0 {
				b.Add(id)
				if i%3 == 0 {
					want = append(want, id)
				}
			}
		}
		if !slices.Equal(a.And(b).sparse, want) || !slices.Equal(b.And(a).sparse, want) {
			t.Fatalf("incorrect sparse intersection for stride %d", stride)
		}
	}
}

func TestRangeAndRankedPagesAgainstFullScan(t *testing.T) {
	ix := limitTestIndex(t)
	for i := 0; i < 1100; i++ {
		doc := Document{"body": "office visit", "tags": fmt.Sprint(i % 2)}
		if i%5 != 0 {
			doc["price"] = i % 100
		}
		if err := ix.Upsert(fmt.Sprint(i), doc); err != nil {
			t.Fatal(err)
		}
	}
	for pass := 0; pass < 2; pass++ {
		for _, q := range []Query{
			Match{Field: "body", Text: "office visit"},
			Bool{Must: []Query{Prefix{"body", "offic"}}, Filter: []Query{Term{"tags", "0"}}},
		} {
			res := ix.Search(SearchRequest{Query: q, Limit: 20})
			var got []scoredDoc
			for _, hit := range res.Hits {
				got = append(got, scoredDoc{hit.DocID, hit.Score})
			}
			assertSameTopK(t, fmt.Sprint(q), got, bruteTopK(t, ix, q, 20))
		}
		for _, q := range []Range{{Field: "price", GT: 1, LTE: 75}, {Field: "price", GTE: 60, LT: 92}} {
			want := ix.Collect(q, nil)
			res := ix.Search(SearchRequest{Query: q, Limit: 10})
			if res.Total != len(want) || !slices.Equal(hitIDs(res), want[:10]) {
				t.Fatalf("%+v got %d %v, want %d %v", q, res.Total, hitIDs(res), len(want), want[:10])
			}
		}
		if pass == 0 {
			if err := ix.Upsert("late", Document{"body": "office office office visit visit visit", "tags": "0"}); err != nil {
				t.Fatal(err)
			}
			if err := ix.Delete("2"); err != nil {
				t.Fatal(err)
			}
		}
	}
}
