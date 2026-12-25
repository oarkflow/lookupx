package lookupx

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPackedPositionsRoundTrip(t *testing.T) {
	cfg := Config{DisableSource: true, Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true},
	}}}
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	add := func(id, text string) {
		t.Helper()
		if err := ix.Upsert(id, Document{"body": text}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 600 {
		add(fmt.Sprint(i), "office visit")
	}
	fi := ix.fields["body"]
	if s := fi.singles["office"]; s == nil || s.docs.Count() != 600 {
		t.Fatal("expected packed office positions")
	}
	if err := ix.Delete("10"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := fi.singles["office"].docs.Count(); got != 599 {
		t.Fatalf("after compaction: %d packed positions", got)
	}
	add("twice", "office office visit")
	add("reverse", "visit office")
	add("gap", "office annual visit")
	add("long", strings.Repeat("other ", 17)+"office visit")
	add("last", "office visit office")
	check := func(ix *Index) {
		t.Helper()
		for _, tc := range []struct {
			q    Query
			want int
		}{
			{Phrase{Field: "body", Value: "office visit"}, 602},
			{Phrase{Field: "body", Value: "office visit", Slop: 1}, 603},
			{Phrase{Field: "body", Value: "office office"}, 1},
			{Phrase{Field: "body", Value: "visit office"}, 2},
			{SpanTerm{Field: "body", Value: "office"}, 604},
			{Proximity{Field: "body", Terms: []string{"office", "visit"}}, 603},
		} {
			if got := ix.Count(tc.q); got != tc.want {
				t.Errorf("%+v: got %d, want %d", tc.q, got, tc.want)
			}
		}
		r := ix.Search(SearchRequest{Query: Prefix{"body", "offic"}, Limit: 2})
		if len(r.Hits) != 2 || r.Hits[0].ID != "twice" || r.Hits[1].ID != "last" {
			t.Fatalf("repeated term ranking: %+v", r.Hits)
		}
	}
	check(ix)
	path := filepath.Join(t.TempDir(), "positions.lxcs")
	if _, err := ix.SaveCompressedSegmentFile(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadCompressedSegmentFile(t.Context(), path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	check(loaded)
}

func TestBitmapOffsets(t *testing.T) {
	for _, stride := range []DocID{1, 97} {
		b := NewBitmap()
		var ids []DocID
		for i := DocID(1); i <= 5000; i++ {
			if i%7 != 0 {
				b.Add(i * stride)
				ids = append(ids, i*stride)
			}
		}
		for _, offset := range []int{0, 1, 54, 55, 63, 64, 65, 4096, len(ids) - 1, len(ids), len(ids) + 1} {
			var got []DocID
			b.eachFromOffset(offset, func(id DocID) bool {
				got = append(got, id)
				return len(got) < 20
			})
			want := ids[min(offset, len(ids)):min(offset+20, len(ids))]
			if !slices.Equal(got, want) {
				t.Errorf("stride=%d offset=%d got %v want %v", stride, offset, got, want)
			}
		}
	}
}
