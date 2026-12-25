package lookupx

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCompressedSegmentStoreRoundTrip(t *testing.T) {
	cfg := Config{Schema: Schema{Fields: map[string]FieldOptions{
		"title": {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
	}}}
	ix, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if err := ix.Upsert(fmt.Sprint(i), Document{"title": "wireless keyboard office"}); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	plain := FileMMapSegmentStore{Root: filepath.Join(root, "plain")}
	comp := FileMMapSegmentStore{Root: filepath.Join(root, "comp"), Compressed: true}
	ctx := context.Background()
	manP, err := plain.SaveIndex(ctx, "products", ix)
	if err != nil {
		t.Fatal(err)
	}
	manC, err := comp.SaveIndex(ctx, "products", ix)
	if err != nil {
		t.Fatal(err)
	}
	if manC.Format != string(LayoutMMapParts)+"+lxcs" {
		t.Fatalf("format %q", manC.Format)
	}
	size := func(man PersistentManifest) int64 {
		st, err := os.Stat(filepath.Join(man.Path, "segment.dat"))
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	t.Logf("segment.dat plain=%d compressed=%d", size(manP), size(manC))
	if size(manC) >= size(manP) {
		t.Fatalf("compressed %d not smaller than plain %d", size(manC), size(manP))
	}
	loaded, _, err := comp.LoadIndex(ctx, "products", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	res := loaded.Search(SearchRequest{Query: Match{Field: "title", Text: "wireless"}, Limit: 5})
	if res.Total != 2000 {
		t.Fatalf("total %d want 2000", res.Total)
	}
	ix.Close()
}
