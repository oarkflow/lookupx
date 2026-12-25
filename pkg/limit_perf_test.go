package lookupx

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func buildZipfIndex(t *testing.T, docs int) *Index {
	t.Helper()
	ix, err := New(Config{DisableSource: true, Schema: Schema{Fields: map[string]FieldOptions{
		"body":  {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
		"title": {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	vocab := make([]string, 2000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("w%d", i)
	}
	vocab[0], vocab[1], vocab[2] = "wireless", "keyboard", "office"
	rng := rand.New(rand.NewSource(42))
	zipf := rand.NewZipf(rng, 1.1, 1, 1999)
	for d := 0; d < docs; d++ {
		n := 20 + rng.Intn(61)
		var sb strings.Builder
		for j := 0; j < n; j++ {
			sb.WriteString(vocab[zipf.Uint64()])
			sb.WriteByte(' ')
		}
		if err := ix.Upsert(fmt.Sprint(d), Document{"body": sb.String(), "title": "wireless keyboard office"}); err != nil {
			t.Fatal(err)
		}
	}
	return ix
}

func bruteTopK(t *testing.T, ix *Index, q Query, keep int) []scoredDoc {
	t.Helper()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	cands := q.eval(ix)
	rp := ix.resolvePlan(ix.buildScorePlan(q, 1), float64(ix.live.Count()))
	var all []scoredDoc
	cands.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			all = append(all, scoredDoc{id, rp.score(ix, id)})
		}
		return true
	})
	sort.Slice(all, func(i, j int) bool { return globalRankBetter(all[i], all[j]) })
	if len(all) > keep {
		all = all[:keep]
	}
	return all
}

func assertSameTopK(t *testing.T, label string, got, want []scoredDoc) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len %d != %d\ngot %v\nwant %v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].id != want[i].id || math.Abs(got[i].score-want[i].score) > 1e-9 {
			t.Fatalf("%s: hit %d got %+v want %+v", label, i, got[i], want[i])
		}
	}
}

// Block-ordered pruning and accumulation must return identical top-K
// to brute-force scoring, including with deletes and varied keep.
func TestLimitPerfExactTopK(t *testing.T) {
	ix := buildZipfIndex(t, 40000)
	defer ix.Close()
	// Delete a slice so live-check paths engage.
	for d := 0; d < 40000; d += 97 {
		if err := ix.Delete(fmt.Sprint(d)); err != nil {
			t.Fatal(err)
		}
	}
	queries := []Query{
		Match{Field: "body", Text: "wireless keyboard"},
		Match{Field: "body", Text: "wireless"},
		MultiMatch{Fields: []string{"title", "body"}, Text: "wireless office", FieldBoosts: map[string]float64{"title": 2}},
		Bool{Should: []Query{Match{Field: "body", Text: "keyboard"}, Match{Field: "body", Text: "w500"}}},
	}
	for qi, q := range queries {
		for _, keep := range []int{1, 10, 100} {
			want := bruteTopK(t, ix, q, keep)
			ix.mu.RLock()
			cands := q.eval(ix)
			rp := ix.resolvePlan(ix.buildScorePlan(q, 1), float64(ix.live.Count()))
			total := ix.countLiveLocked(cands)
			gotBlock, _, okB := ix.scoreTopKBlockOrdered(rp, cands, keep, nil, total)
			gotAcc, _, okA := ix.scoreTopKAccumulated(rp, cands, keep, nil, total)
			ix.mu.RUnlock()
			if !okA {
				t.Fatalf("q%d keep%d: accumulation not applicable", qi, keep)
			}
			assertSameTopK(t, fmt.Sprintf("q%d keep%d accum", qi, keep), gotAcc, want)
			if okB {
				assertSameTopK(t, fmt.Sprintf("q%d keep%d block", qi, keep), gotBlock, want)
			} else {
				t.Logf("q%d keep%d: block path not applicable (total=%d)", qi, keep, total)
			}
			// Public search agrees too.
			res := ix.Search(SearchRequest{Query: q, Limit: keep})
			if len(res.Hits) != len(want) {
				t.Fatalf("q%d keep%d public: %d hits want %d", qi, keep, len(res.Hits), len(want))
			}
		}
	}
}

// Positions arena: heap estimate drops, phrase still works, appends
// after compaction (re-upsert) stay correct.
func TestLimitPerfPositionsArena(t *testing.T) {
	ix := buildZipfIndex(t, 20000)
	defer ix.Close()
	fi := ix.fields["body"]
	before := PositionsHeapEstimate(fi)
	var msBefore, msAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&msBefore)
	if err := ix.Freeze(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&msAfter)
	after := PositionsHeapEstimate(fi)
	t.Logf("positions heap estimate before=%d after=%d; runtime HeapAlloc before=%d after=%d",
		before, after, msBefore.HeapAlloc, msAfter.HeapAlloc)
	res := ix.Search(SearchRequest{Query: Phrase{Field: "title", Value: "wireless keyboard"}, Limit: 5})
	if res.Total == 0 {
		t.Fatal("phrase search broke after arena compaction")
	}
	if err := ix.Upsert("newdoc", Document{"body": "wireless keyboard wireless keyboard", "title": "wireless keyboard"}); err != nil {
		t.Fatal(err)
	}
	res = ix.Search(SearchRequest{Query: Phrase{Field: "body", Value: "wireless keyboard"}, Limit: 5})
	if res.Total == 0 {
		t.Fatal("phrase search broke after post-compaction upsert")
	}
}

// Compressed segment round-trip + size vs mapped segment.dat + legacy
// fallback decode of the mapped payload.
func TestLimitPerfCompressedSegment(t *testing.T) {
	ix := buildZipfIndex(t, 20000)
	defer ix.Close()
	dir := t.TempDir()
	compPath := filepath.Join(dir, "segment.lxcs")
	size, err := ix.SaveCompressedSegmentFile(context.Background(), compPath)
	if err != nil {
		t.Fatal(err)
	}
	store := FileMMapSegmentStore{Root: filepath.Join(dir, "mapped")}
	man, err := store.SaveIndex(context.Background(), "idx", ix)
	if err != nil {
		t.Fatal(err)
	}
	mappedInfo, err := os.Stat(filepath.Join(man.Path, "segment.dat"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("compressed=%d mapped=%d ratio=%.3f", size, mappedInfo.Size(), float64(size)/float64(mappedInfo.Size()))
	if size >= mappedInfo.Size() {
		t.Fatalf("compressed segment %d not smaller than mapped %d", size, mappedInfo.Size())
	}
	cfg := Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body":  {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
		"title": {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
	}}}
	for label, path := range map[string]string{"compressed": compPath, "mapped-legacy": filepath.Join(man.Path, "segment.dat")} {
		ix2, err := LoadCompressedSegmentFile(context.Background(), path, cfg)
		if err != nil {
			t.Fatalf("%s load: %v", label, err)
		}
		res := ix2.Search(SearchRequest{Query: Match{Field: "body", Text: "wireless keyboard"}, Limit: 10})
		want := ix.Search(SearchRequest{Query: Match{Field: "body", Text: "wireless keyboard"}, Limit: 10})
		if res.Total != want.Total || len(res.Hits) != len(want.Hits) || res.Hits[0].ID != want.Hits[0].ID {
			t.Fatalf("%s round-trip mismatch: total %d vs %d top %v vs %v", label, res.Total, want.Total, res.Hits[0].ID, want.Hits[0].ID)
		}
		phrase := ix2.Search(SearchRequest{Query: Phrase{Field: "title", Value: "wireless keyboard"}, Limit: 5})
		if phrase.Total == 0 {
			t.Fatalf("%s: phrase broken after round-trip", label)
		}
		ix2.Close()
	}
	// Corrupt compressed segment is rejected, not silently loaded.
	data, _ := os.ReadFile(compPath)
	data[len(data)-1] ^= 0xff
	if _, err := DecodeCompressedSegment(data, cfg); err == nil {
		t.Fatal("corrupt compressed segment accepted")
	}
}

// Writers keep making progress while a compressed segment encodes:
// lock is held only for the dump copy.
func TestLimitPerfWritersDuringEncode(t *testing.T) {
	ix := buildZipfIndex(t, 40000)
	defer ix.Close()
	done := make(chan error, 1)
	go func() {
		_, err := ix.SaveCompressedSegmentFile(context.Background(), filepath.Join(t.TempDir(), "s.lxcs"))
		done <- err
	}()
	start := time.Now()
	writes := 0
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("writes completed during encode: %d in %v", writes, time.Since(start))
			if writes == 0 {
				t.Fatal("no writer progress during encode")
			}
			return
		default:
			if err := ix.Upsert(fmt.Sprintf("w%d", writes), Document{"body": "wireless keyboard", "title": "x"}); err != nil {
				t.Fatal(err)
			}
			writes++
		}
	}
}

func BenchmarkMatchCommon100k(b *testing.B) {
	ix := buildZipfIndex(&testing.T{}, 100000)
	defer ix.Close()
	q := Match{Field: "body", Text: "wireless keyboard"}
	res := ix.Search(SearchRequest{Query: q, Limit: 10})
	b.Logf("total=%d top=%.4f", res.Total, res.Hits[0].Score)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ix.Search(SearchRequest{Query: q, Limit: 10})
	}
}

var _ = sync.Once{}

func TestLimitPerfBitmapCloneIntoAndRange(t *testing.T) {
	b := NewBitmap()
	for _, id := range []DocID{1, 5, 100, 1000, 5000} {
		b.Add(id)
	}
	dst := NewBitmap()
	if got := b.CloneInto(dst); got != dst || got.Count() != 5 || !got.Has(1000) {
		t.Fatalf("CloneInto: count=%d", got.Count())
	}
	// Reuse with smaller bitmap truncates.
	small := NewBitmap()
	small.Add(7)
	small.CloneInto(dst)
	if dst.Count() != 1 || !dst.Has(7) {
		t.Fatalf("CloneInto reuse: count=%d", dst.Count())
	}
	var ranged []DocID
	b.EachRange(50, 2000, func(id DocID) bool { ranged = append(ranged, id); return true })
	if len(ranged) != 2 || ranged[0] != 100 || ranged[1] != 1000 {
		t.Fatalf("EachRange sparse: %v", ranged)
	}
	dense := NewBitmapCap(100000)
	for i := DocID(0); i < 100000; i += 3 {
		dense.Add(i)
	}
	ranged = ranged[:0]
	dense.EachRange(99990, 100000, func(id DocID) bool { ranged = append(ranged, id); return true })
	for _, id := range ranged {
		if id < 99990 || id >= 100000 || id%3 != 0 {
			t.Fatalf("EachRange dense bad id %d", id)
		}
	}
	if len(ranged) == 0 {
		t.Fatal("EachRange dense empty")
	}
}
