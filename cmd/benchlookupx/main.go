package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"time"

	lookup "github.com/oarkflow/lookupx/pkg"
)

type row struct {
	ID     string            `json:"id"`
	Fields map[string]string `json:"fields"`
}
type query struct {
	Type    string            `json:"type"`
	Name    string            `json:"name"`
	Fields  map[string]string `json:"fields"`
	Field   string            `json:"field,omitempty"`
	Value   string            `json:"value,omitempty"`
	GTE     string            `json:"gte,omitempty"`
	LTE     string            `json:"lte,omitempty"`
	Offset  int               `json:"offset,omitempty"`
	Limit   int               `json:"limit"`
	OwnerID string            `json:"owner_id,omitempty"`
}
type result struct {
	Prefetch        bool      `json:"prefetch,omitempty"`
	Engine          string    `json:"engine"`
	Disk            bool      `json:"disk,omitempty"`
	Rows            int       `json:"rows"`
	IndexNanos      int64     `json:"index_nanos"`
	IndexRowsPerSec float64   `json:"index_rows_per_sec"`
	IndexHeapBytes  uint64    `json:"index_heap_bytes"`
	IndexHeapDelta  uint64    `json:"index_heap_delta_bytes"`
	StoreBytes      int64     `json:"store_bytes,omitempty"`
	WarmupLoops     int       `json:"warmup_loops"`
	Queries         []qresult `json:"queries"`
}
type qresult struct {
	Name     string   `json:"name"`
	AvgNanos int64    `json:"avg_nanos"`
	P50Nanos int64    `json:"p50_nanos"`
	P95Nanos int64    `json:"p95_nanos"`
	P99Nanos int64    `json:"p99_nanos"`
	Hits     int      `json:"hits"`
	TopIDs   []string `json:"top_ids,omitempty"`
	Loops    int      `json:"loops"`
}

func main() {
	dataPath := flag.String("data", "benchdata/dataset.jsonl", "dataset JSONL")
	queryPath := flag.String("queries", "benchdata/queries.jsonl", "queries JSONL")
	fieldsCSV := flag.String("fields", "field_a,field_b,field_c", "comma-separated indexed fields")
	loops := flag.Int("loops", 1000, "query loops")
	rankPrefixes := flag.Bool("rank-prefixes", false, "use BM25 scoring instead of constant-score prefix filtering")
	prefetch := flag.Bool("prefetch", false, "overlap source decoding with ordered bulk indexing")
	disk := flag.Bool("disk", false, "persist the built index to disk and serve queries from a reopened, mmap-backed copy")
	diskDir := flag.String("disk-dir", "", "directory for the on-disk segment store (defaults to a temp dir under -data's benchdata root)")
	cpuProfile := flag.String("cpuprofile", "", "write indexing CPU profile to this file")
	memProfile := flag.String("memprofile", "", "write post-index heap profile to this file")
	flag.Parse()
	if *loops < 1 {
		panic("loops must be positive")
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			panic(err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			panic(err)
		}
		defer pprof.StopCPUProfile()
	}
	fields := split(*fieldsCSV)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	schemaFields := map[string]lookup.FieldOptions{}
	for _, f := range fields {
		switch f {
		case "title", "body", "description", "client_proc_desc":
			schemaFields[f] = lookup.FieldOptions{Kind: lookup.FieldText, Indexed: true, Stored: false, Lowercase: true, Phrase: true, TermSearch: true}
		case "price", "price_amount":
			schemaFields[f] = lookup.FieldOptions{Kind: lookup.FieldFloat, Indexed: true, Sortable: true}
		case "event_date", "published_at":
			schemaFields[f] = lookup.FieldOptions{Kind: lookup.FieldTime, Indexed: true, Sortable: true}
		default: // sku, category, other keywords
			schemaFields[f] = lookup.FieldOptions{Kind: lookup.FieldKeyword, Indexed: true, Lookup: true, Prefix: true, Lowercase: true, TermSearch: true}
		}
	}
	schemaFields["__composite"] = lookup.FieldOptions{Kind: lookup.FieldKeyword, Lookup: true, Lowercase: true}
	initialCapacity := max(countLines(*dataPath), 1024)
	ix, err := lookup.New(lookup.Config{Schema: lookup.Schema{Fields: schemaFields}, DisableSource: true, InitialCapacity: initialCapacity, Clock: lookup.StaticClock{T: time.Unix(0, 0)}})
	if err != nil {
		panic(err)
	}
	fieldIDs := fieldIDs(ix, fields)
	compositeFieldID := ix.FieldID("__composite")

	f, err := os.Open(*dataPath)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	start := time.Now()
	rows := 0
	src := jsonlSource{r: bufio.NewScanner(f), fields: fields, fieldIDs: fieldIDs, compositeFieldID: compositeFieldID}
	stats, err := ix.IndexFrom(context.Background(), src, lookup.BulkOptions{Prefetch: *prefetch, Name: "bench", BatchSize: 65536, SkipBadRecords: false})
	if err != nil {
		panic(err)
	}
	rows = int(stats.Indexed)
	var storeBytes int64
	if *disk {
		dir := *diskDir
		if dir == "" {
			dir = filepath.Join(filepath.Dir(*dataPath), "lookupx-disk-store")
		}
		if err := os.RemoveAll(dir); err != nil {
			panic(err)
		}
		store := lookup.FileMMapSegmentStore{Root: dir}
		man, err := store.SaveIndex(context.Background(), "0", ix)
		if err != nil {
			panic(err)
		}
		ix.Close()
		storeBytes = dirSize(man.Path)
		diskIx, _, err := store.LoadIndex(context.Background(), "0", lookup.Config{Schema: lookup.Schema{Fields: schemaFields}, DisableSource: true, InitialCapacity: initialCapacity, Clock: lookup.StaticClock{T: time.Unix(0, 0)}})
		if err != nil {
			panic(err)
		}
		ix = diskIx
	}
	idxNanos := time.Since(start).Nanoseconds()
	if *cpuProfile != "" {
		pprof.StopCPUProfile()
	}
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	if *memProfile != "" {
		f, err := os.Create(*memProfile)
		if err != nil {
			panic(err)
		}
		if err := pprof.WriteHeapProfile(f); err != nil {
			panic(err)
		}
		f.Close()
	}

	qs := readQueries(*queryPath)
	qr := make([]qresult, 0, len(qs))
	dst := make([]lookup.Hit, 0, 16)
	const warmupLoops = 100
	for _, q := range qs {
		if q.Limit <= 0 {
			q.Limit = 10
		}
		var query lookup.Query
		field, value := q.Field, strings.ToLower(q.Value)
		if field == "" {
			for _, f := range fields {
				if v, ok := q.Fields[f]; ok {
					field, value = f, strings.ToLower(v)
					break
				}
			}
		}
		switch q.Type {
		case "term", "page":
			query = lookup.Term{Field: field, Value: value}
		case "prefix":
			query = lookup.Prefix{Field: field, Value: value}
		case "contains":
			query = lookup.Contains{Field: field, Value: value}
		case "phrase":
			query = lookup.Phrase{Field: field, Value: q.Value}
		case "text":
			// Ranked BM25 OR, matching Lucene SHOULD-of-TermQueries scored
			// and Elasticsearch match operator=or.
			query = lookup.Match{Field: field, Text: q.Value}
		case "range":
			query = lookup.Range{Field: field, GTE: q.GTE, LTE: q.LTE}
		default:
			vals := make([]string, len(fields))
			for i, f := range fields {
				vals[i] = strings.ToLower(q.Fields[f])
			}
			query = lookup.Term{Field: "__composite", Value: strings.Join(vals, "\x1f")}
		}
		if q.OwnerID != "" {
			owner := lookup.Term{Field: "owner_id", Value: q.OwnerID}
			if q.Type == "prefix" && !*rankPrefixes {
				// Lucene PrefixQuery is constant-score. Clear also uses FILTER
				// for both clauses when a work item is supplied.
				query = lookup.Bool{Filter: []lookup.Query{query, owner}}
			} else {
				query = lookup.Bool{Must: []lookup.Query{query}, Filter: []lookup.Query{owner}}
			}
		}
		offset := 0
		if q.Type == "page" {
			offset = q.Offset
		}
		for i := 0; i < warmupLoops; i++ {
			_, dst = ix.SearchInto(lookup.SearchRequest{Query: query, Limit: q.Limit, Offset: offset}, dst[:0])
		}
		durs := make([]int64, *loops)
		hits := 0
		for i := 0; i < *loops; i++ {
			t0 := time.Now()
			_, dst = ix.SearchInto(lookup.SearchRequest{Query: query, Limit: q.Limit, Offset: offset}, dst[:0])
			durs[i] = time.Since(t0).Nanoseconds()
			hits = len(dst)
		}
		sort.Slice(durs, func(a, b int) bool { return durs[a] < durs[b] })
		var sum int64
		for _, d := range durs {
			sum += d
		}
		pct := func(p float64) int64 {
			if len(durs) == 0 {
				return 0
			}
			i := int(p * float64(len(durs)-1))
			return durs[i]
		}
		ids := make([]string, len(dst))
		for i := range dst {
			ids[i] = dst[i].ID
		}
		qr = append(qr, qresult{Name: q.Name, AvgNanos: sum / int64(max(*loops, 1)), P50Nanos: pct(0.50), P95Nanos: pct(0.95), P99Nanos: pct(0.99), Hits: hits, TopIDs: ids, Loops: *loops})
	}
	var heapDelta uint64
	if mem.HeapAlloc > before.HeapAlloc {
		heapDelta = mem.HeapAlloc - before.HeapAlloc
	}
	out := result{Engine: "lookupx", Prefetch: *prefetch, Disk: *disk, Rows: rows, IndexNanos: idxNanos, IndexRowsPerSec: float64(rows) / (float64(idxNanos) / 1e9), IndexHeapBytes: mem.HeapAlloc, IndexHeapDelta: heapDelta, StoreBytes: storeBytes, WarmupLoops: warmupLoops, Queries: qr}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}

// countLines gives the index a realistic InitialCapacity so its maps and
// bitmaps presize once instead of rehashing/growing across the whole load,
// matching how a caller would configure it for a known-size import.
func countLines(path string) int {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	n := 0
	for sc.Scan() {
		n++
	}
	return n
}

func dirSize(dir string) int64 {
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func split(s string) []string {
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
func fieldIDs(ix *lookup.Index, fields []string) []lookup.FieldID {
	ids := make([]lookup.FieldID, len(fields))
	for i, f := range fields {
		ids[i] = ix.FieldID(f)
	}
	return ids
}

type jsonlSource struct {
	r                *bufio.Scanner
	fields           []string
	fieldIDs         []lookup.FieldID
	compositeFieldID lookup.FieldID
	err              error
}

func (s jsonlSource) Open(ctx context.Context) (lookup.Cursor, error) {
	s.r.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &s, nil
}
func (s *jsonlSource) Next(ctx context.Context, dst *lookup.SourceRecord) bool {
	if !s.r.Scan() {
		s.err = s.r.Err()
		return false
	}
	var rw row
	if err := json.Unmarshal(s.r.Bytes(), &rw); err != nil {
		s.err = err
		return false
	}
	dst.Reset()
	dst.ID = rw.ID
	values := make([]string, len(s.fields))
	for i, f := range s.fields {
		values[i] = strings.ToLower(rw.Fields[f])
		switch f {
		case "event_date", "published_at":
			parsed, err := time.Parse("2006-01-02", values[i])
			if err != nil {
				s.err = err
				return false
			}
			dst.AddUnixTime(s.fieldIDs[i], parsed.Unix())
		case "price", "price_amount":
			n, err := strconv.ParseFloat(values[i], 64)
			if err != nil {
				s.err = err
				return false
			}
			dst.AddNumber(s.fieldIDs[i], n)
		case "title", "body", "description", "client_proc_desc":
			dst.AddText(s.fieldIDs[i], values[i], true)
		default:
			dst.AddKeyword(s.fieldIDs[i], values[i], true)
		}
	}
	dst.AddKeyword(s.compositeFieldID, strings.Join(values, "\x1f"), true)
	return true
}
func (s *jsonlSource) Err() error   { return s.err }
func (s *jsonlSource) Close() error { return nil }
func readQueries(path string) []query {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	var out []query
	for sc.Scan() {
		var q query
		if err := json.Unmarshal(sc.Bytes(), &q); err != nil {
			panic(err)
		}
		out = append(out, q)
	}
	return out
}
