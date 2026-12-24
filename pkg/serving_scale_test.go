package pkg

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// BenchmarkPartitionConcurrency uses the same query and row shape as
// BenchmarkPartitionServing. Set LOOKUPX_SCALE_ROWS to opt into large builds.
func BenchmarkPartitionConcurrency(b *testing.B) {
	raw := os.Getenv("LOOKUPX_SCALE_ROWS")
	if raw == "" {
		b.Skip("set LOOKUPX_SCALE_ROWS to a comma-separated list of row counts")
	}
	for _, size := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(size))
		if err != nil || n < 75 {
			b.Fatalf("invalid row count %q", size)
		}
		b.Run(size, func(b *testing.B) {
			start := time.Now()
			store, cfg, mans := partitionFixture(b, (n+2)/3)
			// Keep the working set resident for each generation under comparison.
			if err := ConfigurePartitionCache(2 << 30); err != nil {
				b.Fatal(err)
			}
			rate := float64(3*((n+2)/3)) / time.Since(start).Seconds()
			var size int64
			for _, m := range mans {
				st, err := os.Stat(filepath.Join(m.Path, "segment.dat"))
				if err != nil {
					b.Fatal(err)
				}
				size += st.Size()
			}
			ctx := context.Background()
			req := SearchRequest{Query: Term{"description", "office"}, Limit: 25, WithDocs: true, SkipTotal: true}
			for _, workers := range []int{1, 8, 32, 64} {
				b.Run(fmt.Sprintf("clients_%d", workers), func(b *testing.B) {
					if _, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil); err != nil {
						b.Fatal(err)
					}
					samples := make([]int64, min(b.N, 65536))
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					var wg sync.WaitGroup
					ready := make(chan struct{})
					b.ReportAllocs()
					b.ResetTimer()
					for w := 0; w < workers; w++ {
						wg.Add(1)
						go func() {
							defer wg.Done()
							<-ready
							for j := w; j < b.N; j += workers {
								started := time.Now()
								res, err := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
								if err != nil || len(res.Hits) != 25 {
									b.Errorf("hits=%d err=%v", len(res.Hits), err)
									return
								}
								if j < len(samples) {
									samples[j] = time.Since(started).Nanoseconds()
								}
							}
						}()
					}
					close(ready)
					wg.Wait()
					b.StopTimer()
					runtime.ReadMemStats(&after)
					slices.Sort(samples)
					for _, p := range []int{50, 95, 99} {
						b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1e3, fmt.Sprintf("p%d-us", p))
					}
					b.ReportMetric(rate, "build-rows/s")
					b.ReportMetric(float64(size), "segment-B")
					b.ReportMetric(float64(after.HeapAlloc), "heap-B")
					b.ReportMetric(float64(after.NumGC-before.NumGC), "GCs")
					if status, err := os.ReadFile("/proc/self/status"); err == nil {
						for _, line := range strings.Split(string(status), "\n") {
							if strings.HasPrefix(line, "VmRSS:") {
								var kb int64
								if _, err = fmt.Sscanf(line, "VmRSS: %d kB", &kb); err == nil {
									b.ReportMetric(float64(kb*1024), "rss-B")
								}
							}
						}
					}
				})
			}
		})
	}
}

// BenchmarkConfiguredChargeLookup exercises the BCL schema using synthetic
// rows only. It does not open the configured database.
func BenchmarkConfiguredChargeLookup(b *testing.B) {
	c, err := LoadBCLConfig("../config/lookupx.bcl", nil)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	store := FileMMapSegmentStore{Root: b.TempDir()}
	_ = ConfigurePartitionCache(256 << 20)
	b.Cleanup(func() { _ = ConfigurePartitionCache(0); _ = ConfigurePartitionCache(256 << 20) })
	cfg := c.Indexes[0].ToConfig()
	cfg.InitialCapacity = 5000
	var mans []PersistentManifest
	for i := 0; i < 3; i++ {
		ix, err := New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		rows := make([]SourceRecord, 5000)
		for j := range rows {
			r := &rows[j]
			r.ID = fmt.Sprintf("%d-%05d", i, j)
			r.Seq = uint64(j + 1)
			code := fmt.Sprint(92000 + (j % 1000))
			r.AddKeyword(ix.FieldID("code"), code, true)
			r.AddKeyword(ix.FieldID("code_no_period"), code, true)
			r.AddText(ix.FieldID("description"), "Office visit treatment", true)
			r.AddText(ix.FieldID("fulltext"), "Office visit treatment", true)
			r.AddKeyword(ix.FieldID("work_item_uid"), fmt.Sprint(35+j/1000), true)
			r.AddKeyword(ix.FieldID("charge_type"), "ED_FACILITY", true)
			r.AddUnixTime(ix.FieldID("effective_date"), int64(1577836800+i*31536000))
		}
		if _, err = ix.IndexFrom(ctx, SliceSource{Records: rows}, BulkOptions{}); err != nil {
			b.Fatal(err)
		}
		man, err := store.SaveIndex(ctx, fmt.Sprint(i), ix)
		if err != nil {
			b.Fatal(err)
		}
		mans = append(mans, man)
		ix.Close()
	}
	cfg.InitialCapacity = 0
	ix, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer ix.Close()
	for _, raw := range []string{"code=92213", "term=office&work_item_uid=37", "term=office&work_item_uid=37&dos=2018-01-01"} {
		q, err := ix.CompileDatasourceLookup(raw)
		if err != nil {
			b.Fatal(err)
		}

		b.Run(raw, func(b *testing.B) {
			req := SearchRequest{Query: q, Limit: 25, WithDocs: true, SkipTotal: true}
			run := func() {
				r, e := SearchPartitionedPersistentResult(ctx, store, mans, cfg, req, nil)
				if e != nil || len(r.Hits) == 0 {
					b.Fatalf("hits=%d err=%v", len(r.Hits), e)
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
		})
	}
}
