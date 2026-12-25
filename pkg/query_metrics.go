package lookupx

import (
	"fmt"
	"math/bits"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/oarkflow/fh"
)

// Fixed power-of-two microsecond buckets avoid storing individual samples.
// These counters follow the lifetime of the managed index generation.
type queryMetrics struct {
	durations    [48]atomic.Uint64
	slow, failed atomic.Uint64
}

func (m *queryMetrics) observe(c fh.Ctx, start time.Time) {
	d := time.Since(start)
	us := uint64((d + time.Microsecond - 1) / time.Microsecond)
	m.durations[min(len(m.durations)-1, bits.Len64(max(1, us)-1))].Add(1)
	if d >= 100*time.Millisecond {
		m.slow.Add(1)
	}
	if c.StatusCode() >= 400 {
		m.failed.Add(1)
	}
}

func (ix *Index) writeMetrics(b *strings.Builder, info ManagedIndexInfo) {
	m := &ix.queryMetrics
	var cum [48]uint64
	var total uint64
	for i := range cum {
		total += m.durations[i].Load()
		cum[i] = total
	}
	for _, p := range []int{50, 95, 99} {
		var upper uint64
		if total > 0 {
			for i, n := range cum {
				if n*100 >= total*uint64(p) {
					upper = 1 << i
					break
				}
			}
		}
		fmt.Fprintf(b, "lookupx_index_query_latency_us{index=\"%s\",quantile=\"0.%d\"} %d\n", escapeMetricLabel(info.ID), p, upper)
	}
	ix.mu.RLock()
	seq, replayed := ix.walSeq, ix.replayed
	ix.mu.RUnlock()
	var cached int64
	if info.Partitioned {
		servingPartitions.mu.Lock()
		for k, v := range servingPartitions.entries {
			if strings.HasPrefix(filepath.Base(filepath.Dir(k.path)), info.ID+"-b") {
				cached += v.bytes
			}
		}
		servingPartitions.mu.Unlock()
	}
	fmt.Fprintf(b, "lookupx_index_queries_total{index=\"%s\"} %d\nlookupx_index_query_errors_total{index=\"%s\"} %d\nlookupx_index_slow_queries_total{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), total, escapeMetricLabel(info.ID), m.failed.Load(), escapeMetricLabel(info.ID), m.slow.Load())
	fmt.Fprintf(b, "lookupx_index_wal_sequence{index=\"%s\"} %d\nlookupx_index_wal_replayed_total{index=\"%s\"} %d\nlookupx_index_cache_bytes{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), seq, escapeMetricLabel(info.ID), replayed, escapeMetricLabel(info.ID), cached)
	var rate float64
	if info.Progress.Took > 0 {
		rate = float64(info.Progress.Indexed) / info.Progress.Took.Seconds()
	}
	fmt.Fprintf(b, "lookupx_index_rows_per_second{index=\"%s\"} %g\nlookupx_index_skipped_rows{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), rate, escapeMetricLabel(info.ID), info.Progress.Skipped)
}
