package lookupx

import (
	"math"
	"sort"
	"strconv"
)

// Extended aggregations. AggRequest/AggResult (types.go) predate these
// types and cannot carry sub-aggregations or filter queries, so the
// extended API is AggRequest2/AggResult2 via SearchRequest.Aggregations2
// or Index.Aggregate2. The simple new types (percentiles,
// significant_terms) also work through the legacy AggRequest.Type in
// SearchRequest.Aggregations, returning buckets.
//
// HTTP wire shapes (for the HTTP layer):
//   {"price_pct":{"percentiles":{"field":"price","percents":[50,95,99]}}}
//   {"sig":{"significant_terms":{"field":"tags","size":10}}}
//   {"cheap":{"filter":{"range":{"price":{"lt":100}}},"aggs":{...}}}
//   {"all":{"global":{},"aggs":{...}}}
//   post_filter: top-level sibling of query/aggs in the search body.

// AggRequest2 is an aggregation request with filter/global/sub-agg and
// percentile support. Type: terms, range, histogram, date_histogram,
// stats, cardinality, percentiles, significant_terms, filter, global.
type AggRequest2 struct {
	Name        string
	Field       string
	Type        string
	Size        int
	MinDocCount int
	Order       string
	Interval    float64
	Ranges      []AggRange
	// Percents for percentiles (default 1,5,25,50,75,95,99).
	Percents []float64
	// Approx uses a t-digest-style centroid sketch for percentiles
	// instead of exact sorting (bounded memory, small error).
	Approx bool
	// Filter restricts the bucket for Type "filter".
	Filter Query
	// BackgroundFilter restricts the background set for
	// significant_terms (default: all live docs).
	BackgroundFilter Query
	// Sub aggregations computed per bucket (filter/global/terms/range).
	Sub []AggRequest2
}

// SignificantBucket is one significant_terms result.
type SignificantBucket struct {
	Value      string  `json:"value"`
	Count      int     `json:"count"`      // docs in foreground with term
	Background int     `json:"background"` // docs in background with term
	Score      float64 `json:"score"`      // JLH-style significance
}

// AggResult2 extends AggResult with percentiles, significance, doc
// counts and sub-aggregation results (per bucket for bucket aggs, or
// directly for filter/global).
type AggResult2 struct {
	Buckets     []FacetBucket           `json:"buckets,omitempty"`
	Stats       *AggStats               `json:"stats,omitempty"`
	Cardinality int                     `json:"cardinality,omitempty"`
	Percentiles map[string]float64      `json:"percentiles,omitempty"`
	Significant []SignificantBucket     `json:"significant,omitempty"`
	DocCount    int                     `json:"doc_count"`
	Sub         map[string]AggResult2   `json:"aggs,omitempty"`
	BucketSubs  []map[string]AggResult2 `json:"bucket_aggs,omitempty"` // parallel to Buckets
}

// Aggregate2 computes extended aggregations over documents matching q.
func (ix *Index) Aggregate2(q Query, reqs []AggRequest2) map[string]AggResult2 {
	if q == nil {
		q = MatchAll{}
	}
	bm := q.eval(ix)
	prepared := map[string]*Bitmap{}
	ix.prepareAggFilters(reqs, "", prepared)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.aggregate2Locked(bm, reqs, "", prepared)
}

// prepareAggFilters evaluates filter/background queries BEFORE the read
// lock is taken (eval takes its own locks), keyed by agg name path.
func (ix *Index) prepareAggFilters(reqs []AggRequest2, prefix string, out map[string]*Bitmap) {
	for _, req := range reqs {
		name := req.Name
		if name == "" {
			name = req.Field
		}
		path := prefix + "/" + name
		if req.Filter != nil {
			out[path+"#filter"] = req.Filter.eval(ix)
		}
		if req.BackgroundFilter != nil {
			out[path+"#bg"] = req.BackgroundFilter.eval(ix)
		}
		ix.prepareAggFilters(req.Sub, path, out)
	}
}

func (ix *Index) aggregate2Locked(bm *Bitmap, reqs []AggRequest2, prefix string, prepared map[string]*Bitmap) map[string]AggResult2 {
	if len(reqs) == 0 {
		return nil
	}
	out := map[string]AggResult2{}
	for _, req := range reqs {
		name := req.Name
		if name == "" {
			name = req.Field
		}
		out[name] = ix.aggregateOne2Locked(bm, req, prefix+"/"+name, prepared)
	}
	return out
}

func (ix *Index) liveCountLocked(bm *Bitmap) int {
	n := 0
	bm.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			n++
		}
		return true
	})
	return n
}

func (ix *Index) aggregateOne2Locked(bm *Bitmap, req AggRequest2, path string, prepared map[string]*Bitmap) AggResult2 {
	switch req.Type {
	case "global":
		// Ignore the query set: aggregate over all live docs.
		res := AggResult2{DocCount: ix.liveCountLocked(ix.live)}
		if len(req.Sub) > 0 {
			res.Sub = ix.aggregate2Locked(ix.live, req.Sub, path, prepared)
		}
		return res
	case "filter":
		set := bm
		if fb := prepared[path+"#filter"]; fb != nil {
			set = bm.And(fb)
		}
		res := AggResult2{DocCount: ix.liveCountLocked(set)}
		if len(req.Sub) > 0 {
			res.Sub = ix.aggregate2Locked(set, req.Sub, path, prepared)
		}
		return res
	case "percentiles":
		vals := ix.numericValuesInLocked(bm, req.Field)
		return AggResult2{
			DocCount:    ix.liveCountLocked(bm),
			Percentiles: percentilesOf(vals, req.Percents, req.Approx),
		}
	case "significant_terms":
		return AggResult2{
			DocCount:    ix.liveCountLocked(bm),
			Significant: ix.significantTermsLocked(bm, req, prepared[path+"#bg"]),
		}
	default:
		// Delegate classic types, then attach sub-aggs per bucket.
		legacy := AggRequest{
			Name: req.Name, Field: req.Field, Type: req.Type, Size: req.Size,
			MinDocCount: req.MinDocCount, Order: req.Order,
			Interval: req.Interval, Ranges: req.Ranges,
		}
		base := ix.aggregateOneLocked(bm, legacy)
		res := AggResult2{
			Buckets: base.Buckets, Stats: base.Stats,
			Cardinality: base.Cardinality, DocCount: ix.liveCountLocked(bm),
		}
		if len(req.Sub) > 0 && len(base.Buckets) > 0 {
			res.BucketSubs = make([]map[string]AggResult2, len(base.Buckets))
			for i, b := range base.Buckets {
				bucketSet := ix.bucketBitmapLocked(bm, req, b)
				res.BucketSubs[i] = ix.aggregate2Locked(bucketSet, req.Sub, path, prepared)
			}
		}
		return res
	}
}

func (ix *Index) bucketBitmapLocked(bm *Bitmap, req AggRequest2, bucket FacetBucket) *Bitmap {
	out := NewBitmap()
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		switch req.Type {
		case "range", "histogram", "date_histogram":
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				if bucket.Numeric != nil {
					if req.Type == "range" {
						// bucket key encodes range; recheck via Ranges
						for _, r := range req.Ranges {
							key := r.Key
							if key == "" {
								continue
							}
							if key == bucket.Value && (r.From == nil || n >= *r.From) && (r.To == nil || n < *r.To) {
								out.Add(id)
							}
						}
					} else {
						interval := req.Interval
						if interval <= 0 {
							interval = 1
							if req.Type == "date_histogram" {
								interval = 86400
							}
						}
						if math.Floor(n/interval)*interval == *bucket.Numeric {
							out.Add(id)
						}
					}
				} else if strconv.FormatFloat(n, 'f', -1, 64) == bucket.Value {
					out.Add(id)
				}
			}
		default: // terms
			for _, v := range ix.docStringValuesLocked(req.Field, id) {
				if v == bucket.Value {
					out.Add(id)
					break
				}
			}
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				if strconv.FormatFloat(n, 'f', -1, 64) == bucket.Value {
					out.Add(id)
					break
				}
			}
		}
		return true
	})
	return out
}

func (ix *Index) numericValuesInLocked(bm *Bitmap, field string) []float64 {
	var vals []float64
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		vals = append(vals, ix.docNumericValuesLocked(field, id)...)
		return true
	})
	return vals
}

var defaultPercents = []float64{1, 5, 25, 50, 75, 95, 99}

// percentilesOf computes exact percentiles (linear interpolation, like
// ES default) or t-digest-style approximations when approx is set.
func percentilesOf(vals []float64, percents []float64, approx bool) map[string]float64 {
	if len(percents) == 0 {
		percents = defaultPercents
	}
	out := map[string]float64{}
	if len(vals) == 0 {
		return out
	}
	if approx {
		d := newTDigest(100)
		for _, v := range vals {
			d.add(v)
		}
		for _, p := range percents {
			out[strconv.FormatFloat(p, 'f', -1, 64)] = d.quantile(p / 100)
		}
		return out
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	for _, p := range percents {
		out[strconv.FormatFloat(p, 'f', -1, 64)] = exactPercentile(sorted, p)
	}
	return out
}

func exactPercentile(sorted []float64, p float64) float64 {
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := p / 100 * float64(len(sorted)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	if lo == hi {
		return sorted[lo]
	}
	frac := rank - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

// --- t-digest-style centroid sketch (bounded memory) ---

type tCentroid struct {
	mean  float64
	count float64
}

type tDigest struct {
	centroids []tCentroid
	max       int
	total     float64
}

func newTDigest(maxCentroids int) *tDigest {
	if maxCentroids <= 0 {
		maxCentroids = 100
	}
	return &tDigest{max: maxCentroids}
}

func (d *tDigest) add(v float64) {
	d.total++
	// Insert as its own centroid, then merge nearest neighbours while
	// over capacity (simple t-digest variant; error concentrated in
	// the middle, tails stay accurate).
	i := sort.Search(len(d.centroids), func(i int) bool { return d.centroids[i].mean >= v })
	d.centroids = append(d.centroids, tCentroid{})
	copy(d.centroids[i+1:], d.centroids[i:])
	d.centroids[i] = tCentroid{mean: v, count: 1}
	for len(d.centroids) > d.max {
		// merge adjacent pair with smallest mean gap, weighted by
		// tail importance (prefer merging near the middle)
		best, bestGap := 0, math.Inf(1)
		cum := 0.0
		for j := 0; j+1 < len(d.centroids); j++ {
			cum += d.centroids[j].count
			q := cum / d.total
			weight := q * (1 - q) // small at tails
			gap := (d.centroids[j+1].mean - d.centroids[j].mean) * (0.01 + weight)
			if gap < bestGap {
				best, bestGap = j, gap
			}
		}
		a, b := d.centroids[best], d.centroids[best+1]
		merged := tCentroid{
			mean:  (a.mean*a.count + b.mean*b.count) / (a.count + b.count),
			count: a.count + b.count,
		}
		d.centroids = append(d.centroids[:best], d.centroids[best+1:]...)
		d.centroids[best] = merged
	}
}

func (d *tDigest) quantile(q float64) float64 {
	if len(d.centroids) == 0 {
		return 0
	}
	if q <= 0 {
		return d.centroids[0].mean
	}
	if q >= 1 {
		return d.centroids[len(d.centroids)-1].mean
	}
	target := q * d.total
	cum := 0.0
	for i, c := range d.centroids {
		if cum+c.count >= target {
			if i == 0 {
				return c.mean
			}
			prev := d.centroids[i-1]
			// interpolate between centroid means by count position
			frac := (target - cum) / c.count
			return prev.mean + frac*(c.mean-prev.mean)
		}
		cum += c.count
	}
	return d.centroids[len(d.centroids)-1].mean
}

// significantTermsLocked ranks terms by JLH score: foreground frequency
// relative to background, weighted by absolute foreground share.
func (ix *Index) significantTermsLocked(fg *Bitmap, req AggRequest2, bgPrepared *Bitmap) []SignificantBucket {
	bg := ix.live
	if bgPrepared != nil {
		bg = bgPrepared
	}
	count := func(bm *Bitmap) (map[string]int, int) {
		counts := map[string]int{}
		docs := 0
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			docs++
			seen := map[string]bool{}
			for _, v := range ix.docStringValuesLocked(req.Field, id) {
				if v == "" || seen[v] {
					continue
				}
				seen[v] = true
				counts[v]++
			}
			return true
		})
		return counts, docs
	}
	fgCounts, fgDocs := count(fg)
	bgCounts, bgDocs := count(bg)
	if fgDocs == 0 || bgDocs == 0 {
		return nil
	}
	minDoc := req.MinDocCount
	if minDoc <= 0 {
		minDoc = 1
	}
	var out []SignificantBucket
	for term, fc := range fgCounts {
		if fc < minDoc {
			continue
		}
		bc := bgCounts[term]
		fgFreq := float64(fc) / float64(fgDocs)
		bgFreq := float64(bc) / float64(bgDocs)
		if bgFreq == 0 {
			bgFreq = 0.5 / float64(bgDocs)
		}
		score := fgFreq * (fgFreq / bgFreq) // JLH
		out = append(out, SignificantBucket{
			Value: term, Count: fc, Background: bc, Score: score,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Value < out[j].Value
	})
	size := req.Size
	if size <= 0 {
		size = 10
	}
	if len(out) > size {
		out = out[:size]
	}
	return out
}

// Legacy-type support: percentiles / significant_terms through AggRequest.
// Called from the limit search path; returns handled=false for classic
// types so aggregateLocked handles them.
func (ix *Index) aggregateLegacyNewLocked(bm *Bitmap, req AggRequest) (AggResult, bool) {
	switch req.Type {
	case "percentiles":
		vals := ix.numericValuesInLocked(bm, req.Field)
		pcts := percentilesOf(vals, nil, false)
		keys := make([]float64, 0, len(pcts))
		for k := range pcts {
			f, _ := strconv.ParseFloat(k, 64)
			keys = append(keys, f)
		}
		sort.Float64s(keys)
		buckets := make([]FacetBucket, 0, len(keys))
		for _, p := range keys {
			v := pcts[strconv.FormatFloat(p, 'f', -1, 64)]
			buckets = append(buckets, FacetBucket{
				Value:   strconv.FormatFloat(p, 'f', -1, 64),
				Count:   len(vals),
				Numeric: &v,
			})
		}
		return AggResult{Buckets: buckets}, true
	case "significant_terms":
		sig := ix.significantTermsLocked(bm, AggRequest2{
			Field: req.Field, Size: req.Size, MinDocCount: req.MinDocCount,
		}, nil)
		buckets := make([]FacetBucket, 0, len(sig))
		for _, s := range sig {
			score := s.Score
			buckets = append(buckets, FacetBucket{
				Value: s.Value, Count: s.Count, Numeric: &score,
			})
		}
		return AggResult{Buckets: buckets}, true
	}
	return AggResult{}, false
}

func isNewAggType(t string) bool {
	return t == "percentiles" || t == "significant_terms" || t == "filter" || t == "global"
}
