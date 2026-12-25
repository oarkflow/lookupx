package lookupx

import (
	"math"
	"sort"
	"strconv"
	"time"
)

// docStringValuesLocked returns all values of a field for faceting/sorting:
// multi-value storage when present, else the single stored column / source.
func (ix *Index) docStringValuesLocked(field string, id DocID) []string {
	if mv := ix.multiStrings[field][id]; len(mv) > 0 {
		return mv
	}
	if v, ok := ix.stringValue(field, id); ok {
		return []string{v}
	}
	if int(id) < len(ix.docs) && ix.docs[id] != nil {
		if raw, ok := ix.docs[id][field]; ok && raw != nil {
			return valuesInto(raw, nil)
		}
	}
	return nil
}

func (ix *Index) docNumericValuesLocked(field string, id DocID) []float64 {
	if mv := ix.multiNums[field][id]; len(mv) > 0 {
		return mv
	}
	if v, ok := ix.numericValueLocked(field, id); ok {
		return []float64{v}
	}
	return nil
}

func sortBuckets(buckets []FacetBucket, order string) {
	switch order {
	case "count_asc":
		sort.Slice(buckets, func(i, j int) bool {
			if buckets[i].Count != buckets[j].Count {
				return buckets[i].Count < buckets[j].Count
			}
			return buckets[i].Value < buckets[j].Value
		})
	case "key_asc":
		sort.Slice(buckets, func(i, j int) bool { return buckets[i].Value < buckets[j].Value })
	case "key_desc":
		sort.Slice(buckets, func(i, j int) bool { return buckets[i].Value > buckets[j].Value })
	default: // count_desc
		sort.Slice(buckets, func(i, j int) bool {
			if buckets[i].Count != buckets[j].Count {
				return buckets[i].Count > buckets[j].Count
			}
			return buckets[i].Value < buckets[j].Value
		})
	}
}

// facetsWithOptionsLocked computes terms facets honoring per-field options,
// multi-value fields and typed numeric buckets. Caller holds read lock.
func (ix *Index) facetsWithOptionsLocked(bm *Bitmap, names []string, opts map[string]FacetOptions) map[string][]FacetBucket {
	if len(names) == 0 {
		return nil
	}
	out := map[string][]FacetBucket{}
	for _, field := range names {
		fo := opts[field]
		counts := map[string]int{}
		numeric := map[string]float64{}
		missing := 0
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			vals := ix.docStringValuesLocked(field, id)
			if len(vals) > 0 {
				seen := map[string]bool{}
				for _, v := range vals {
					if v == "" || seen[v] {
						continue
					}
					seen[v] = true
					counts[v]++
				}
				return true
			}
			nums := ix.docNumericValuesLocked(field, id)
			if len(nums) > 0 {
				seen := map[float64]bool{}
				for _, n := range nums {
					if seen[n] {
						continue
					}
					seen[n] = true
					key := strconv.FormatFloat(n, 'f', -1, 64)
					counts[key]++
					numeric[key] = n
				}
				return true
			}
			missing++
			return true
		})
		buckets := make([]FacetBucket, 0, len(counts))
		for v, c := range counts {
			if c < fo.MinDocCount {
				continue
			}
			b := FacetBucket{Value: v, Count: c}
			if n, ok := numeric[v]; ok {
				nn := n
				b.Numeric = &nn
			}
			buckets = append(buckets, b)
		}
		if fo.Missing && missing > 0 {
			buckets = append(buckets, FacetBucket{Value: "_missing", Count: missing})
		}
		sortBuckets(buckets, fo.Order)
		if fo.Size > 0 && len(buckets) > fo.Size {
			buckets = buckets[:fo.Size]
		}
		out[field] = buckets
	}
	return out
}

// Aggregate computes aggregations over documents matching q.
func (ix *Index) Aggregate(q Query, reqs []AggRequest) map[string]AggResult {
	if q == nil {
		q = MatchAll{}
	}
	bm := q.eval(ix)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.aggregateLocked(bm, reqs)
}

func (ix *Index) aggregateLocked(bm *Bitmap, reqs []AggRequest) map[string]AggResult {
	if len(reqs) == 0 {
		return nil
	}
	out := map[string]AggResult{}
	for _, req := range reqs {
		name := req.Name
		if name == "" {
			name = req.Field
		}
		out[name] = ix.aggregateOneLocked(bm, req)
	}
	return out
}

func (ix *Index) aggregateOneLocked(bm *Bitmap, req AggRequest) AggResult {
	switch req.Type {
	case "stats":
		st := &AggStats{Min: math.Inf(1), Max: math.Inf(-1)}
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				st.Count++
				st.Sum += n
				if n < st.Min {
					st.Min = n
				}
				if n > st.Max {
					st.Max = n
				}
			}
			return true
		})
		if st.Count == 0 {
			st.Min, st.Max = 0, 0
		} else {
			st.Avg = st.Sum / float64(st.Count)
		}
		return AggResult{Stats: st}
	case "cardinality":
		seen := map[string]bool{}
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			for _, v := range ix.docStringValuesLocked(req.Field, id) {
				seen[v] = true
			}
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				seen[strconv.FormatFloat(n, 'f', -1, 64)] = true
			}
			return true
		})
		return AggResult{Cardinality: len(seen)}
	case "range":
		buckets := make([]FacetBucket, len(req.Ranges))
		for i, r := range req.Ranges {
			key := r.Key
			if key == "" {
				from, to := "-inf", "+inf"
				if r.From != nil {
					from = strconv.FormatFloat(*r.From, 'f', -1, 64)
				}
				if r.To != nil {
					to = strconv.FormatFloat(*r.To, 'f', -1, 64)
				}
				key = from + "-" + to
			}
			buckets[i] = FacetBucket{Value: key}
		}
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			hit := map[int]bool{}
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				for i, r := range req.Ranges {
					if (r.From == nil || n >= *r.From) && (r.To == nil || n < *r.To) {
						hit[i] = true
					}
				}
			}
			for i := range hit {
				buckets[i].Count++
			}
			return true
		})
		return AggResult{Buckets: buckets}
	case "histogram", "date_histogram":
		interval := req.Interval
		if interval <= 0 {
			interval = 1
			if req.Type == "date_histogram" {
				interval = 86400
			}
		}
		counts := map[float64]int{}
		bm.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			seen := map[float64]bool{}
			for _, n := range ix.docNumericValuesLocked(req.Field, id) {
				bucket := math.Floor(n/interval) * interval
				if !seen[bucket] {
					seen[bucket] = true
					counts[bucket]++
				}
			}
			return true
		})
		keys := make([]float64, 0, len(counts))
		for k := range counts {
			keys = append(keys, k)
		}
		sort.Float64s(keys)
		buckets := make([]FacetBucket, 0, len(keys))
		for _, k := range keys {
			if counts[k] < req.MinDocCount {
				continue
			}
			kk := k
			value := strconv.FormatFloat(k, 'f', -1, 64)
			if req.Type == "date_histogram" {
				value = time.Unix(int64(k), 0).UTC().Format(time.RFC3339)
			}
			buckets = append(buckets, FacetBucket{Value: value, Count: counts[k], Numeric: &kk})
		}
		if req.Size > 0 && len(buckets) > req.Size {
			buckets = buckets[:req.Size]
		}
		return AggResult{Buckets: buckets}
	default: // terms
		facets := ix.facetsWithOptionsLocked(bm, []string{req.Field}, map[string]FacetOptions{
			req.Field: {Size: req.Size, MinDocCount: req.MinDocCount, Order: req.Order},
		})
		return AggResult{Buckets: facets[req.Field]}
	}
}
