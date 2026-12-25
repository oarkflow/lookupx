package lookupx

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Search path for extended features. It mirrors searchAdvanced semantics
// (facets/aggs over the query set, collapse, rescore, explain,
// highlight) while adding: BM25+custom scoring for the new query types,
// post_filter, extended aggregations, sort-key search_after cursors and
// point-in-time snapshots.

func hasNewAggTypes(reqs []AggRequest) bool {
	for _, r := range reqs {
		if isNewAggType(r.Type) {
			return true
		}
	}
	return false
}

// rewriteForScore maps a query tree to a scoring-equivalent tree the
// existing BM25 plan builder understands. Custom-scored types become
// MatchNone here and contribute via customScorers instead.
func (ix *Index) rewriteForScore(q Query) Query {
	switch v := q.(type) {
	case SpanTerm:
		terms := spanTermsOf(ix, v.Field, v.Value)
		clauses := make([]Query, len(terms))
		for i, t := range terms {
			clauses[i] = rawTerm{Field: v.Field, Value: t}
		}
		if len(clauses) == 1 {
			return boostWrap(clauses[0], v.Boost)
		}
		return boostWrap(Bool{Should: clauses}, v.Boost)
	case SpanNear:
		clauses := make([]Query, len(v.Clauses))
		for i, c := range v.Clauses {
			clauses[i] = ix.rewriteForScore(c)
		}
		return boostWrap(Bool{Should: clauses}, v.Boost)
	case SpanOr:
		clauses := make([]Query, len(v.Clauses))
		for i, c := range v.Clauses {
			clauses[i] = ix.rewriteForScore(c)
		}
		return boostWrap(Bool{Should: clauses}, v.Boost)
	case SpanNot:
		return boostWrap(ix.rewriteForScore(v.Include), v.Boost)
	case Intervals:
		var clauses []Query
		for _, t := range v.Rule.intervalsTerms(ix, v.Field) {
			clauses = append(clauses, rawTerm{Field: v.Field, Value: t})
		}
		return boostWrap(Bool{Should: clauses}, v.Boost)
	case TermsSet, RankFeature, SparseVector, Nested, HasChild, HasParent:
		return MatchNone{}
	case Bool:
		out := Bool{MinShouldMatch: v.MinShouldMatch, MinShouldMatchPercent: v.MinShouldMatchPercent}
		for _, c := range v.Must {
			out.Must = append(out.Must, ix.rewriteForScore(c))
		}
		for _, c := range v.Should {
			out.Should = append(out.Should, ix.rewriteForScore(c))
		}
		// Filter/MustNot contribute no score.
		return out
	case And:
		out := make(And, len(v))
		for i, c := range v {
			out[i] = ix.rewriteForScore(c)
		}
		return out
	case Or:
		out := make(Or, len(v))
		for i, c := range v {
			out[i] = ix.rewriteForScore(c)
		}
		return out
	case BoostQuery:
		return BoostQuery{Q: ix.rewriteForScore(v.Q), Boost: v.Boost}
	case ConstantScore:
		return v
	case DisMax:
		out := DisMax{TieBreaker: v.TieBreaker, Boost: v.Boost}
		for _, c := range v.Queries {
			out.Queries = append(out.Queries, ix.rewriteForScore(c))
		}
		return out
	case Boosting:
		return Boosting{
			Positive: ix.rewriteForScore(v.Positive), Negative: v.Negative,
			NegativeBoost: v.NegativeBoost,
		}
	case FunctionScore:
		v.Q = ix.rewriteForScore(v.Q)
		return v
	default:
		return q
	}
}

func boostWrap(q Query, boost float64) Query {
	if boost > 0 && boost != 1 {
		return BoostQuery{Q: q, Boost: boost}
	}
	return q
}

// customScorer contributes a non-BM25 score component for one doc.
type customScorer func(ix *Index, id DocID) float64

func (ix *Index) customScorers(q Query, boost float64) []customScorer {
	if boost == 0 {
		boost = 1
	}
	switch v := q.(type) {
	case TermsSet:
		want := map[string]bool{}
		for _, t := range v.Terms {
			want[t] = true
		}
		b := boost * boostOr1(v.Boost)
		return []customScorer{func(ix *Index, id DocID) float64 {
			return b * float64(v.matchedCount(ix, id, want))
		}}
	case RankFeature:
		b := boost * boostOr1(v.Boost)
		return []customScorer{func(ix *Index, id DocID) float64 {
			ix.mu.RLock()
			val, ok := ix.numericValueLocked(v.Field, id)
			ix.mu.RUnlock()
			if !ok {
				return 0
			}
			return b * v.featureScore(val)
		}}
	case SparseVector:
		b := boost * boostOr1(v.Boost)
		return []customScorer{func(ix *Index, id DocID) float64 {
			return b * v.docScore(ix, id)
		}}
	case Nested:
		b := boost * boostOr1(v.Boost)
		return []customScorer{func(ix *Index, id DocID) float64 {
			n := v.matchingObjects(ix, id)
			switch strings.ToLower(v.ScoreMode) {
			case "none":
				return 0
			case "avg":
				ix.mu.RLock()
				total := 0
				if int(id) < len(ix.docs) {
					total = len(nestedObjects(ix.docs[id], v.Path))
				}
				ix.mu.RUnlock()
				if total == 0 {
					return 0
				}
				return b * float64(n) / float64(total)
			default: // count / max (max == count here; no inner scores)
				return b * float64(n)
			}
		}}
	case HasChild:
		b := boost * boostOr1(v.Boost)
		counts := v.childCounts(ix)
		return []customScorer{func(ix *Index, id DocID) float64 {
			ix.mu.RLock()
			ext := ix.externalID(id)
			ix.mu.RUnlock()
			return b * float64(counts[ext])
		}}
	case HasParent:
		b := boost * boostOr1(v.Boost)
		return []customScorer{func(ix *Index, id DocID) float64 { return b }}
	case Bool:
		var out []customScorer
		for _, c := range v.Must {
			out = append(out, ix.customScorers(c, boost)...)
		}
		for _, c := range v.Should {
			out = append(out, ix.customScorers(c, boost)...)
		}
		return out
	case And:
		var out []customScorer
		for _, c := range v {
			out = append(out, ix.customScorers(c, boost)...)
		}
		return out
	case Or:
		var out []customScorer
		for _, c := range v {
			out = append(out, ix.customScorers(c, boost)...)
		}
		return out
	case BoostQuery:
		return ix.customScorers(v.Q, boost*boostOr1(v.Boost))
	case DisMax:
		var out []customScorer
		for _, c := range v.Queries {
			out = append(out, ix.customScorers(c, boost*boostOr1(v.Boost))...)
		}
		return out
	case Boosting:
		return ix.customScorers(v.Positive, boost)
	case FunctionScore:
		return ix.customScorers(v.Q, boost)
	}
	return nil
}

func boostOr1(b float64) float64 {
	if b > 0 {
		return b
	}
	return 1
}

// --- sort-key search_after cursor ---

// sortCursorValue is one sort key in a cursor. Exactly one of Num/Str
// is meaningful; Missing records absent values so pagination through
// missing-value regions is exact.
type sortCursorValue struct {
	Num     *float64 `json:"n,omitempty"`
	Str     *string  `json:"s,omitempty"`
	Missing bool     `json:"m,omitempty"`
}

type sortCursor struct {
	V      int               `json:"v"` // 2 = sort-key cursor
	Values []sortCursorValue `json:"values"`
	DocID  DocID             `json:"doc_id"`
}

func (c *sortCursor) encode() string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeSortCursor(s string) (*sortCursor, bool) {
	if s == "" {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, false
	}
	var c sortCursor
	if json.Unmarshal(raw, &c) != nil || c.V != 2 {
		return nil, false
	}
	return &c, true
}

func isSortCursor(s string) bool {
	_, ok := decodeSortCursor(s)
	return ok
}

// sortKeyOf extracts the cursor value for one sort field. Caller holds RLock.
func (ix *Index) sortKeyOf(sf SortField, id DocID, score float64) sortCursorValue {
	if sf.Field == "_score" {
		v := score
		return sortCursorValue{Num: &v}
	}
	opt := ix.cfg.Schema.Fields[sf.Field]
	if opt.Kind == FieldGeo {
		p, ok := ix.geoPointLocked(sf.Field, id)
		if !ok {
			return sortCursorValue{Missing: true}
		}
		v := haversineKm(sf.Lat, sf.Lon, p.lat, p.lon)
		return sortCursorValue{Num: &v}
	}
	if opt.Kind == FieldInt || opt.Kind == FieldFloat || opt.Kind == FieldTime {
		v, ok := ix.sortNumericValueLocked(sf, id)
		if !ok {
			return sortCursorValue{Missing: true}
		}
		return sortCursorValue{Num: &v}
	}
	v, ok := ix.sortStringValueLocked(sf, id)
	if !ok {
		return sortCursorValue{Missing: true}
	}
	return sortCursorValue{Str: &v}
}

// compareToCursor compares a doc against a cursor position under the
// request sort: -1 doc before cursor, 0 same position, +1 after.
// Caller holds RLock.
func (ix *Index) compareToCursor(id DocID, score float64, fields []SortField, c *sortCursor) int {
	for i, sf := range fields {
		if i >= len(c.Values) {
			break
		}
		mine := ix.sortKeyOf(sf, id, score)
		theirs := c.Values[i]
		if mine.Missing || theirs.Missing {
			if mine.Missing == theirs.Missing {
				continue
			}
			if missingLess(!mine.Missing, sf.Missing) {
				return -1
			}
			return 1
		}
		cmp := 0
		if mine.Num != nil && theirs.Num != nil {
			switch {
			case *mine.Num < *theirs.Num:
				cmp = -1
			case *mine.Num > *theirs.Num:
				cmp = 1
			}
		} else {
			ms, ts := "", ""
			if mine.Str != nil {
				ms = *mine.Str
			}
			if theirs.Str != nil {
				ts = *theirs.Str
			}
			cmp = strings.Compare(ms, ts)
		}
		if cmp != 0 {
			if sf.Desc {
				return -cmp
			}
			return cmp
		}
	}
	switch {
	case id < c.DocID:
		return -1
	case id > c.DocID:
		return 1
	}
	return 0
}

// --- point in time ---

// PointInTime is a frozen snapshot handle. The snapshot is a private
// copy of the live documents re-indexed at open time: searches see a
// consistent view regardless of later writes/deletes on the source.
// Cost: memory proportional to live docs; intended for pagination
// sessions, not long-lived analytics.
type PointInTime struct {
	ID        string
	ExpiresAt time.Time
	ix        *Index
	mu        sync.Mutex
	closed    bool
}

var pitRegistry = struct {
	sync.Mutex
	byID map[string]*PointInTime
	seq  uint64
}{byID: map[string]*PointInTime{}}

// OpenPointInTime freezes the current live view for keepAlive.
func (ix *Index) OpenPointInTime(keepAlive time.Duration) (*PointInTime, error) {
	if keepAlive <= 0 {
		keepAlive = time.Minute
	}
	cfg := ix.cfg
	cfg.WALPath = ""
	cfg.SnapshotPath = ""
	cfg.EnableWAL = false
	cfg.DisableSource = false
	frozen, err := New(cfg)
	if err != nil {
		return nil, err
	}
	ix.mu.RLock()
	type entry struct {
		id  string
		doc Document
	}
	var entries []entry
	ix.live.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if int(id) < len(ix.docs) && ix.docs[id] != nil {
			entries = append(entries, entry{ix.externalID(id), deepCopyDoc(ix.docs[id])})
		}
		return true
	})
	ix.mu.RUnlock()
	for _, e := range entries {
		if err := frozen.Upsert(e.id, e.doc); err != nil {
			frozen.Close()
			return nil, err
		}
	}
	pitRegistry.Lock()
	pitRegistry.seq++
	pit := &PointInTime{
		ID:        "pit-" + strconv.FormatUint(pitRegistry.seq, 10),
		ExpiresAt: time.Now().Add(keepAlive),
		ix:        frozen,
	}
	pitRegistry.byID[pit.ID] = pit
	pitRegistry.Unlock()
	return pit, nil
}

func deepCopyDoc(doc Document) Document {
	out := make(Document, len(doc))
	for k, v := range doc {
		out[k] = deepCopyValue(v)
	}
	return out
}

func deepCopyValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = deepCopyValue(e)
		}
		return out
	case Document:
		return deepCopyDoc(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = deepCopyValue(e)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(x))
		for i, e := range x {
			out[i] = deepCopyValue(e).(map[string]any)
		}
		return out
	case map[string]float64:
		out := make(map[string]float64, len(x))
		for k, e := range x {
			out[k] = e
		}
		return out
	default:
		return v
	}
}

// Search runs req against the frozen view.
func (p *PointInTime) Search(req SearchRequest) (Result, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return Result{}, fmt.Errorf("%w: point in time closed", ErrInvalidQuery)
	}
	if time.Now().After(p.ExpiresAt) {
		return Result{}, fmt.Errorf("%w: point in time expired", ErrInvalidQuery)
	}
	req.PointInTime = ""
	return p.ix.Search(req), nil
}

// Extend pushes the expiry out by keepAlive from now.
func (p *PointInTime) Extend(keepAlive time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ExpiresAt = time.Now().Add(keepAlive)
}

// Close releases the snapshot.
func (p *PointInTime) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	pitRegistry.Lock()
	delete(pitRegistry.byID, p.ID)
	pitRegistry.Unlock()
	p.ix.Close()
}

func lookupPIT(id string) *PointInTime {
	pitRegistry.Lock()
	defer pitRegistry.Unlock()
	return pitRegistry.byID[id]
}

// --- main search path ---

// SearchExtended is Search plus structured extended-aggregation results.
func (ix *Index) SearchExtended(req SearchRequest) (Result, map[string]AggResult2) {
	res := ix.Search(req)
	if len(req.Aggregations2) == 0 {
		return res, nil
	}
	// Recompute structured results over the query set (post_filter does
	// not affect aggregations).
	bm := req.Query.eval(ix)
	prepared := map[string]*Bitmap{}
	ix.prepareAggFilters(req.Aggregations2, "", prepared)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return res, ix.aggregate2Locked(bm, req.Aggregations2, "", prepared)
}

func (ix *Index) searchLimit(req SearchRequest, dst []Hit, start int64) Result {
	if req.PointInTime != "" {
		pit := lookupPIT(req.PointInTime)
		if pit == nil {
			return Result{Hits: dst[:0]}
		}
		res, err := pit.Search(req)
		if err != nil {
			return Result{Hits: dst[:0]}
		}
		return res
	}
	if req.Limit <= 0 {
		req.Limit = 20
	}
	if req.Query == nil {
		req.Query = MatchAll{}
	}
	bm := req.Query.eval(ix)
	plan := ix.buildScorePlan(ix.rewriteForScore(req.Query), 1)
	scorers := ix.customScorers(req.Query, 1)
	ranked := plan.hasScore() || len(scorers) > 0

	// Pre-evaluate agg filters before taking the read lock.
	prepared := map[string]*Bitmap{}
	ix.prepareAggFilters(req.Aggregations2, "", prepared)
	var postBM *Bitmap
	if req.PostFilter != nil {
		postBM = req.PostFilter.eval(ix)
	}

	ix.mu.RLock()
	n := float64(ix.countLiveLocked(ix.live))
	rp := ix.resolvePlan(plan, n)
	facets := ix.facetsWithOptionsLocked(bm, req.Facets, req.FacetOptions)
	aggs := map[string]AggResult{}
	for _, areq := range req.Aggregations {
		name := areq.Name
		if name == "" {
			name = areq.Field
		}
		if res, handled := ix.aggregateLegacyNewLocked(bm, areq); handled {
			aggs[name] = res
		} else {
			aggs[name] = ix.aggregateOneLocked(bm, areq)
		}
	}
	var aggs2 map[string]AggResult2
	if len(req.Aggregations2) > 0 {
		aggs2 = ix.aggregate2Locked(bm, req.Aggregations2, "", prepared)
		for name, res2 := range aggs2 {
			flattenAgg2(name, res2, aggs)
		}
	}
	if len(aggs) == 0 {
		aggs = nil
	}

	hitBM := bm
	if postBM != nil {
		hitBM = bm.And(postBM)
	}

	// Score every hit candidate (custom scorers need per-doc eval;
	// candidate sets here are the filtered match set).
	var all []scoredDoc
	hitBM.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		score := 1.0
		if ranked {
			score = 0
			if plan.hasScore() {
				score += rp.score(ix, id)
			}
		}
		all = append(all, scoredDoc{id: id, score: score})
		return true
	})
	ix.mu.RUnlock()

	if len(scorers) > 0 {
		for i := range all {
			for _, sc := range scorers {
				all[i].score += sc(ix, all[i].id)
			}
		}
	}
	total := len(all)

	ix.mu.RLock()
	defer ix.mu.RUnlock()

	// Ordering: explicit sort, else score desc, else docID.
	scoreSort := false
	for _, sf := range req.Sort {
		if sf.Field == "_score" {
			scoreSort = true
		}
	}
	switch {
	case len(req.Sort) > 0:
		ix.sortScoredLocked(all, req.Sort, rp)
	case ranked:
		sort.Slice(all, func(i, j int) bool { return globalRankBetter(all[i], all[j]) })
	default:
		sort.Slice(all, func(i, j int) bool { return all[i].id < all[j].id })
	}
	_ = scoreSort

	// Collapse.
	collapsedTotal := 0
	if req.CollapseField != "" {
		seen := map[string]bool{}
		var kept []scoredDoc
		for _, sd := range all {
			key := ""
			if vals := ix.docStringValuesLocked(req.CollapseField, sd.id); len(vals) > 0 {
				key = vals[0]
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			kept = append(kept, sd)
		}
		all = kept
		collapsedTotal = len(all)
		total = collapsedTotal
	}

	// Rescore window.
	if req.RescoreQuery != nil && len(all) > 0 {
		window := req.RescoreWindow
		if window <= 0 || window > len(all) {
			window = len(all)
		}
		rescorePlan := ix.resolvePlan(ix.buildScorePlan(ix.rewriteForScore(req.RescoreQuery), 1), n)
		for i := 0; i < window; i++ {
			all[i].score += rescorePlan.score(ix, all[i].id)
		}
		sort.Slice(all[:window], func(i, j int) bool { return globalRankBetter(all[i], all[j]) })
	}

	// Pagination: sort cursor, score cursor, or offset.
	from := req.Offset
	if from < 0 {
		from = 0
	}
	if cursor, ok := decodeSortCursor(req.SearchAfter); ok && len(req.Sort) > 0 {
		from = 0
		for from < len(all) && ix.compareToCursor(all[from].id, all[from].score, req.Sort, cursor) <= 0 {
			from++
		}
	} else if after, err := decodeSearchAfter(req.SearchAfter); err == nil && after != nil {
		from = 0
		for from < len(all) && !after.before(all[from].score, all[from].id) {
			from++
		}
	}
	if from > len(all) {
		from = len(all)
	}
	to := from + req.Limit
	if to > len(all) {
		to = len(all)
	}
	hits := dst[:0]
	for _, sd := range all[from:to] {
		h := Hit{ID: ix.externalID(sd.id), DocID: sd.id, Score: sd.score}
		if req.WithDocs {
			h.Doc = ix.projectLocked(sd.id, req.Projection)
		}
		if req.Explain {
			h.Explanation = rp.explain(ix, sd.id)
		}
		hits = append(hits, h)
	}
	if req.Highlight != nil {
		ix.applyHighlightsLocked(hits, req.Highlight, rp.highlightTerms())
	}
	res := Result{
		Total: total, Hits: hits, Facets: facets, Aggregations: aggs, Aggregations2: aggs2,
		CollapsedTotal: collapsedTotal, Took: ix.elapsed(start),
	}
	if len(hits) > 0 {
		last := all[to-1]
		if len(req.Sort) > 0 {
			cursor := &sortCursor{V: 2, DocID: last.id}
			for _, sf := range req.Sort {
				cursor.Values = append(cursor.Values, ix.sortKeyOf(sf, last.id, last.score))
			}
			res.NextSearchAfter = cursor.encode()
		} else if ranked || req.SearchAfter != "" {
			res.NextSearchAfter = (&searchAfterCursor{Score: last.Score(), DocID: last.id}).encode()
		}
	}
	return res
}

// Score helper to keep cursor code readable.
func (sd scoredDoc) Score() float64 { return sd.score }

// flattenAgg2 merges structured results into the legacy map: buckets
// pass through, percentiles/significant become buckets, filter/global
// doc_count becomes a bucket, sub-aggs flatten as name.sub.
func flattenAgg2(name string, res AggResult2, out map[string]AggResult) {
	legacy := AggResult{Buckets: res.Buckets, Stats: res.Stats, Cardinality: res.Cardinality}
	if len(res.Percentiles) > 0 {
		keys := make([]float64, 0, len(res.Percentiles))
		for k := range res.Percentiles {
			f, _ := strconv.ParseFloat(k, 64)
			keys = append(keys, f)
		}
		sort.Float64s(keys)
		for _, p := range keys {
			v := res.Percentiles[strconv.FormatFloat(p, 'f', -1, 64)]
			legacy.Buckets = append(legacy.Buckets, FacetBucket{
				Value: strconv.FormatFloat(p, 'f', -1, 64), Numeric: &v,
			})
		}
	}
	for _, s := range res.Significant {
		score := s.Score
		legacy.Buckets = append(legacy.Buckets, FacetBucket{
			Value: s.Value, Count: s.Count, Numeric: &score,
		})
	}
	if len(legacy.Buckets) == 0 && legacy.Stats == nil {
		legacy.Buckets = []FacetBucket{{Value: "_doc_count", Count: res.DocCount}}
	}
	out[name] = legacy
	for subName, sub := range res.Sub {
		flattenAgg2(name+"."+subName, sub, out)
	}
}
