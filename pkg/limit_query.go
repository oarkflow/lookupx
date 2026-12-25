package lookupx

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// This file implements the query types that were previously listed as
// missing: span, intervals, terms-set, rank-feature, sparse-vector,
// nested and parent-child (has_child / has_parent). All are embedded-API
// queries: they implement eval() and are scored by the search path in
// limit_query_search.go (BM25 over their constituent terms plus a custom
// component where the query type defines one).
//
// HTTP wire names (for the HTTP layer to expose):
//   span_term, span_near, span_or, span_not, intervals, terms_set,
//   rank_feature, sparse_vector, nested, has_child, has_parent.
// Suggested JSON shapes are documented on each type below.

// ---------------------------------------------------------------------------
// Span queries
// ---------------------------------------------------------------------------

// spanInterval is a token interval [start, end] inclusive.
type spanInterval struct{ start, end int }

// SpanQuery is implemented by span clause types. All clauses in one span
// query must target the same field.
type SpanQuery interface {
	Query
	spanField() string
	// spanIntervals returns matching intervals per doc. Caller does NOT
	// hold ix.mu; implementations lock internally.
	spanIntervals(ix *Index) map[DocID][]spanInterval
}

// SpanTerm matches occurrences of a single analyzed term.
// JSON: {"span_term":{"field":"body","value":"quick","boost":1}}
type SpanTerm struct {
	Field string
	Value string
	Boost float64
}

func (q SpanTerm) spanField() string { return q.Field }
func (q SpanTerm) eval(ix *Index) *Bitmap {
	return spanBitmap(q.spanIntervals(ix))
}
func (q SpanTerm) spanIntervals(ix *Index) map[DocID][]spanInterval {
	terms := spanTermsOf(ix, q.Field, q.Value)
	if len(terms) == 0 {
		return nil
	}
	if len(terms) == 1 {
		return ix.termPositions(q.Field, terms[0])
	}
	// Multi-token value (e.g. hyphenated): treat as ordered near, slop 0.
	clauses := make([]SpanQuery, len(terms))
	for i, t := range terms {
		clauses[i] = SpanTerm{Field: q.Field, Value: t}
	}
	return SpanNear{Clauses: clauses, Slop: 0, InOrder: true}.spanIntervals(ix)
}

// SpanNear matches clauses occurring within Slop token positions of each
// other. Slop counts the total number of intervening token positions
// beyond the clauses' own spans (Lucene semantics). InOrder requires
// clauses to appear in the given order.
// JSON: {"span_near":{"clauses":[...],"slop":2,"in_order":true}}
type SpanNear struct {
	Clauses []SpanQuery
	Slop    int
	InOrder bool
	Boost   float64
}

func (q SpanNear) spanField() string {
	if len(q.Clauses) > 0 {
		return q.Clauses[0].spanField()
	}
	return ""
}
func (q SpanNear) eval(ix *Index) *Bitmap { return spanBitmap(q.spanIntervals(ix)) }
func (q SpanNear) spanIntervals(ix *Index) map[DocID][]spanInterval {
	if len(q.Clauses) == 0 {
		return nil
	}
	perClause := make([]map[DocID][]spanInterval, len(q.Clauses))
	for i, c := range q.Clauses {
		perClause[i] = c.spanIntervals(ix)
		if len(perClause[i]) == 0 {
			return nil
		}
	}
	out := map[DocID][]spanInterval{}
	for id, first := range perClause[0] {
		lists := make([][]spanInterval, len(q.Clauses))
		lists[0] = first
		ok := true
		for i := 1; i < len(q.Clauses); i++ {
			l, present := perClause[i][id]
			if !present {
				ok = false
				break
			}
			lists[i] = l
		}
		if !ok {
			continue
		}
		if ivs := nearIntervals(lists, q.Slop, q.InOrder); len(ivs) > 0 {
			out[id] = ivs
		}
	}
	return out
}

// nearIntervals finds combinations of one interval per clause whose total
// span width minus clause widths (i.e. intervening positions) <= slop.
func nearIntervals(lists [][]spanInterval, slop int, inOrder bool) []spanInterval {
	var out []spanInterval
	seen := map[spanInterval]bool{}
	chosen := make([]spanInterval, len(lists))
	var rec func(i int)
	rec = func(i int) {
		if len(out) >= 64 { // bound work per doc
			return
		}
		if i == len(lists) {
			start, end, width := chosen[0].start, chosen[0].end, 0
			for _, iv := range chosen {
				if iv.start < start {
					start = iv.start
				}
				if iv.end > end {
					end = iv.end
				}
				width += iv.end - iv.start + 1
			}
			gaps := (end - start + 1) - width
			if gaps < 0 {
				gaps = 0 // overlapping clauses
			}
			if gaps <= slop {
				iv := spanInterval{start, end}
				if !seen[iv] {
					seen[iv] = true
					out = append(out, iv)
				}
			}
			return
		}
		for _, iv := range lists[i] {
			if inOrder && i > 0 && iv.start <= chosen[i-1].end {
				continue
			}
			// Prune: even alone, distance from already-chosen span.
			if i > 0 {
				lo, hi := chosen[0].start, chosen[0].end
				for _, c := range chosen[1:i] {
					if c.start < lo {
						lo = c.start
					}
					if c.end > hi {
						hi = c.end
					}
				}
				if iv.start > hi+slop+1 || iv.end < lo-slop-1 {
					continue
				}
			}
			chosen[i] = iv
			rec(i + 1)
		}
	}
	rec(0)
	sort.Slice(out, func(i, j int) bool {
		if out[i].start != out[j].start {
			return out[i].start < out[j].start
		}
		return out[i].end < out[j].end
	})
	return out
}

// SpanOr matches any of its clauses.
// JSON: {"span_or":{"clauses":[...]}}
type SpanOr struct {
	Clauses []SpanQuery
	Boost   float64
}

func (q SpanOr) spanField() string {
	if len(q.Clauses) > 0 {
		return q.Clauses[0].spanField()
	}
	return ""
}
func (q SpanOr) eval(ix *Index) *Bitmap { return spanBitmap(q.spanIntervals(ix)) }
func (q SpanOr) spanIntervals(ix *Index) map[DocID][]spanInterval {
	out := map[DocID][]spanInterval{}
	for _, c := range q.Clauses {
		for id, ivs := range c.spanIntervals(ix) {
			out[id] = append(out[id], ivs...)
		}
	}
	return out
}

// SpanNot matches Include intervals that do not overlap an Exclude
// interval extended by Pre positions before and Post positions after.
// JSON: {"span_not":{"include":{...},"exclude":{...},"pre":0,"post":0}}
type SpanNot struct {
	Include SpanQuery
	Exclude SpanQuery
	Pre     int
	Post    int
	Boost   float64
}

func (q SpanNot) spanField() string {
	if q.Include != nil {
		return q.Include.spanField()
	}
	return ""
}
func (q SpanNot) eval(ix *Index) *Bitmap { return spanBitmap(q.spanIntervals(ix)) }
func (q SpanNot) spanIntervals(ix *Index) map[DocID][]spanInterval {
	if q.Include == nil {
		return nil
	}
	inc := q.Include.spanIntervals(ix)
	if q.Exclude == nil {
		return inc
	}
	exc := q.Exclude.spanIntervals(ix)
	out := map[DocID][]spanInterval{}
	for id, ivs := range inc {
		ex := exc[id]
		var kept []spanInterval
		for _, iv := range ivs {
			blocked := false
			for _, e := range ex {
				if e.start-q.Pre <= iv.end && e.end+q.Post >= iv.start {
					blocked = true
					break
				}
			}
			if !blocked {
				kept = append(kept, iv)
			}
		}
		if len(kept) > 0 {
			out[id] = kept
		}
	}
	return out
}

func spanBitmap(m map[DocID][]spanInterval) *Bitmap {
	bm := NewBitmap()
	for id := range m {
		bm.Add(id)
	}
	return bm
}

// spanTermsOf analyzes a span term value into index terms.
func spanTermsOf(ix *Index, field, value string) []string {
	opt, ok := ix.cfg.Schema.Fields[field]
	if !ok {
		return nil
	}
	if opt.Kind != FieldText && !opt.Indexed {
		v := normalizeStringByKind(ix.specialOf(field), value, opt.Lowercase)
		if v == "" {
			return nil
		}
		return []string{v}
	}
	groups := ix.matchGroups(field, value)
	terms := make([]string, 0, len(groups))
	for _, g := range groups {
		if len(g) > 0 {
			terms = append(terms, g[0]) // first synonym; span is positional
		}
	}
	return terms
}

// termPositions returns occurrence intervals for one index term, using
// stored positions when present and falling back to analyzing stored text
// (fields without Phrase:true store no positions).
func (ix *Index) termPositions(field, term string) map[DocID][]spanInterval {
	ix.mu.RLock()
	fi := ix.fields[field]
	opt := ix.cfg.Schema.Fields[field]
	var pos map[DocID][]uint32
	var single *singlePosition
	if fi != nil {
		pos = fi.positions[term]
		single = fi.singles[term]
	}
	if len(pos) > 0 || single != nil {
		n := len(pos)
		if single != nil {
			n += single.docs.Count()
		}
		out := make(map[DocID][]spanInterval, n)
		if single != nil {
			p := int(single.offset[0])
			single.docs.Each(func(id DocID) bool {
				if !ix.isDeletedOrExpiredLocked(id) {
					out[id] = []spanInterval{{p, p}}
				}
				return true
			})
		}
		for id, ps := range pos {
			if ix.isDeletedOrExpiredLocked(id) {
				continue
			}
			ivs := make([]spanInterval, len(ps))
			for i, p := range ps {
				ivs[i] = spanInterval{int(p), int(p)}
			}
			out[id] = ivs
		}
		ix.mu.RUnlock()
		return out
	}
	ix.mu.RUnlock()
	// Text fallback over candidate docs from the posting list.
	candidates := ix.termBitmap(field, term)
	out := map[DocID][]spanInterval{}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	candidates.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		text, ok := ix.docTextLocked(field, id)
		if !ok {
			return true
		}
		for _, tok := range analyzeTokens(opt, text, false) {
			if tok.Term == term {
				out[id] = append(out[id], spanInterval{tok.Position, tok.Position})
			}
		}
		return true
	})
	return out
}

// ---------------------------------------------------------------------------
// Intervals query
// ---------------------------------------------------------------------------

// IntervalsRule is one node of an intervals rule tree.
type IntervalsRule interface {
	intervals(ix *Index, field string) map[DocID][]spanInterval
	intervalsTerms(ix *Index, field string) []string
}

// IntervalsMatch matches the analyzed terms of Query as a sequence.
// MaxGaps < 0 means unlimited; Ordered requires query term order.
// JSON: {"match":{"query":"quick fox","max_gaps":2,"ordered":true}}
type IntervalsMatch struct {
	Query   string
	MaxGaps int // -1 = unlimited (use IntervalsMatchUnlimited)
	Ordered bool
}

// IntervalsMatchUnlimited is the MaxGaps sentinel for no gap limit.
const IntervalsMatchUnlimited = -1

func (r IntervalsMatch) intervalsTerms(ix *Index, field string) []string {
	return spanTermsOf(ix, field, r.Query)
}
func (r IntervalsMatch) intervals(ix *Index, field string) map[DocID][]spanInterval {
	terms := r.intervalsTerms(ix, field)
	if len(terms) == 0 {
		return nil
	}
	if len(terms) == 1 {
		return ix.termPositions(field, terms[0])
	}
	clauses := make([]SpanQuery, len(terms))
	for i, t := range terms {
		clauses[i] = SpanTerm{Field: field, Value: t}
	}
	slop := r.MaxGaps
	if slop < 0 {
		slop = 1 << 30
	}
	return SpanNear{Clauses: clauses, Slop: slop, InOrder: r.Ordered}.spanIntervals(ix)
}

// IntervalsAllOf requires every sub-rule to match within MaxGaps
// intervening positions (MaxGaps < 0 = unlimited), optionally ordered.
// JSON: {"all_of":{"intervals":[...],"max_gaps":5,"ordered":false}}
type IntervalsAllOf struct {
	Rules   []IntervalsRule
	MaxGaps int
	Ordered bool
}

func (r IntervalsAllOf) intervalsTerms(ix *Index, field string) []string {
	var out []string
	for _, sub := range r.Rules {
		out = append(out, sub.intervalsTerms(ix, field)...)
	}
	return out
}
func (r IntervalsAllOf) intervals(ix *Index, field string) map[DocID][]spanInterval {
	if len(r.Rules) == 0 {
		return nil
	}
	perRule := make([]map[DocID][]spanInterval, len(r.Rules))
	for i, sub := range r.Rules {
		perRule[i] = sub.intervals(ix, field)
		if len(perRule[i]) == 0 {
			return nil
		}
	}
	slop := r.MaxGaps
	if slop < 0 {
		slop = 1 << 30
	}
	out := map[DocID][]spanInterval{}
	for id, first := range perRule[0] {
		lists := make([][]spanInterval, len(r.Rules))
		lists[0] = first
		ok := true
		for i := 1; i < len(r.Rules); i++ {
			l, present := perRule[i][id]
			if !present {
				ok = false
				break
			}
			lists[i] = l
		}
		if !ok {
			continue
		}
		if ivs := nearIntervals(lists, slop, r.Ordered); len(ivs) > 0 {
			out[id] = ivs
		}
	}
	return out
}

// IntervalsAnyOf matches when any sub-rule matches.
// JSON: {"any_of":{"intervals":[...]}}
type IntervalsAnyOf struct {
	Rules []IntervalsRule
}

func (r IntervalsAnyOf) intervalsTerms(ix *Index, field string) []string {
	var out []string
	for _, sub := range r.Rules {
		out = append(out, sub.intervalsTerms(ix, field)...)
	}
	return out
}
func (r IntervalsAnyOf) intervals(ix *Index, field string) map[DocID][]spanInterval {
	out := map[DocID][]spanInterval{}
	for _, sub := range r.Rules {
		for id, ivs := range sub.intervals(ix, field) {
			out[id] = append(out[id], ivs...)
		}
	}
	return out
}

// Intervals is the intervals query (Elasticsearch-style). Supported rule
// subset: match, all_of, any_of with max_gaps/ordered. Not supported:
// prefix/wildcard/fuzzy/regexp sub-rules and script filters.
// JSON: {"intervals":{"body":{"all_of":{...}}}}
type Intervals struct {
	Field string
	Rule  IntervalsRule
	Boost float64
}

func (q Intervals) eval(ix *Index) *Bitmap {
	if q.Rule == nil {
		return NewBitmap()
	}
	return spanBitmap(q.Rule.intervals(ix, q.Field))
}

// ---------------------------------------------------------------------------
// Terms-set query
// ---------------------------------------------------------------------------

// TermsSet matches documents containing at least a threshold number of
// the given terms in a (typically multi-value keyword) field. The
// threshold is MinimumShouldMatch, or read per-document from the numeric
// field MinimumShouldMatchField when set (Elasticsearch terms_set).
// Score contribution is the matched-term count.
// JSON: {"terms_set":{"tags":{"terms":["a","b"],"minimum_should_match_field":"required"}}}
type TermsSet struct {
	Field                   string
	Terms                   []string
	MinimumShouldMatch      int
	MinimumShouldMatchField string
	Boost                   float64
}

func (q TermsSet) matchedCount(ix *Index, id DocID, want map[string]bool) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	seen := map[string]bool{}
	for _, v := range ix.docStringValuesLocked(q.Field, id) {
		if want[v] {
			seen[v] = true
		}
	}
	return len(seen)
}

func (q TermsSet) threshold(ix *Index, id DocID) int {
	if q.MinimumShouldMatchField != "" {
		ix.mu.RLock()
		v, ok := ix.numericValueLocked(q.MinimumShouldMatchField, id)
		ix.mu.RUnlock()
		if ok {
			return int(v)
		}
		return len(q.Terms) + 1 // field absent: never matches (ES behaviour)
	}
	if q.MinimumShouldMatch > 0 {
		return q.MinimumShouldMatch
	}
	return 1
}

func (q TermsSet) eval(ix *Index) *Bitmap {
	want := map[string]bool{}
	for _, t := range q.Terms {
		want[t] = true
	}
	candidates := NewBitmap()
	for _, t := range q.Terms {
		candidates.OrInPlace(ix.termBitmap(q.Field, t))
	}
	out := NewBitmap()
	candidates.Each(func(id DocID) bool {
		if q.matchedCount(ix, id, want) >= q.threshold(ix, id) {
			out.Add(id)
		}
		return true
	})
	return out
}

// ---------------------------------------------------------------------------
// Rank-feature query
// ---------------------------------------------------------------------------

// RankFeature scores documents by a numeric field through a saturation /
// log / sigmoid function (Elasticsearch rank_feature). It matches every
// document where the field is present. Function: "saturation" (default,
// score = v/(v+Pivot)), "log" (score = log(ScalingFactor+v), requires
// v >= 0), "sigmoid" (score = v^Exp/(v^Exp+Pivot^Exp)).
// JSON: {"rank_feature":{"field":"pagerank","saturation":{"pivot":8}}}
type RankFeature struct {
	Field         string
	Function      string // saturation | log | sigmoid
	Pivot         float64
	ScalingFactor float64
	Exp           float64
	Boost         float64
}

func (q RankFeature) featureScore(v float64) float64 {
	switch strings.ToLower(q.Function) {
	case "log":
		sf := q.ScalingFactor
		if sf <= 0 {
			sf = 1
		}
		if v < 0 {
			return 0
		}
		return math.Log(sf + v)
	case "sigmoid":
		pivot := q.Pivot
		if pivot <= 0 {
			pivot = 1
		}
		exp := q.Exp
		if exp <= 0 {
			exp = 1
		}
		if v <= 0 {
			return 0
		}
		ve := math.Pow(v, exp)
		return ve / (ve + math.Pow(pivot, exp))
	default: // saturation
		pivot := q.Pivot
		if pivot <= 0 {
			pivot = 1
		}
		if v <= 0 {
			return 0
		}
		return v / (v + pivot)
	}
}

func (q RankFeature) eval(ix *Index) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	out := NewBitmap()
	ix.live.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if _, ok := ix.numericValueLocked(q.Field, id); ok {
			out.Add(id)
		}
		return true
	})
	return out
}

// ---------------------------------------------------------------------------
// Sparse vector query
// ---------------------------------------------------------------------------

// SparseVector scores by sparse dot product. Two storage models:
//   - Field holds map[string]float64 in the stored document: exact dot
//     product over shared dimensions.
//   - Field is a text field: sum over query terms of weight * tfNorm
//     (term-weight sparse retrieval over the inverted index).
//
// Documents scoring <= MinScore (default 0) do not match. Exact scan —
// no ANN pruning; candidate generation uses postings for text fields.
// JSON: {"sparse_vector":{"field":"embedding","query_vector":{"a":1.2}}}
type SparseVector struct {
	Field    string
	Vector   map[string]float64
	MinScore float64
	Boost    float64
}

func (q SparseVector) docScore(ix *Index, id DocID) float64 {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return q.docScoreLocked(ix, id)
}

func (q SparseVector) docScoreLocked(ix *Index, id DocID) float64 {
	if int(id) < len(ix.docs) && ix.docs[id] != nil {
		if raw, ok := ix.docs[id][q.Field]; ok {
			if m, ok := sparseMap(raw); ok {
				sum := 0.0
				for dim, w := range q.Vector {
					sum += w * m[dim]
				}
				return sum
			}
		}
	}
	// Text-field model: weight * tf/(tf+1) saturation per term.
	fi := ix.fields[q.Field]
	if fi == nil {
		return 0
	}
	sum := 0.0
	for term, w := range q.Vector {
		tf := 0.0
		if ps := fi.positions[term][id]; len(ps) > 0 {
			tf = float64(len(ps))
		} else if v := fi.extraTF[term][id]; v > 0 {
			tf = float64(v)
		} else if bm := fi.terms[term]; bm != nil && bm.Has(id) {
			tf = 1
		} else if fi.termOne[term] == id {
			tf = 1
		}
		if tf > 0 {
			sum += w * tf / (tf + 1)
		}
	}
	return sum
}

func sparseMap(raw any) (map[string]float64, bool) {
	switch m := raw.(type) {
	case map[string]float64:
		return m, true
	case map[string]any:
		out := make(map[string]float64, len(m))
		for k, v := range m {
			f, ok := toFloatScalar(v)
			if !ok {
				return nil, false
			}
			out[k] = f
		}
		return out, true
	}
	return nil, false
}

func (q SparseVector) eval(ix *Index) *Bitmap {
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	ix.live.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if q.docScoreLocked(ix, id) > q.MinScore {
			out.Add(id)
		}
		return true
	})
	return out
}

// ---------------------------------------------------------------------------
// Nested query
// ---------------------------------------------------------------------------

// Nested matches documents where at least one object in the array at
// Path satisfies Query with all clauses bound to the SAME object —
// unlike flattened dot-path fields, where clauses can match across
// different objects. Inner query field names are relative to the object
// (e.g. Path "comments", Query Term{Field:"author"}), or fully
// qualified ("comments.author"); both are accepted.
//
// Model limits (honest): evaluation scans stored documents (source must
// be retained — DisableSource indexes cannot answer nested queries);
// inner queries support Term/Terms/Prefix/Range/Exists/Match/Bool/And/
// Or/Not; scoring is the count of matching objects (no inner BM25, no
// inner_hits). Objects must be stored as []any of map[string]any (JSON
// shape) or []Document / []map[string]any.
// JSON: {"nested":{"path":"comments","query":{...},"score_mode":"avg"}}
type Nested struct {
	Path      string
	Query     Query
	ScoreMode string // count (default) | avg | max | none — avg/max use object count normalized; see score
	Boost     float64
}

func nestedObjects(doc Document, path string) []map[string]any {
	if doc == nil {
		return nil
	}
	raw, ok := doc[path]
	if !ok {
		// dotted path traversal
		cur := any(doc)
		for _, part := range strings.Split(path, ".") {
			m, ok := asStringMap(cur)
			if !ok {
				return nil
			}
			cur, ok = m[part]
			if !ok {
				return nil
			}
		}
		raw = cur
	}
	switch arr := raw.(type) {
	case []any:
		out := make([]map[string]any, 0, len(arr))
		for _, e := range arr {
			if m, ok := asStringMap(e); ok {
				out = append(out, m)
			}
		}
		return out
	case []map[string]any:
		return arr
	case []Document:
		out := make([]map[string]any, len(arr))
		for i, d := range arr {
			out[i] = d
		}
		return out
	default:
		if m, ok := asStringMap(raw); ok {
			return []map[string]any{m}
		}
	}
	return nil
}

func asStringMap(v any) (map[string]any, bool) {
	switch m := v.(type) {
	case map[string]any:
		return m, true
	case Document:
		return m, true
	}
	return nil, false
}

// docFieldValue resolves a possibly path-qualified field inside an object.
func docFieldValue(obj map[string]any, path, field string) (any, bool) {
	if strings.HasPrefix(field, path+".") {
		field = strings.TrimPrefix(field, path+".")
	}
	cur := any(obj)
	for _, part := range strings.Split(field, ".") {
		m, ok := asStringMap(cur)
		if !ok {
			return nil, false
		}
		cur, ok = m[part]
		if !ok {
			return nil, false
		}
	}
	return cur, cur != nil
}

// matchObjectQuery evaluates a query against one nested object.
func (ix *Index) matchObjectQuery(path string, obj map[string]any, q Query) bool {
	switch v := q.(type) {
	case MatchAll:
		return true
	case MatchNone:
		return false
	case Term:
		raw, ok := docFieldValue(obj, path, v.Field)
		if !ok {
			return false
		}
		for _, s := range valuesInto(raw, nil) {
			if strings.EqualFold(s, v.Value) {
				return true
			}
		}
		return false
	case rawTerm:
		return ix.matchObjectQuery(path, obj, Term{Field: v.Field, Value: v.Value})
	case Terms:
		for _, t := range v.Values {
			if ix.matchObjectQuery(path, obj, Term{Field: v.Field, Value: t}) {
				return true
			}
		}
		return false
	case Prefix:
		raw, ok := docFieldValue(obj, path, v.Field)
		if !ok {
			return false
		}
		for _, s := range valuesInto(raw, nil) {
			if strings.HasPrefix(strings.ToLower(s), strings.ToLower(v.Value)) {
				return true
			}
		}
		return false
	case Exists:
		_, ok := docFieldValue(obj, path, v.Field)
		return ok
	case Missing:
		_, ok := docFieldValue(obj, path, v.Field)
		return !ok
	case Range:
		raw, ok := docFieldValue(obj, path, v.Field)
		if !ok {
			return false
		}
		f, ok := toFloatScalar(raw)
		if !ok {
			return false
		}
		if v.GTE != nil {
			b, _ := toFloatScalar(v.GTE)
			if f < b {
				return false
			}
		}
		if v.GT != nil {
			b, _ := toFloatScalar(v.GT)
			if f <= b {
				return false
			}
		}
		if v.LTE != nil {
			b, _ := toFloatScalar(v.LTE)
			if f > b {
				return false
			}
		}
		if v.LT != nil {
			b, _ := toFloatScalar(v.LT)
			if f >= b {
				return false
			}
		}
		return true
	case Match:
		raw, ok := docFieldValue(obj, path, v.Field)
		if !ok {
			return false
		}
		text := strings.ToLower(valueString(raw))
		terms := strings.Fields(strings.ToLower(v.Text))
		if strings.EqualFold(v.Operator, "and") {
			for _, t := range terms {
				if !strings.Contains(text, t) {
					return false
				}
			}
			return len(terms) > 0
		}
		for _, t := range terms {
			if strings.Contains(text, t) {
				return true
			}
		}
		return false
	case Bool:
		for _, c := range v.Must {
			if !ix.matchObjectQuery(path, obj, c) {
				return false
			}
		}
		for _, c := range v.Filter {
			if !ix.matchObjectQuery(path, obj, c) {
				return false
			}
		}
		for _, c := range v.MustNot {
			if ix.matchObjectQuery(path, obj, c) {
				return false
			}
		}
		if len(v.Should) > 0 {
			matched := 0
			for _, c := range v.Should {
				if ix.matchObjectQuery(path, obj, c) {
					matched++
				}
			}
			msm := v.minShouldMatch()
			if matched < msm {
				return false
			}
		}
		return true
	case And:
		for _, c := range v {
			if !ix.matchObjectQuery(path, obj, c) {
				return false
			}
		}
		return true
	case Or:
		for _, c := range v {
			if ix.matchObjectQuery(path, obj, c) {
				return true
			}
		}
		return false
	case Not:
		return !ix.matchObjectQuery(path, obj, v.Q)
	case BoostQuery:
		return ix.matchObjectQuery(path, obj, v.Q)
	case ConstantScore:
		return ix.matchObjectQuery(path, obj, v.Q)
	}
	return false
}

func (q Nested) matchingObjects(ix *Index, id DocID) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if int(id) >= len(ix.docs) {
		return 0
	}
	n := 0
	for _, obj := range nestedObjects(ix.docs[id], q.Path) {
		if q.Query == nil || ix.matchObjectQuery(q.Path, obj, q.Query) {
			n++
		}
	}
	return n
}

func (q Nested) eval(ix *Index) *Bitmap {
	out := NewBitmap()
	ix.mu.RLock()
	ids := make([]DocID, 0, ix.live.Count())
	ix.live.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			ids = append(ids, id)
		}
		return true
	})
	ix.mu.RUnlock()
	for _, id := range ids {
		if q.matchingObjects(ix, id) > 0 {
			out.Add(id)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// Parent-child (join field convention)
// ---------------------------------------------------------------------------

// Join field convention: every participating document has a keyword
// field (JoinField, default "join") holding its type name ("question",
// "answer", ...). Child documents additionally have a keyword field
// (ParentField, default "parent_id") holding the EXTERNAL id of their
// parent document. Parents and children live in the same index.
// Limits: evaluation scans the child/parent candidate sets; no routing,
// no eager global ordinals, deletes do not cascade.

// HasChild matches parent documents of ParentType that have at least
// MinChildren (default 1) and at most MaxChildren (0 = unbounded)
// children of ChildType matching Query.
// JSON: {"has_child":{"type":"answer","query":{...},"min_children":1}}
type HasChild struct {
	ChildType   string
	ParentType  string // optional; empty = any doc that is referenced as parent
	Query       Query
	JoinField   string
	ParentField string
	MinChildren int
	MaxChildren int
	Boost       float64
}

func (q HasChild) joinField() string {
	if q.JoinField != "" {
		return q.JoinField
	}
	return "join"
}
func (q HasChild) parentField() string {
	if q.ParentField != "" {
		return q.ParentField
	}
	return "parent_id"
}

func (q HasChild) childCounts(ix *Index) map[string]int {
	children := ix.termBitmap(q.joinField(), q.ChildType)
	if q.Query != nil {
		children = children.AndInPlace(q.Query.eval(ix))
	}
	counts := map[string]int{}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	children.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		for _, pid := range ix.docStringValuesLocked(q.parentField(), id) {
			counts[pid]++
		}
		return true
	})
	return counts
}

func (q HasChild) eval(ix *Index) *Bitmap {
	counts := q.childCounts(ix)
	min := q.MinChildren
	if min <= 0 {
		min = 1
	}
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	ix.live.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if q.ParentType != "" {
			vals := ix.docStringValuesLocked(q.joinField(), id)
			if len(vals) == 0 || vals[0] != q.ParentType {
				return true
			}
		}
		c := counts[ix.externalID(id)]
		if c >= min && (q.MaxChildren <= 0 || c <= q.MaxChildren) {
			out.Add(id)
		}
		return true
	})
	return out
}

// HasParent matches child documents of ChildType whose parent matches
// Query (and ParentType when set).
// JSON: {"has_parent":{"parent_type":"question","query":{...}}}
type HasParent struct {
	ParentType  string
	ChildType   string // optional
	Query       Query
	JoinField   string
	ParentField string
	Boost       float64
}

func (q HasParent) joinField() string {
	if q.JoinField != "" {
		return q.JoinField
	}
	return "join"
}
func (q HasParent) parentField() string {
	if q.ParentField != "" {
		return q.ParentField
	}
	return "parent_id"
}

func (q HasParent) eval(ix *Index) *Bitmap {
	parents := NewBitmap()
	if q.ParentType != "" {
		parents = ix.termBitmap(q.joinField(), q.ParentType)
	} else {
		ix.mu.RLock()
		parents = ix.live.Clone()
		ix.mu.RUnlock()
	}
	if q.Query != nil {
		parents = parents.AndInPlace(q.Query.eval(ix))
	}
	parentIDs := map[string]bool{}
	ix.mu.RLock()
	parents.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			parentIDs[ix.externalID(id)] = true
		}
		return true
	})
	ix.mu.RUnlock()

	var children *Bitmap
	if q.ChildType != "" {
		children = ix.termBitmap(q.joinField(), q.ChildType)
	} else {
		ix.mu.RLock()
		children = ix.live.Clone()
		ix.mu.RUnlock()
	}
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	children.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		for _, pid := range ix.docStringValuesLocked(q.parentField(), id) {
			if parentIDs[pid] {
				out.Add(id)
				break
			}
		}
		return true
	})
	return out
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

// ValidateQuery validates any query including the types in this file,
// recursing into compound clauses. (Index.Validate predates these types
// and returns nil for them; the integrator should route Validate here.)
func (ix *Index) ValidateQuery(q Query) error {
	if q == nil {
		return nil
	}
	field := func(name string) error {
		if _, ok := ix.cfg.Schema.Fields[name]; !ok {
			return fmt.Errorf("%w: %q", ErrUnknownField, name)
		}
		return nil
	}
	switch v := q.(type) {
	case SpanTerm:
		if v.Value == "" {
			return fmt.Errorf("%w: span_term empty value", ErrInvalidQuery)
		}
		return field(v.Field)
	case SpanNear:
		if len(v.Clauses) == 0 || v.Slop < 0 {
			return fmt.Errorf("%w: span_near clauses/slop", ErrInvalidQuery)
		}
		for _, c := range v.Clauses {
			if c.spanField() != v.spanField() {
				return fmt.Errorf("%w: span_near clauses must share one field", ErrInvalidQuery)
			}
			if err := ix.ValidateQuery(c); err != nil {
				return err
			}
		}
		return nil
	case SpanOr:
		if len(v.Clauses) == 0 {
			return fmt.Errorf("%w: span_or empty", ErrInvalidQuery)
		}
		for _, c := range v.Clauses {
			if err := ix.ValidateQuery(c); err != nil {
				return err
			}
		}
		return nil
	case SpanNot:
		if v.Include == nil || v.Pre < 0 || v.Post < 0 {
			return fmt.Errorf("%w: span_not include/pre/post", ErrInvalidQuery)
		}
		if err := ix.ValidateQuery(v.Include); err != nil {
			return err
		}
		if v.Exclude != nil {
			return ix.ValidateQuery(v.Exclude)
		}
		return nil
	case Intervals:
		if v.Rule == nil {
			return fmt.Errorf("%w: intervals empty rule", ErrInvalidQuery)
		}
		if err := field(v.Field); err != nil {
			return err
		}
		return validateIntervalsRule(v.Rule)
	case TermsSet:
		if len(v.Terms) == 0 {
			return fmt.Errorf("%w: terms_set empty terms", ErrInvalidQuery)
		}
		if err := field(v.Field); err != nil {
			return err
		}
		if v.MinimumShouldMatchField != "" {
			return field(v.MinimumShouldMatchField)
		}
		if v.MinimumShouldMatch < 0 || v.MinimumShouldMatch > len(v.Terms) {
			return fmt.Errorf("%w: terms_set minimum_should_match %d", ErrInvalidQuery, v.MinimumShouldMatch)
		}
		return nil
	case RankFeature:
		switch strings.ToLower(v.Function) {
		case "", "saturation", "log", "sigmoid":
		default:
			return fmt.Errorf("%w: rank_feature function %q", ErrInvalidQuery, v.Function)
		}
		return field(v.Field)
	case SparseVector:
		if len(v.Vector) == 0 {
			return fmt.Errorf("%w: sparse_vector empty vector", ErrInvalidQuery)
		}
		for dim, w := range v.Vector {
			if math.IsNaN(w) || math.IsInf(w, 0) {
				return fmt.Errorf("%w: sparse_vector weight %q", ErrInvalidQuery, dim)
			}
		}
		return field(v.Field)
	case Nested:
		if v.Path == "" {
			return fmt.Errorf("%w: nested empty path", ErrInvalidQuery)
		}
		// Inner fields are object-relative; only validate structure.
		return nil
	case HasChild:
		if v.ChildType == "" {
			return fmt.Errorf("%w: has_child empty type", ErrInvalidQuery)
		}
		if err := field(v.joinField()); err != nil {
			return err
		}
		if err := field(v.parentField()); err != nil {
			return err
		}
		if v.Query != nil {
			return ix.ValidateQuery(v.Query)
		}
		return nil
	case HasParent:
		if err := field(v.joinField()); err != nil {
			return err
		}
		if err := field(v.parentField()); err != nil {
			return err
		}
		if v.Query != nil {
			return ix.ValidateQuery(v.Query)
		}
		return nil
	case Bool:
		for _, list := range [][]Query{v.Must, v.Should, v.Filter, v.MustNot} {
			for _, c := range list {
				if err := ix.ValidateQuery(c); err != nil {
					return err
				}
			}
		}
		return nil
	case And:
		for _, c := range v {
			if err := ix.ValidateQuery(c); err != nil {
				return err
			}
		}
		return nil
	case Or:
		for _, c := range v {
			if err := ix.ValidateQuery(c); err != nil {
				return err
			}
		}
		return nil
	case Not:
		return ix.ValidateQuery(v.Q)
	case BoostQuery:
		return ix.ValidateQuery(v.Q)
	case ConstantScore:
		return ix.ValidateQuery(v.Q)
	case DisMax:
		for _, c := range v.Queries {
			if err := ix.ValidateQuery(c); err != nil {
				return err
			}
		}
		return nil
	case Boosting:
		if err := ix.ValidateQuery(v.Positive); err != nil {
			return err
		}
		return ix.ValidateQuery(v.Negative)
	case FunctionScore:
		return ix.ValidateQuery(v.Q)
	default:
		return ix.Validate(q)
	}
}

func validateIntervalsRule(r IntervalsRule) error {
	switch v := r.(type) {
	case IntervalsMatch:
		if strings.TrimSpace(v.Query) == "" {
			return fmt.Errorf("%w: intervals match empty query", ErrInvalidQuery)
		}
		if v.MaxGaps < -1 {
			return fmt.Errorf("%w: intervals max_gaps %d", ErrInvalidQuery, v.MaxGaps)
		}
		return nil
	case IntervalsAllOf:
		if len(v.Rules) == 0 || v.MaxGaps < -1 {
			return fmt.Errorf("%w: intervals all_of", ErrInvalidQuery)
		}
		for _, sub := range v.Rules {
			if err := validateIntervalsRule(sub); err != nil {
				return err
			}
		}
		return nil
	case IntervalsAnyOf:
		if len(v.Rules) == 0 {
			return fmt.Errorf("%w: intervals any_of empty", ErrInvalidQuery)
		}
		for _, sub := range v.Rules {
			if err := validateIntervalsRule(sub); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("%w: intervals unknown rule %T", ErrInvalidQuery, r)
	}
}

// containsLimitQuery reports whether the tree uses any type from this file.
func containsLimitQuery(q Query) bool {
	switch v := q.(type) {
	case SpanTerm, SpanNear, SpanOr, SpanNot, Intervals, TermsSet,
		RankFeature, SparseVector, Nested, HasChild, HasParent:
		return true
	case Bool:
		for _, list := range [][]Query{v.Must, v.Should, v.Filter, v.MustNot} {
			for _, c := range list {
				if containsLimitQuery(c) {
					return true
				}
			}
		}
	case And:
		for _, c := range v {
			if containsLimitQuery(c) {
				return true
			}
		}
	case Or:
		for _, c := range v {
			if containsLimitQuery(c) {
				return true
			}
		}
	case Not:
		return containsLimitQuery(v.Q)
	case BoostQuery:
		return containsLimitQuery(v.Q)
	case ConstantScore:
		return containsLimitQuery(v.Q)
	case DisMax:
		for _, c := range v.Queries {
			if containsLimitQuery(c) {
				return true
			}
		}
	case Boosting:
		return containsLimitQuery(v.Positive) || containsLimitQuery(v.Negative)
	case FunctionScore:
		return containsLimitQuery(v.Q)
	}
	return false
}
