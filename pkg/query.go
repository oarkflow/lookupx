package lookupx

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// eval returns a request-owned bitmap. Shared postings may only be borrowed under the index read lock.
type Query interface{ eval(*Index) *Bitmap }

type MatchAll struct{}

// latestPerGroupQuery keeps the newest document within each group after all
// supplied lookup filters have matched. Candidate includes the ASOF lower bound
// and any code, tenant, or other filters from the request.
type latestPerGroupQuery struct {
	Candidate Query
	DateField string
	GroupBy   []string
}

func (q latestPerGroupQuery) eval(ix *Index) *Bitmap {
	candidates := q.Candidate.eval(ix)
	if candidates.Empty() || len(q.GroupBy) == 0 {
		return NewBitmap()
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	dates := ix.numericDense[q.DateField]
	exists := ix.numericExists[q.DateField]
	if dates == nil || exists == nil {
		return NewBitmap()
	}

	maxByGroup := make(map[string]float64, candidates.Count())
	candidates.Each(func(id DocID) bool {
		if id == 0 || id >= ix.nextDocID || !exists.Has(id) || ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		key, ok := latestGroupKey(ix, q.GroupBy, id)
		if !ok {
			return true
		}
		date := dates[id]
		if current, ok := maxByGroup[key]; !ok || date > current {
			maxByGroup[key] = date
		}
		return true
	})
	out := NewBitmapCap(ix.nextDocID)
	candidates.Each(func(id DocID) bool {
		if id == 0 || id >= ix.nextDocID || !exists.Has(id) || ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if key, ok := latestGroupKey(ix, q.GroupBy, id); ok && maxByGroup[key] == dates[id] {
			out.AddUnsafe(id)
		}
		return true
	})
	return out
}

func (MatchAll) eval(ix *Index) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.liveBitmapLocked()
}

type Term struct{ Field, Value string }

// Term on a text field runs the field analyzer at query time (stemming,
// stopwords, synonyms); on keyword fields it is an exact normalized lookup.
func (q Term) eval(ix *Index) *Bitmap {
	opt, ok := ix.cfg.Schema.Fields[q.Field]
	if ok && (opt.Kind == FieldText || opt.Indexed && opt.Kind != FieldKeyword) {
		groups := ix.matchGroups(q.Field, q.Value)
		if len(groups) == 0 {
			return NewBitmap()
		}
		return groupsQuery(q.Field, groups, "and", 0, 0).eval(ix)
	}
	return ix.termBitmap(q.Field, q.Value)
}

// rawTerm looks up an already-analyzed term without further analysis.
type rawTerm struct{ Field, Value string }

func (q rawTerm) eval(ix *Index) *Bitmap { return ix.termBitmap(q.Field, q.Value) }

type Terms struct {
	Field  string
	Values []string
}

func (q Terms) eval(ix *Index) *Bitmap {
	r := NewBitmap()
	for _, v := range q.Values {
		r = r.OrInPlace(Term{Field: q.Field, Value: v}.eval(ix))
	}
	return r
}

type Prefix struct{ Field, Value string }

func (q Prefix) eval(ix *Index) *Bitmap { return ix.prefixBitmap(q.Field, q.Value) }
func (q Prefix) evalWithin(ix *Index, candidates *Bitmap) *Bitmap {
	return ix.prefixBitmapWithin(q.Field, q.Value, candidates)
}

type Suffix struct{ Field, Value string }

func (q Suffix) eval(ix *Index) *Bitmap { return ix.suffixBitmap(q.Field, q.Value) }

type Contains struct{ Field, Value string }

func (q Contains) eval(ix *Index) *Bitmap { return ix.ngramBitmap(q.Field, q.Value) }

// GlobalTerm performs indexed full-text retrieval across configured term-search
// fields (or all searchable string fields when none are configured). Each word
// must match at least one field; optional fuzzy expansion is bounded by each
// field's fuzzy term index.
type GlobalTerm struct {
	Words  []string
	Fields []string
	Fuzzy  bool
	Boost  float64
}

func (ix *Index) globalTermFields(q GlobalTerm) []string {
	if len(q.Fields) > 0 {
		return q.Fields
	}
	if len(ix.termSearchFields) > 0 {
		return ix.termSearchFields
	}
	return ix.globalSearchFields
}

func (q GlobalTerm) eval(ix *Index) *Bitmap {
	fields := ix.globalTermFields(q)
	var result *Bitmap
	for _, word := range q.Words {
		perWord := NewBitmap()
		for _, field := range fields {
			opt, ok := ix.cfg.Schema.Fields[field]
			if !ok {
				continue
			}
			if opt.Kind != FieldText && opt.Kind != FieldKeyword && opt.Kind != FieldBool {
				continue
			}
			// Analyze the word with this field's analyzer; each position
			// group must match (synonym alternatives within a group).
			var groups [][]string
			if opt.Kind == FieldText || opt.Indexed && opt.Kind != FieldKeyword {
				groups = positionGroups(analyzeQueryTokens(opt, word))
			}
			if len(groups) == 0 {
				groups = [][]string{{normalizeStringByKind(ix.specialOf(field), word, opt.Lowercase)}}
			}
			fieldMatch := (*Bitmap)(nil)
			for _, group := range groups {
				groupMatch := NewBitmap()
				for _, term := range group {
					ix.mu.RLock()
					fi := ix.fields[field]
					missingPrefix := false
					if fi != nil {
						if id := fi.unique[term]; id != 0 {
							groupMatch.Add(id)
						} else if id := fi.termOne[term]; id != 0 {
							groupMatch.Add(id)
						} else if posting := fi.terms[term]; posting != nil {
							groupMatch = groupMatch.OrInPlace(posting)
						}
						if opt.Prefix {
							if id := fi.prefixOne[term]; id != 0 {
								groupMatch.Add(id)
							} else if posting := fi.prefix[term]; posting != nil {
								groupMatch = groupMatch.OrInPlace(posting)
							} else {
								missingPrefix = opt.Kind == FieldText && term != ""
							}
						}
					}
					ix.mu.RUnlock()
					if missingPrefix {
						groupMatch = groupMatch.OrInPlace(ix.prefixBitmap(field, term))
					}
					if q.Fuzzy && opt.Fuzzy {
						groupMatch = groupMatch.OrInPlace(ix.fuzzyBitmap(field, term, 1, 128))
					}
				}
				if fieldMatch == nil {
					fieldMatch = groupMatch
				} else {
					fieldMatch = fieldMatch.AndInPlace(groupMatch)
				}
			}
			perWord = perWord.OrInPlace(fieldMatch)
		}
		if result == nil {
			result = perWord
		} else {
			result = result.AndInPlace(perWord)
		}
		if result.Empty() {
			break
		}
	}
	if result == nil {
		return NewBitmap()
	}
	return result
}

type sourceStringFilter struct {
	Field, Value, Operator string
}

func (q sourceStringFilter) eval(ix *Index) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	opt, ok := ix.cfg.Schema.Fields[q.Field]
	if !ok {
		return NewBitmap()
	}
	want := normalize(q.Value, opt.Lowercase)
	out := NewBitmapCap(ix.nextDocID)
	match := func(got string) bool {
		switch q.Operator {
		case "contains":
			return strings.Contains(got, want)
		case "starts_with":
			return strings.HasPrefix(got, want)
		case "ends_with":
			return strings.HasSuffix(got, want)
		case "fuzzy":
			return levenshtein(got, want, 1) <= 1
		}
		return false
	}
	// Stored string columns remain available when source documents are disabled
	// and preserve the complete value (unlike analyzed text postings).
	if ix.hasStringColumn(q.Field) {
		for i := 0; i < ix.stringColumnLen(q.Field); i++ {
			raw, _ := ix.stringValue(q.Field, DocID(i))
			id := DocID(i)
			if id > 0 && raw != "" && !ix.isDeletedOrExpiredLocked(id) && match(normalize(raw, opt.Lowercase)) {
				out.Add(id)
			}
		}
		return out
	}
	// If source documents are retained, scan them as the compatibility path.
	if !ix.cfg.DisableSource {
		for id := DocID(1); id < ix.nextDocID; id++ {
			if ix.isDeletedOrExpiredLocked(id) || int(id) >= len(ix.docs) || ix.docs[id] == nil {
				continue
			}
			raw, exists := ix.docs[id][q.Field]
			if !exists || raw == nil {
				continue
			}
			got := normalize(fmt.Sprint(raw), opt.Lowercase)
			if match(got) {
				out.Add(id)
			}
		}
		return out
	}
	// Lookup/keyword fields retain their full values as posting terms, so pattern
	// matching can still be correct without either source documents or a derived
	// pattern index. This is slower than an n-gram index but avoids extra indexing
	// cost and is only used when a pattern query is requested.
	fi := ix.fields[q.Field]
	if fi == nil {
		return out
	}
	addTerm := func(term string) {
		if !match(term) {
			return
		}
		if id := fi.termOne[term]; id != 0 && !ix.isDeletedOrExpiredLocked(id) {
			out.Add(id)
		}
		if bm := fi.terms[term]; bm != nil {
			out = out.OrInPlace(bm)
		}
		if id, exists := fi.unique[term]; exists && !ix.isDeletedOrExpiredLocked(id) {
			out.Add(id)
		}
	}
	for term := range fi.termOne {
		addTerm(term)
	}
	for term := range fi.terms {
		if fi.termOne[term] == 0 {
			addTerm(term)
		}
	}
	for term := range fi.unique {
		if fi.termOne[term] == 0 && fi.terms[term] == nil {
			addTerm(term)
		}
	}
	return out
}

type Fuzzy struct {
	Field, Value string
	Distance     int
	LimitTerms   int
}

func (q Fuzzy) eval(ix *Index) *Bitmap {
	return ix.fuzzyBitmap(q.Field, q.Value, q.Distance, q.LimitTerms)
}

type Exists struct{ Field string }

func (q Exists) eval(ix *Index) *Bitmap { return ix.existsBitmap(q.Field) }

type Missing struct{ Field string }

func (q Missing) eval(ix *Index) *Bitmap { return Not{Q: Exists{Field: q.Field}}.eval(ix) }

type Range struct {
	Field            string
	GTE, GT, LTE, LT any
}

func (q Range) eval(ix *Index) *Bitmap { return ix.rangeBitmap(q.Field, q.GTE, q.GT, q.LTE, q.LT) }

func evalQueryWithin(ix *Index, q Query, candidates *Bitmap) *Bitmap {
	switch v := q.(type) {
	case Term:
		// Intersect the owned result with the indexed keyword posting
		// directly. A selective prefix need not copy a large tenant bitmap.
		if opt, ok := ix.cfg.Schema.Fields[v.Field]; ok && opt.Kind == FieldKeyword {
			ix.mu.RLock()
			defer ix.mu.RUnlock()
			if sf, ok := ix.fieldByNameLocked(v.Field); ok {
				p := ix.resolveTermPostingLocked(sf, v.Value)
				if p.one == 0 {
					return candidates.AndInPlace(p.bm)
				}
				if candidates.Has(p.one) && !ix.deleted.Has(p.one) {
					return &Bitmap{sparse: []DocID{p.one}}
				}
				return NewBitmap()
			}
		}
	case Range:
		return ix.rangeBitmapWithin(v.Field, v.GTE, v.GT, v.LTE, v.LT, candidates)
	case *Range:
		if v != nil {
			return ix.rangeBitmapWithin(v.Field, v.GTE, v.GT, v.LTE, v.LT, candidates)
		}
	}
	return candidates.AndInPlace(q.eval(ix))
}

type And []Query

func (q And) eval(ix *Index) *Bitmap {
	if len(q) == 0 {
		return MatchAll{}.eval(ix)
	}
	items := append([]Query(nil), q...)
	if len(items) > 1 {
		sort.Slice(items, func(i, j int) bool { return ix.estimateCardinality(items[i]) < ix.estimateCardinality(items[j]) })
	}
	r := items[0].eval(ix)
	for i := 1; i < len(items); i++ {
		r = evalQueryWithin(ix, items[i], r)
		if r.Empty() {
			break
		}
	}
	return r
}

type Or []Query

func (q Or) eval(ix *Index) *Bitmap {
	r := NewBitmap()
	for _, qq := range q {
		r = r.OrInPlace(qq.eval(ix))
	}
	return r
}

type Not struct{ Q Query }

func (q Not) eval(ix *Index) *Bitmap {
	return MatchAll{}.eval(ix).andNot(q.Q.eval(ix))
}

type Bool struct {
	Must, Should, Filter, MustNot []Query
	// MinShouldMatch is the minimum number of Should clauses that must
	// match. Zero means Lucene semantics: 1 when there are no Must/Filter
	// clauses, otherwise Should clauses are optional (scoring only).
	MinShouldMatch        int
	MinShouldMatchPercent int // e.g. 75 = at least 75% of Should clauses
}

// minShouldMatch resolves the effective minimum for this Bool.
func (q Bool) minShouldMatch() int {
	if q.MinShouldMatch > 0 {
		return q.MinShouldMatch
	}
	if q.MinShouldMatchPercent > 0 && len(q.Should) > 0 {
		n := (q.MinShouldMatchPercent*len(q.Should) + 99) / 100
		if n < 1 {
			n = 1
		}
		return n
	}
	if len(q.Must)+len(q.Filter) == 0 && len(q.Should) > 0 {
		return 1
	}
	return 0
}

func (q Bool) eval(ix *Index) *Bitmap {
	// Intersect a prefix with a keyword without sorting two clauses
	// or copying the keyword's posting. The score plan is independent.
	if len(q.MustNot)+len(q.Should) == 0 && len(q.Must)+len(q.Filter) == 2 && len(q.Filter) > 0 {
		first := q.Filter[0]
		if len(q.Must) == 1 {
			first = q.Must[0]
		}
		if prefix, ok := first.(Prefix); ok {
			if term, ok := q.Filter[len(q.Filter)-1].(Term); ok {
				return evalQueryWithin(ix, term, prefix.eval(ix))
			}
		}
	}
	var r *Bitmap
	required := make([]Query, 0, len(q.Must)+len(q.Filter))
	required = append(required, q.Must...)
	required = append(required, q.Filter...)
	if len(required) > 1 {
		sort.SliceStable(required, func(i, j int) bool {
			return ix.estimateCardinality(required[i]) < ix.estimateCardinality(required[j])
		})
	}
	for _, f := range required {
		if r == nil {
			r = f.eval(ix)
		} else {
			r = evalQueryWithin(ix, f, r)
		}
		if r.Empty() {
			return r
		}
	}
	if len(q.Should) > 0 {
		if msm := q.minShouldMatch(); msm > 0 {
			var s *Bitmap
			if msm == 1 {
				// Union directly: no counting map on the hot Match path.
				for _, sq := range q.Should {
					bm := sq.eval(ix)
					if s == nil {
						s = bm
					} else {
						s = s.OrInPlace(bm)
					}
				}
				if s == nil {
					s = NewBitmap()
				}
			} else {
				s = ix.countShouldMatches(q.Should, msm)
			}
			if r == nil {
				r = s
			} else {
				r = r.AndInPlace(s)
			}
		}
		// msm == 0: Should clauses are optional and only affect scoring.
	}
	if r == nil {
		r = MatchAll{}.eval(ix)
	}
	for _, n := range q.MustNot {
		r = r.andNot(n.eval(ix))
		if r.Empty() {
			break
		}
	}
	return r
}

type SearchRequest struct {
	Query      Query
	Limit      int
	Offset     int
	AfterDocID DocID
	SkipTotal  bool
	WithDocs   bool
	Sort       []SortField
	Facets     []string
	Projection []string
	Profile    bool
	Cursor     string
	// Explain fills Hit.Explanation with the BM25 score tree.
	Explain bool
	// Highlight adds escaped <mark> fragments to hits.
	Highlight *HighlightOptions
	// FacetOptions bounds/orders facets by field name.
	FacetOptions map[string]FacetOptions
	// Aggregations computes bucket/stats aggregations over all matches.
	Aggregations []AggRequest
	// SearchAfter is an opaque cursor from Result.NextSearchAfter.
	SearchAfter string
	// CollapseField keeps only the best hit per value of this field.
	CollapseField string
	// RescoreQuery re-scores the top RescoreWindow hits, adding its score.
	RescoreQuery  Query
	RescoreWindow int
	// PostFilter filters hits AFTER facets/aggregations are computed
	// over the Query match set (Elasticsearch post_filter).
	PostFilter Query
	// Aggregations2 are extended aggregations (percentiles,
	// significant_terms, filter, global, sub-aggregations). Flattened
	// results land in Result.Aggregations; use SearchExtended for the
	// structured AggResult2 map.
	Aggregations2 []AggRequest2
	// PointInTime is a PIT handle id from OpenPointInTime; the search
	// runs against the frozen snapshot view.
	PointInTime string
	countOnly   bool
	signatures  *partitionSignatures
	corpus      *scoreCorpus
	after       *partitionCursor
	ordinal     int
}

// Simple parses a simple query string. Plain terms are OR by default
// (Lucene/Elasticsearch behaviour); +term is required, -term excluded,
// term* prefix, *term suffix, term~n fuzzy.
func Simple(field, expr string) Query { return SimpleWithOperator(field, expr, "or") }

// SimpleWithOperator is Simple with an explicit default operator ("or"/"and").
func SimpleWithOperator(field, expr, operator string) Query {
	parts := strings.Fields(expr)
	if len(parts) == 0 {
		return MatchAll{}
	}
	must, should, not := make([]Query, 0, len(parts)), make([]Query, 0, len(parts)), make([]Query, 0, len(parts))
	for _, p := range parts {
		req, neg := false, false
		if strings.HasPrefix(p, "+") {
			req = true
			p = p[1:]
		}
		if strings.HasPrefix(p, "-") {
			neg = true
			p = p[1:]
		}
		var q Query
		switch {
		case strings.HasSuffix(p, "*") && len(p) > 1:
			q = Prefix{field, strings.TrimSuffix(p, "*")}
		case strings.HasPrefix(p, "*") && len(p) > 1:
			q = Suffix{field, strings.TrimPrefix(p, "*")}
		case strings.Contains(p, "~"):
			parts := strings.SplitN(p, "~", 2)
			dist := 1
			if parts[1] != "" {
				if d, err := strconv.Atoi(parts[1]); err == nil {
					dist = d
				}
			}
			q = Fuzzy{Field: field, Value: parts[0], Distance: dist}
		default:
			q = Term{Field: field, Value: p}
		}
		if neg {
			not = append(not, q)
		} else if req {
			must = append(must, q)
		} else {
			should = append(should, q)
		}
	}
	if strings.EqualFold(operator, "and") && len(must) == 0 && len(not) == 0 && len(should) > 0 {
		return And(should)
	}
	if len(must) == 0 && len(not) == 0 && len(should) == 1 {
		return should[0]
	}
	return Bool{Must: must, Should: should, MustNot: not}
}
