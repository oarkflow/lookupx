package pkg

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
// supplied lookup filters have matched. Candidate includes the DOS lower bound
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

func (q Term) eval(ix *Index) *Bitmap { return ix.termBitmap(q.Field, q.Value) }

type Terms struct {
	Field  string
	Values []string
}

func (q Terms) eval(ix *Index) *Bitmap {
	r := NewBitmap()
	for _, v := range q.Values {
		r = r.OrInPlace(ix.termBitmap(q.Field, v))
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
			// Union borrowed postings directly while protected by the read lock.
			ix.mu.RLock()
			fi := ix.fields[field]
			missingPrefix := false
			if fi != nil {
				t := normalizeSpecialString(field, word, opt.Lowercase)
				if id := fi.unique[t]; id != 0 {
					perWord.Add(id)
				} else if id := fi.termOne[t]; id != 0 {
					perWord.Add(id)
				} else if posting := fi.terms[t]; posting != nil {
					perWord = perWord.OrInPlace(posting)
				}
				if opt.Prefix {
					v := normalize(word, opt.Lowercase)
					if id := fi.prefixOne[v]; id != 0 {
						perWord.Add(id)
					} else if posting := fi.prefix[v]; posting != nil {
						perWord = perWord.OrInPlace(posting)
					} else {
						missingPrefix = opt.Kind == FieldText && v != ""
					}
				}
			}
			ix.mu.RUnlock()
			if missingPrefix {
				perWord = perWord.OrInPlace(ix.prefixBitmap(field, word))
			}
			if q.Fuzzy && opt.Fuzzy {
				perWord = perWord.OrInPlace(ix.fuzzyBitmap(field, word, 1, 128))
			}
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
	MinShouldMatch                int
}

func (q Bool) eval(ix *Index) *Bitmap {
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
		if q.MinShouldMatch <= 1 {
			var s *Bitmap
			for _, clause := range q.Should {
				var hits *Bitmap
				if prefix, ok := clause.(Prefix); ok && r != nil {
					hits = prefix.evalWithin(ix, r)
				} else {
					hits = clause.eval(ix)
					if r != nil {
						hits = r.Clone().AndInPlace(hits)
					}
				}
				if s == nil {
					s = hits
				} else {
					s = s.OrInPlace(hits)
				}
			}
			if s == nil {
				s = NewBitmap()
			}
			if r == nil {
				r = s
			} else {
				r = r.AndInPlace(s)
			}
		} else {
			counts := map[DocID]int{}
			for _, sq := range q.Should {
				sq.eval(ix).Each(func(id DocID) bool { counts[id]++; return true })
			}
			s := NewBitmap()
			for id, c := range counts {
				if c >= q.MinShouldMatch {
					s.Add(id)
				}
			}
			if r == nil {
				r = s
			} else {
				r = r.AndInPlace(s)
			}
		}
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
	countOnly  bool
	signatures *partitionSignatures
	corpus     *scoreCorpus
	after      *partitionCursor
	ordinal    int
}

func Simple(field, expr string) Query {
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
	if len(must) == 0 && len(not) == 0 && len(should) > 0 {
		return And(should)
	}
	return Bool{Must: must, Should: should, MustNot: not, MinShouldMatch: 1}
}
