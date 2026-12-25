package lookupx

import (
	"math/bits"
	"sort"
	"sync"
	"time"
	"unicode/utf8"
)

type Groupspace struct {
	Bitmap *Bitmap
	Hits   []Hit
	IDs    []DocID
	Tokens []string
}

var workspacePool = sync.Pool{New: func() any {
	return &Groupspace{Bitmap: NewBitmap(), Hits: make([]Hit, 0, 64), IDs: make([]DocID, 0, 1024), Tokens: make([]string, 0, 32)}
}}

func AcquireGroupspace() *Groupspace { return workspacePool.Get().(*Groupspace) }
func ReleaseGroupspace(w *Groupspace) {
	if w == nil {
		return
	}
	if cap(w.Hits) > 4096 || cap(w.IDs) > 65536 || cap(w.Tokens) > 4096 || w.Bitmap != nil && (cap(w.Bitmap.words) > 65536 || cap(w.Bitmap.sparse) > 65536) {
		return
	}
	clear(w.Hits[:cap(w.Hits)])
	clear(w.Tokens[:cap(w.Tokens)])
	w.Hits = w.Hits[:0]
	w.IDs = w.IDs[:0]
	w.Tokens = w.Tokens[:0]
	if w.Bitmap != nil {
		w.Bitmap.Reset()
	}
	workspacePool.Put(w)
}

func (ix *Index) Each(q Query, fn func(id string, docID DocID) bool) {
	if q == nil {
		q = MatchAll{}
	}
	bm := q.eval(ix)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		return fn(ix.externalID(id), id)
	})
}
func (ix *Index) Collect(q Query, dst []string) []string {
	dst = dst[:0]
	ix.Each(q, func(id string, _ DocID) bool { dst = append(dst, id); return true })
	return dst
}
func (ix *Index) SearchInto(req SearchRequest, dst []Hit) (Result, []Hit) {
	if ix.closedAtomic.Load() {
		return Result{}, dst[:0]
	}
	if req.Offset < 0 {
		req.Offset = 0
	}
	if req.Query == nil {
		req.Query = MatchAll{}
	}
	var started time.Time
	if req.Profile {
		started = time.Now()
	}
	// Snapshot isolation: Upsert/Delete/Batch hold searchMu for writing, so
	// a search never observes a torn mix of generations from those paths.
	ix.searchMu.RLock()
	res, h := ix.dispatchQuery(req, dst)
	ix.searchMu.RUnlock()
	if req.SkipTotal {
		res.Total = -1
	}
	if req.Profile {
		res.Profile = ix.profileEvents(req.Query, time.Since(started), res.Total, len(h))
	}
	return res, h
}

// profileEvents reports clause estimates without re-executing the query.
func (ix *Index) profileEvents(q Query, took time.Duration, total, hits int) []ProfileEvent {
	events := []ProfileEvent{{Clause: "search", TookNS: took.Nanoseconds(), Hits: hits, Estimated: total}}
	var clauses []Query
	switch v := q.(type) {
	case Bool:
		clauses = append(clauses, v.Must...)
		clauses = append(clauses, v.Should...)
		clauses = append(clauses, v.Filter...)
		clauses = append(clauses, v.MustNot...)
	case And:
		clauses = append(clauses, v...)
	case Or:
		clauses = append(clauses, v...)
	default:
		clauses = []Query{q}
	}
	for _, cl := range clauses {
		ev := ProfileEvent{Clause: queryName(cl), Estimated: ix.estimateCardinality(cl)}
		switch v := cl.(type) {
		case Term:
			ev.Field = v.Field
		case Prefix:
			ev.Clause = "prefix"
			ev.Field = v.Field
		case Range:
			ev.Field = v.Field
		case GlobalTerm:
			ev.Clause = "global_term"
		case Match:
			ev.Clause = "match"
			ev.Field = v.Field
		}
		events = append(events, ev)
	}
	return events
}

func (ix *Index) Profile(q Query) []ProfileEvent {
	start := ix.clock.UnixNano()
	bm := q.eval(ix)
	return []ProfileEvent{{Clause: queryName(q), TookNS: ix.clock.UnixNano() - start, Hits: bm.Count()}}
}
func queryName(q Query) string {
	switch q.(type) {
	case Term:
		return "term"
	case Terms:
		return "terms"
	case Range:
		return "range"
	case Bool:
		return "bool"
	case And:
		return "and"
	case Or:
		return "or"
	case Phrase:
		return "phrase"
	case VectorQuery:
		return "vector"
	default:
		return "query"
	}
}

func (ix *Index) dispatchQuery(req SearchRequest, dst []Hit) (Result, []Hit) {
	start := int64(0)
	if ix.cfg.CollectTook {
		start = ix.clock.UnixNano()
	}
	if req.Limit <= 0 {
		req.Limit = 20
	}
	if req.Query == nil {
		req.Query = MatchAll{}
	}
	// Extended features (span/intervals/terms-set/rank-feature/sparse/
	// nested/join queries, post_filter, extended aggregations, PIT,
	// sort-key search_after) run through the limit search path.
	if req.PointInTime != "" || req.PostFilter != nil || len(req.Aggregations2) > 0 ||
		len(req.Sort) > 0 || containsLimitQuery(req.Query) || hasNewAggTypes(req.Aggregations) ||
		isSortCursor(req.SearchAfter) {
		res := ix.searchLimit(req, dst, start)
		return res, res.Hits
	}
	ranked := ix.queryMayScore(req.Query)
	// Pure VectorQuery keeps the ANN fast path; vector inside a compound
	// query is scored exactly by the advanced path.
	if _, isVector := req.Query.(VectorQuery); isVector && len(req.Sort) == 0 && len(req.Facets) == 0 &&
		req.CollapseField == "" && len(req.Aggregations) == 0 {
		ranked = false
	}
	if len(req.Sort) > 0 || len(req.Facets) > 0 || len(req.Aggregations) > 0 ||
		req.Explain || req.Highlight != nil || req.CollapseField != "" ||
		req.SearchAfter != "" || req.RescoreQuery != nil ||
		ranked && req.AfterDocID == 0 {
		res := ix.searchAdvanced(req, dst, start)
		return res, res.Hits
	}
	switch q := req.Query.(type) {
	case MatchAll:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		return ix.collectLocked(ix.live, 0, req, dst, start)
	case Term:
		return ix.directPosting(q.Field, q.Value, false, req, dst, start)
	case Prefix:
		return ix.directPosting(q.Field, q.Value, true, req, dst, start)
	case Terms, Fuzzy, CIDR:
		return ix.unionSearch(req, dst, start)
	case Range:
		return ix.evalRangeDirect(q, req, dst, start)
	case Contains:
		return ix.evalContainsDirect(q, req, dst, start)
	case Bool:
		if _, ok := globalTermFromQuery(q); !ok {
			if len(q.Should) > 0 && len(q.Must)+len(q.Filter)+len(q.MustNot) == 0 && q.minShouldMatch() <= 1 && allTermClauses(q.Should) {
				return ix.evalOrDirect(q.Should, req, dst, start)
			}
			return ix.evalBoolDirect(q, req, dst, start)
		}
	case And:
		if len(q) > 0 {
			return ix.evalBoolDirect(Bool{Filter: q}, req, dst, start)
		}
	case Or:
		if allTermClauses(q) {
			return ix.evalOrDirect(q, req, dst, start)
		}
	case Not:
		switch q.Q.(type) {
		case Term, Range:
			return ix.evalNotDirect(q, req, dst, start)
		}
	case VectorQuery:
		return ix.evalVectorDirect(q, req, dst, start)
	}
	return ix.collectFromBitmap(req.Query.eval(ix), req, dst, start)
}

func allTermClauses(clauses []Query) bool {
	if len(clauses) == 0 {
		return false
	}
	for _, c := range clauses {
		if _, ok := c.(Term); !ok {
			return false
		}
	}
	return true
}

// evalOrDirect unions exact-term postings without allocating a new
// Bitmap: it accumulates into the pooled Groupspace bitmap instead.
func (ix *Index) evalOrDirect(clauses []Query, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	w := AcquireGroupspace()
	defer ReleaseGroupspace(w)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	bm := w.Bitmap
	for _, c := range clauses {
		t := c.(Term)
		sf, ok := ix.fieldByNameLocked(t.Field)
		if !ok {
			continue
		}
		val := normalizeStringByKind(sf.special, t.Value, sf.opt.Lowercase)
		if did, ok := sf.fi.unique[val]; ok {
			bm.Add(did)
		} else if did := sf.fi.termOne[val]; did != 0 {
			bm.Add(did)
		} else if b := sf.fi.terms[val]; b != nil {
			bm.OrInPlace(b)
		}
	}
	return ix.collectLocked(bm, 0, req, dst, start)
}

// evalNotDirect excludes a single Term or Range predicate while
// iterating the index's own live bitmap, so no new Bitmap is allocated.
func (ix *Index) evalNotDirect(q Not, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	dst = dst[:0]
	total, skipped := 0, 0
	if req.SkipTotal {
		total = -1
	}
	var exclude func(id DocID) bool
	switch v := q.Q.(type) {
	case Term:
		sf, ok := ix.fieldByNameLocked(v.Field)
		if !ok {
			exclude = func(DocID) bool { return false }
		} else {
			val := normalizeStringByKind(sf.special, v.Value, sf.opt.Lowercase)
			fi := sf.fi
			exclude = func(id DocID) bool { return ix.termHasLocked(fi, val, id) }
		}
	case Range:
		min, hasMin, minInc := boundFloat(v.GTE, v.GT, true)
		max, hasMax, maxInc := boundFloat(v.LTE, v.LT, false)
		values := ix.numericDense[v.Field]
		exists := ix.numericExists[v.Field]
		exclude = func(id DocID) bool {
			if exists == nil || int(id) >= len(values) || !exists.Has(id) {
				return false
			}
			val := values[id]
			if hasMin {
				if minInc {
					if val < min {
						return false
					}
				} else if val <= min {
					return false
				}
			}
			if hasMax {
				if maxInc {
					if val > max {
						return false
					}
				} else if val >= max {
					return false
				}
			}
			return true
		}
	default:
		exclude = func(DocID) bool { return false }
	}
	visit := func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) || exclude(id) {
			return true
		}
		if !req.SkipTotal {
			total++
		}
		if id <= req.AfterDocID {
			return true
		}
		if skipped < req.Offset {
			skipped++
			return true
		}
		if len(dst) < req.Limit {
			h := Hit{ID: ix.externalID(id), DocID: id, Score: 1}
			if req.WithDocs {
				h.Doc = ix.projectLocked(id, req.Projection)
			}
			dst = append(dst, h)
		}
		return !req.SkipTotal || len(dst) < req.Limit
	}
	if req.AfterDocID == 0 {
		ix.live.Each(visit)
	} else {
		ix.live.EachAfter(req.AfterDocID, visit)
	}
	return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
}

func (ix *Index) directPosting(field, value string, prefix bool, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	ix.mu.RLock()
	sf, ok := ix.fieldByNameLocked(field)
	if !ok {
		ix.mu.RUnlock()
		return Result{Hits: dst[:0], Took: ix.elapsed(start)}, dst[:0]
	}
	fi := sf.fi
	var one DocID
	var bm *Bitmap
	if prefix {
		v := foldString(normalize(value, sf.opt.Lowercase), sf.opt.Lowercase)
		one, bm = fi.prefixOne[v], fi.prefix[v]
		if one == 0 && bm == nil && v != "" {
			// No derived prefix postings: dictionary fallback.
			ix.mu.RUnlock()
			return ix.collectFromBitmap(ix.prefixBitmap(field, value), req, dst, start)
		}
	} else {
		v := normalizeStringByKind(sf.special, value, sf.opt.Lowercase)
		one = fi.unique[v]
		if one == 0 {
			one, bm = fi.termOne[v], fi.terms[v]
		}
	}
	defer ix.mu.RUnlock()
	return ix.collectLocked(bm, one, req, dst, start)
}

func (ix *Index) collectFromBitmap(bm *Bitmap, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.collectLocked(bm, 0, req, dst, start)
}

func (ix *Index) collectLocked(bm *Bitmap, one DocID, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	dst = dst[:0]
	total := 0
	visit := func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if req.Offset > 0 {
			req.Offset--
			return true
		}
		dst = append(dst, Hit{ID: ix.externalID(id), DocID: id, Score: 1})
		if req.WithDocs {
			dst[len(dst)-1].Doc = ix.projectLocked(id, req.Projection)
		}
		return len(dst) < req.Limit
	}
	if one != 0 {
		if !ix.isDeletedOrExpiredLocked(one) {
			total = 1
			if one > req.AfterDocID {
				visit(one)
			}
		}
	} else if bm != nil {
		if !req.SkipTotal {
			total = ix.countLiveLocked(bm)
		}
		if req.Offset > 0 && req.AfterDocID == 0 && !ix.hasDeletes && !ix.hasTTL {
			// Every posting is live. Skip whole words or seek directly into
			// a sparse list without constructing the preceding page.
			offset := req.Offset
			req.Offset = 0
			bm.eachFromOffset(offset, visit)
		} else if req.AfterDocID == 0 {
			bm.Each(visit)
		} else {
			bm.EachAfter(req.AfterDocID, visit)
		}
	}
	return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
}

// CountTerm counts live documents matching a single exact term without allocating.
func (ix *Index) CountTerm(field, value string) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	sf, ok := ix.fieldByNameLocked(field)
	if !ok {
		return 0
	}
	val := normalizeStringByKind(sf.special, value, sf.opt.Lowercase)
	fi := sf.fi
	if did, ok := fi.unique[val]; ok {
		if !ix.hasTTL && !ix.hasDeletes {
			return 1
		}
		if !ix.isDeletedOrExpiredLocked(did) {
			return 1
		}
		return 0
	}
	if did := fi.termOne[val]; did != 0 {
		if !ix.hasTTL && !ix.hasDeletes {
			return 1
		}
		if !ix.isDeletedOrExpiredLocked(did) {
			return 1
		}
		return 0
	}
	bm := fi.terms[val]
	if bm == nil {
		return 0
	}
	if !ix.hasTTL && !ix.hasDeletes {
		return bm.Count()
	}
	return ix.countLiveLocked(bm)
}

func (ix *Index) evalRangeDirect(q Range, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	min, hasMin, minInc := boundFloat(q.GTE, q.GT, true)
	max, hasMax, maxInc := boundFloat(q.LTE, q.LT, false)
	if req.SkipTotal {
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		values, exists := ix.numericDense[q.Field], ix.numericExists[q.Field]
		dst = dst[:0]
		skipped := 0
		if exists == nil {
			return Result{Total: -1, Hits: dst, Took: ix.elapsed(start)}, dst
		}
		exists.EachAfter(req.AfterDocID, func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) || int(id) >= len(values) {
				return true
			}
			v := values[id]
			if hasMin && (v < min || !minInc && v == min) || hasMax && (v > max || !maxInc && v == max) {
				return true
			}
			if skipped < req.Offset {
				skipped++
				return true
			}
			h := Hit{ID: ix.externalID(id), DocID: id, Score: 1}
			if req.WithDocs {
				h.Doc = ix.projectLocked(id, req.Projection)
			}
			dst = append(dst, h)
			return len(dst) < req.Limit
		})
		return Result{Total: -1, Hits: dst, Took: ix.elapsed(start)}, dst
	}
	var res Result
	ok := ix.withSortedNumericRead(q.Field, func(pairs []numPair) {
		lo, hi := 0, len(pairs)
		if hasMin {
			lo = sort.Search(len(pairs), func(i int) bool {
				if minInc {
					return pairs[i].v >= min
				}
				return pairs[i].v > min
			})
		}
		if hasMax {
			hi = sort.Search(len(pairs), func(i int) bool {
				if maxInc {
					return pairs[i].v > max
				}
				return pairs[i].v >= max
			})
		}
		if hi < lo {
			hi = lo
		}
		// The sorted column has one entry per document. For broad ranges
		// without tombstones or expiry it gives the exact total, so only
		// scan far enough in document order to fill a small first page.
		// Fall back to the bitmap if matches cluster late in the column.
		count := hi - lo
		if !ix.hasTTL && !ix.hasDeletes && req.AfterDocID == 0 && req.Offset == 0 &&
			req.Limit <= 256 && count >= 8*req.Limit && count >= len(pairs)/32 {
			// Numeric columns can be sparse. Walk the existence mask in
			// document order, with no callback or per-ID liveness checks.
			values := ix.numericDense[q.Field]
			budget := minInt(count, req.Limit*64)
			dst = dst[:0]
			for wi, word := range ix.numericExists[q.Field].words {
				for word != 0 && budget > 0 {
					id := DocID(wi*64 + bits.TrailingZeros64(word))
					word &= word - 1
					budget--
					if id >= DocID(len(values)) {
						continue
					}
					v := values[id]
					if hasMin && (v < min || !minInc && v == min) || hasMax && (v > max || !maxInc && v == max) {
						continue
					}
					h := Hit{ID: ix.externalID(id), DocID: id, Score: 1}
					if req.WithDocs {
						h.Doc = ix.projectLocked(id, req.Projection)
					}
					dst = append(dst, h)
					if len(dst) == req.Limit {
						res = Result{Total: count, Hits: dst, Took: ix.elapsed(start)}
						return
					}
				}
				if budget == 0 {
					break
				}
			}
		}
		w := AcquireGroupspace()
		defer ReleaseGroupspace(w)
		if hi-lo > 32 {
			w.Bitmap.promote(ix.nextDocID)
		}
		for _, p := range pairs[lo:hi] {
			w.Bitmap.Add(p.id)
		}
		res, dst = ix.collectLocked(w.Bitmap, 0, req, dst, start)
	})
	if !ok {
		return Result{Hits: dst[:0], Took: ix.elapsed(start)}, dst[:0]
	}
	return res, dst
}

func (ix *Index) fieldByNameLocked(name string) (*schemaField, bool) {
	id, ok := ix.fieldIDs[name]
	if !ok || int(id) >= len(ix.fieldList) {
		return nil, false
	}
	return &ix.fieldList[id], true
}

// maxDirectBoolClauses bounds the term/range/not clauses the allocation-free
// Bool path handles with fixed-size stack arrays. Queries past the bound, or
// with an unsupported clause shape, fall back to the general bitmap evaluator.
const maxDirectBoolClauses = 8

type rangePredicate struct {
	values                         []float64
	exists                         *Bitmap
	min, max                       float64
	hasMin, hasMax, minInc, maxInc bool
	wordIdx                        int
	word                           uint64
	wordInit                       bool
}
type termPredicate struct {
	fi  *fieldIndex
	val string
}

type resolvedTermPosting struct {
	bm  *Bitmap
	one DocID
}

func (r resolvedTermPosting) has(id DocID) bool {
	if r.one != 0 {
		return r.one == id
	}
	return r.bm != nil && r.bm.Has(id)
}
func (r resolvedTermPosting) count() int {
	if r.one != 0 {
		return 1
	}
	if r.bm != nil {
		return r.bm.Count()
	}
	return 0
}

func (ix *Index) resolveTermPostingLocked(sf *schemaField, value string) resolvedTermPosting {
	val := normalizeStringByKind(sf.special, value, sf.opt.Lowercase)
	if did, ok := sf.fi.unique[val]; ok {
		return resolvedTermPosting{one: did}
	}
	if did := sf.fi.termOne[val]; did != 0 {
		return resolvedTermPosting{one: did}
	}
	return resolvedTermPosting{bm: sf.fi.terms[val]}
}

func (ix *Index) evalBoolDirect(q Bool, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	if len(q.Filter) == 1 && len(q.Must)+len(q.Should)+len(q.MustNot) == 0 {
		if term, ok := q.Filter[0].(Term); ok {
			return ix.directPosting(term.Field, term.Value, false, req, dst, start)
		}
	}
	required := len(q.Must) + len(q.Filter)
	// Should clauses with min_should_match=0 are scoring-only; matching is
	// decided by Must/Filter/MustNot. Ranked Bool queries never reach here.
	if q.minShouldMatch() > 0 || required == 0 || required > maxDirectBoolClauses || len(q.MustNot) > maxDirectBoolClauses {
		bm := q.eval(ix)
		return ix.collectFromBitmap(bm, req, dst, start)
	}
	var termBuf [maxDirectBoolClauses]Term
	var rangeBuf [maxDirectBoolClauses]Range
	terms, ranges := termBuf[:0], rangeBuf[:0]
	for _, clauses := range [2][]Query{q.Must, q.Filter} {
		for _, c := range clauses {
			switch v := c.(type) {
			case Term:
				if ix.isTextField(v.Field) {
					bm := q.eval(ix)
					return ix.collectFromBitmap(bm, req, dst, start)
				}
				terms = append(terms, v)
			case Range:
				ranges = append(ranges, v)
			default:
				bm := q.eval(ix)
				return ix.collectFromBitmap(bm, req, dst, start)
			}
		}
	}
	if len(terms) == 0 {
		bm := q.eval(ix)
		return ix.collectFromBitmap(bm, req, dst, start)
	}
	var notBuf [maxDirectBoolClauses]Term
	nots := notBuf[:0]
	for _, c := range q.MustNot {
		nt, ok := c.(Term)
		if !ok {
			bm := q.eval(ix)
			return ix.collectFromBitmap(bm, req, dst, start)
		}
		nots = append(nots, nt)
	}
	dst = dst[:0]
	total, skipped := 0, 0
	if req.SkipTotal {
		total = -1
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	// Resolve every posting once; drive from the smallest.
	var postBuf [maxDirectBoolClauses]resolvedTermPosting
	posts := postBuf[:0]
	driver := 0
	for _, t := range terms {
		sf, ok := ix.fieldByNameLocked(t.Field)
		if !ok {
			return Result{Hits: dst, Took: ix.elapsed(start)}, dst
		}
		p := ix.resolveTermPostingLocked(sf, t.Value)
		if p.one == 0 && p.bm == nil {
			return Result{Hits: dst, Took: ix.elapsed(start)}, dst
		}
		if p.one != 0 {
			driver = len(posts)
		}
		posts = append(posts, p)
	}
	// A single ID can be checked directly. Counting every other posting
	// first would scan entire tenant bitmaps just to test one bit.
	if len(posts) > 1 && posts[driver].one == 0 {
		smallest := posts[0].count()
		for i := 1; i < len(posts) && smallest > 1; i++ {
			if count := posts[i].count(); count < smallest {
				driver, smallest = i, count
			}
		}
	}
	var rangeChecksBuf [maxDirectBoolClauses]rangePredicate
	rchecks := rangeChecksBuf[:0]
	for _, rg := range ranges {
		min, hasMin, minInc := boundFloat(rg.GTE, rg.GT, true)
		max, hasMax, maxInc := boundFloat(rg.LTE, rg.LT, false)
		rchecks = append(rchecks, rangePredicate{
			values: ix.numericDense[rg.Field], exists: ix.numericExists[rg.Field],
			min: min, max: max, hasMin: hasMin, hasMax: hasMax, minInc: minInc, maxInc: maxInc,
		})
	}
	var notBuf2 [maxDirectBoolClauses]resolvedTermPosting
	nchecks := notBuf2[:0]
	for _, nt := range nots {
		if sf, ok := ix.fieldByNameLocked(nt.Field); ok {
			nchecks = append(nchecks, ix.resolveTermPostingLocked(sf, nt.Value))
		} else {
			nchecks = append(nchecks, resolvedTermPosting{})
		}
	}
	// Sparse posting cursors: driver IDs ascend, so membership in other
	// sparse postings is a pointer advance instead of binary search.
	var postCursor [maxDirectBoolClauses]int
	var notCursor [maxDirectBoolClauses]int
	single := posts[driver].one != 0
	hasCursor := func(posts []resolvedTermPosting, cursors *[maxDirectBoolClauses]int, i int, id DocID) bool {
		r := posts[i]
		if single {
			return r.has(id)
		}
		if r.one != 0 {
			return r.one == id
		}
		if r.bm == nil {
			return false
		}
		if r.bm.isDense() {
			return r.bm.Has(id)
		}
		sp := r.bm.sparse
		c := cursors[i]
		for c < len(sp) && sp[c] < id {
			c++
		}
		cursors[i] = c
		return c < len(sp) && sp[c] == id
	}
	var accept func(id DocID, checkTerms bool) bool
	visit := func(id DocID) bool { return accept(id, true) }
	accept = func(id DocID, checkTerms bool) bool {
		if (ix.hasDeletes || ix.hasTTL) && ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if checkTerms {
			for i := range posts {
				if i != driver && !hasCursor(posts, &postCursor, i, id) {
					return true
				}
			}
			for i := range nchecks {
				if hasCursor(nchecks, &notCursor, i, id) {
					return true
				}
			}
		}
		for i := range rchecks {
			rc := &rchecks[i]
			if int(id) >= len(rc.values) || rc.exists == nil {
				return true
			}
			if rc.exists.isDense() {
				wi := int(id) >> 6
				if !rc.wordInit || rc.wordIdx != wi {
					rc.wordIdx, rc.wordInit = wi, true
					rc.word = 0
					if wi < len(rc.exists.words) {
						rc.word = rc.exists.words[wi]
					}
				}
				if rc.word&(1<<(uint(id)&63)) == 0 {
					return true
				}
			} else if !rc.exists.Has(id) {
				return true
			}
			v := rc.values[id]
			if rc.hasMin {
				if rc.minInc {
					if v < rc.min {
						return true
					}
				} else if v <= rc.min {
					return true
				}
			}
			if rc.hasMax {
				if rc.maxInc {
					if v > rc.max {
						return true
					}
				} else if v >= rc.max {
					return true
				}
			}
		}
		if !req.SkipTotal {
			total++
		}
		if id <= req.AfterDocID {
			return true
		}
		if skipped < req.Offset {
			skipped++
			return true
		}
		if len(dst) < req.Limit {
			h := Hit{ID: ix.externalID(id), DocID: id, Score: 1}
			if req.WithDocs {
				h.Doc = ix.projectLocked(id, req.Projection)
			}
			dst = append(dst, h)
		}
		return !req.SkipTotal || len(dst) < req.Limit
	}
	drv := posts[driver]
	// Specialized inline loop for the common term + range + must-not shape
	// over sparse postings: no closure calls per candidate.
	if len(posts) == 1 && len(rchecks) == 1 && len(nchecks) == 1 &&
		drv.bm != nil && !drv.bm.isDense() && nchecks[0].bm != nil && !nchecks[0].bm.isDense() &&
		!ix.hasDeletes && !ix.hasTTL {
		rc := &rchecks[0]
		notSparse := nchecks[0].bm.sparse
		nc := 0
		for _, id := range drv.bm.sparse {
			for nc < len(notSparse) && notSparse[nc] < id {
				nc++
			}
			if nc < len(notSparse) && notSparse[nc] == id {
				continue
			}
			if int(id) >= len(rc.values) {
				continue
			}
			if rc.exists != nil && rc.exists.isDense() {
				wi := int(id) >> 6
				if wi >= len(rc.exists.words) || rc.exists.words[wi]&(1<<(uint(id)&63)) == 0 {
					continue
				}
			} else if rc.exists == nil || !rc.exists.Has(id) {
				continue
			}
			v := rc.values[id]
			if rc.hasMin && (v < rc.min || !rc.minInc && v == rc.min) {
				continue
			}
			if rc.hasMax && (v > rc.max || !rc.maxInc && v == rc.max) {
				continue
			}
			if !req.SkipTotal {
				total++
			}
			if id <= req.AfterDocID {
				continue
			}
			if skipped < req.Offset {
				skipped++
				continue
			}
			if len(dst) < req.Limit {
				h := Hit{ID: ix.externalID(id), DocID: id, Score: 1}
				if req.WithDocs {
					h.Doc = ix.projectLocked(id, req.Projection)
				}
				dst = append(dst, h)
			} else if req.SkipTotal {
				break
			}
		}
		return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
	}
	if drv.bm != nil && drv.bm.isDense() && wordParallelOK(posts, nchecks, driver) {
		// Word-parallel intersection: AND other postings and ANDNOT
		// must-not postings per 64-doc word, then range-check survivors.
		for wi, word := range drv.bm.words {
			w := word
			for i := range posts {
				if i == driver || posts[i].bm == nil {
					continue
				}
				if wi < len(posts[i].bm.words) {
					w &= posts[i].bm.words[wi]
				} else {
					w = 0
				}
			}
			for i := range nchecks {
				if nchecks[i].bm != nil && wi < len(nchecks[i].bm.words) {
					w &^= nchecks[i].bm.words[wi]
				}
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				id := DocID(wi*64 + tz)
				w &^= 1 << uint(tz)
				if !accept(id, false) {
					return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
				}
			}
		}
		return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
	}
	if drv.one != 0 {
		visit(drv.one)
	} else if drv.bm != nil {
		drv.bm.Each(visit)
	}
	return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
}

func (ix *Index) termHasLocked(fi *fieldIndex, val string, id DocID) bool {
	if fi == nil {
		return false
	}
	if did, ok := fi.unique[val]; ok {
		return did == id
	}
	if did := fi.termOne[val]; did != 0 {
		return did == id
	}
	if b := fi.terms[val]; b != nil {
		return b.Has(id)
	}
	return false
}

func (ix *Index) evalContainsDirect(q Contains, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	ix.mu.RLock()
	if sf, ok := ix.fieldByNameLocked(q.Field); ok && sf.opt.Ngram {
		v := normalize(q.Value, sf.opt.Lowercase)
		n := sf.opt.MinGram
		if n <= 0 {
			n = 2
		}
		if utf8.RuneCountInString(v) == n {
			defer ix.mu.RUnlock()
			return ix.collectLocked(sf.fi.ngram[v], sf.fi.ngramOne[v], req, dst, start)
		}
	}
	ix.mu.RUnlock()
	return ix.collectFromBitmap(q.eval(ix), req, dst, start)
}

func parseCIDR4(s string) (uint32, int, bool) {
	slash := -1
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			slash = i
			break
		}
	}
	if slash <= 0 || slash == len(s)-1 {
		return 0, 0, false
	}
	ip, ok := parseIPv4(s[:slash])
	if !ok {
		return 0, 0, false
	}
	ones := 0
	for i := slash + 1; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, 0, false
		}
		ones = ones*10 + int(c-'0')
	}
	if ones < 0 || ones > 32 {
		return 0, 0, false
	}
	return ip, ones, true
}

func parseIPv4(s string) (uint32, bool) {
	var parts [4]uint32
	part, n := 0, 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == '.' {
			if n >= 4 {
				return 0, false
			}
			parts[n] = uint32(part)
			n++
			part = 0
			continue
		}
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		part = part*10 + int(c-'0')
		if part > 255 {
			return 0, false
		}
	}
	if n != 4 {
		return 0, false
	}
	return parts[0]<<24 | parts[1]<<16 | parts[2]<<8 | parts[3], true
}

func (ix *Index) evalVectorDirect(q VectorQuery, req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	dst = dst[:0]
	k := q.K
	if k <= 0 {
		k = 10
	}
	var allowed *Bitmap
	if q.Filter != nil {
		allowed = q.Filter.eval(ix)
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if ann := ix.anns[q.Field]; ann != nil {
		dst = ann.Search(q.Vector, k, q.Metric, q.EFSearch, q.Oversample, q.Exact, allowed, ix, dst, k)
	}
	total := len(dst)
	from := min(total, req.Offset)
	n := min(total-from, req.Limit)
	copy(dst, dst[from:from+n])
	dst = dst[:n]
	if req.WithDocs {
		for i := range dst {
			dst[i].Doc = ix.projectLocked(dst[i].DocID, req.Projection)
		}
	}
	return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
}

// postingIter iterates a resolved posting in DocID order.
type postingIter struct {
	one    DocID
	sparse []DocID
	words  []uint64
	idx    int
	wi     int
	bits   uint64
	cur    DocID
	ok     bool
}

func newPostingIter(r resolvedTermPosting) postingIter {
	it := postingIter{one: r.one}
	if r.bm != nil {
		if r.bm.isDense() {
			it.words = r.bm.words
		} else {
			it.sparse = r.bm.sparse
		}
	}
	it.advance()
	return it
}

func (it *postingIter) advance() {
	it.ok = false
	if it.one != 0 {
		it.cur, it.ok, it.one = it.one, true, 0
		return
	}
	if it.sparse != nil {
		if it.idx < len(it.sparse) {
			it.cur, it.ok = it.sparse[it.idx], true
			it.idx++
		}
		return
	}
	for it.wi < len(it.words) {
		if it.bits == 0 {
			it.bits = it.words[it.wi]
			if it.bits == 0 {
				it.wi++
				continue
			}
		}
		tz := bits.TrailingZeros64(it.bits)
		it.cur = DocID(it.wi*64 + tz)
		it.bits &^= 1 << uint(tz)
		if it.bits == 0 {
			it.wi++
		}
		it.ok = true
		return
	}
}

// unionSearch merges term postings in DocID order without materializing a
// dense union bitmap; total is computed by inclusion over posting counts
// and pairwise intersections for the common small-arity case.
func (ix *Index) unionSearch(req SearchRequest, dst []Hit, start int64) (Result, []Hit) {
	if q, ok := req.Query.(CIDR); ok {
		w := AcquireGroupspace()
		defer ReleaseGroupspace(w)
		bm := w.Bitmap
		base, n, valid := parseCIDR4(q.Value)
		if !valid {
			// IPv6 CIDR: scan dictionary terms that parse as IPs.
			return ix.collectFromBitmap(ix.cidrBitmap(q.Field, q.Value), req, dst, start)
		}
		mask := ^uint32(0) << uint(32-n)
		if n == 0 {
			mask = 0
		}
		lo := base & mask
		hi := lo | ^mask
		var result Result
		ix.withSortedIPv4Read(q.Field, func(pairs []ipPair) {
			left := sort.Search(len(pairs), func(i int) bool { return pairs[i].v >= lo })
			right := sort.Search(len(pairs), func(i int) bool { return pairs[i].v > hi })
			if right-left > 32 {
				bm.promote(ix.nextDocID)
			}
			for _, p := range pairs[left:right] {
				bm.AddUnsafe(p.id)
			}
			result, dst = ix.collectLocked(bm, 0, req, dst, start)
		})
		return result, dst
	}
	ix.mu.RLock()
	var postBuf [16]resolvedTermPosting
	posts := postBuf[:0]
	switch q := req.Query.(type) {
	case Terms:
		if sf, ok := ix.fieldByNameLocked(q.Field); ok {
			for _, v := range q.Values {
				posts = append(posts, ix.resolveTermPostingLocked(sf, v))
			}
		}
	case Fuzzy:
		if sf, ok := ix.fieldByNameLocked(q.Field); ok {
			value := foldString(normalize(q.Value, sf.opt.Lowercase), sf.opt.Lowercase)
			if value != "" {
				if len(sf.fi.fuzzyTerms) > 0 {
					sf.fi.eachFuzzy(value, q.Distance, q.LimitTerms, func(term string) {
						posts = append(posts, resolvedTermPosting{bm: sf.fi.terms[term], one: sf.fi.termOne[term]})
						if did := sf.fi.unique[term]; did != 0 {
							posts[len(posts)-1] = resolvedTermPosting{one: did}
						}
					})
				} else {
					ix.mu.RUnlock()
					return ix.collectFromBitmap(q.eval(ix), req, dst, start)
				}
			}
		}
	}
	// Total: exact live union count. For <=8 postings use inclusion via
	// merged iteration counting only when needed; counting during the merge
	// below is exact and avoids a second pass when the page is not full.
	// Large unions are cheaper as word-parallel dense OR than merged
	// iteration; small unions stay sparse/merged with no promotion.
	totalPostings := 0
	for _, p := range posts {
		totalPostings += p.count()
	}
	if totalPostings > 2048 {
		w := AcquireGroupspace()
		bm := w.Bitmap
		for _, p := range posts {
			if p.one != 0 {
				bm.AddUnsafe(p.one)
			} else if p.bm != nil {
				bm.OrInPlace(p.bm)
			}
		}
		result, out := ix.collectLocked(bm, 0, req, dst, start)
		ix.mu.RUnlock()
		ReleaseGroupspace(w)
		return result, out
	}
	dst = dst[:0]
	var iterBuf [16]postingIter
	iters := iterBuf[:0]
	if len(posts) > len(iterBuf) {
		iters = make([]postingIter, 0, len(posts))
	}
	for _, p := range posts {
		iters = append(iters, newPostingIter(p))
	}
	total, skipped := 0, 0
	if req.SkipTotal {
		total = -1
	}
	for {
		// smallest current id across iterators
		var minID DocID
		found := false
		for i := range iters {
			it := &iters[i]
			if it.ok && (!found || it.cur < minID) {
				minID, found = it.cur, true
			}
		}
		if !found {
			break
		}
		for i := range iters {
			it := &iters[i]
			for it.ok && it.cur == minID {
				it.advance()
			}
		}
		if ix.isDeletedOrExpiredLocked(minID) {
			continue
		}
		if !req.SkipTotal {
			total++
		}
		if minID <= req.AfterDocID {
			continue
		}
		if skipped < req.Offset {
			skipped++
			continue
		}
		if len(dst) < req.Limit {
			h := Hit{ID: ix.externalID(minID), DocID: minID, Score: 1}
			if req.WithDocs {
				h.Doc = ix.projectLocked(minID, req.Projection)
			}
			dst = append(dst, h)
		}
		if req.SkipTotal && len(dst) >= req.Limit {
			break
		}
	}
	ix.mu.RUnlock()
	return Result{Total: total, Hits: dst, Took: ix.elapsed(start)}, dst
}

func wordParallelOK(posts, nchecks []resolvedTermPosting, driver int) bool {
	for i := range posts {
		if i != driver && posts[i].one != 0 {
			return false
		}
		if i != driver && posts[i].bm != nil && !posts[i].bm.isDense() {
			return false
		}
	}
	for i := range nchecks {
		if nchecks[i].one != 0 {
			return false
		}
		if nchecks[i].bm != nil && !nchecks[i].bm.isDense() {
			return false
		}
	}
	return true
}
