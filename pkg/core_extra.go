package lookupx

import (
	"math"
	"sort"
	"strings"
)

// Suggestion is one autocomplete/spellcheck candidate with document frequency.
type Suggestion struct {
	Term string `json:"term"`
	DF   int    `json:"df"`
}

// Suggest returns dictionary terms with the given prefix, ranked by
// document frequency (then term). Works on any indexed field.
func (ix *Index) Suggest(field, prefix string, limit int) []Suggestion {
	if limit <= 0 {
		limit = 10
	}
	opt := ix.cfg.Schema.Fields[field]
	p := foldString(prefix, opt.Lowercase)
	var out []Suggestion
	ix.withTermKeys(field, func(fi *fieldIndex, keys []string) {
		start := sort.SearchStrings(keys, p)
		for i := start; i < len(keys) && strings.HasPrefix(keys[i], p); i++ {
			term := keys[i]
			df := 0
			if fi.unique[term] != 0 || fi.termOne[term] != 0 {
				df = 1
			} else if bm := fi.terms[term]; bm != nil {
				df = ix.countLiveLocked(bm)
			}
			if df > 0 {
				out = append(out, Suggestion{Term: term, DF: df})
			}
		}
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].DF != out[j].DF {
			return out[i].DF > out[j].DF
		}
		return out[i].Term < out[j].Term
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Spellcheck returns did-you-mean candidates for a term, ranked by edit
// distance then document frequency.
func (ix *Index) Spellcheck(field, term string, limit int) []Suggestion {
	if limit <= 0 {
		limit = 5
	}
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(term, opt.Lowercase)
	dist := autoFuzzyDistance(len([]rune(v)))
	if dist == 0 {
		dist = 1
	}
	type cand struct {
		Suggestion
		dist int
	}
	var cands []cand
	ix.withTermKeys(field, func(fi *fieldIndex, keys []string) {
		for _, t := range keys {
			d := damerauLevenshtein(t, v, dist)
			if d == 0 || d > dist {
				continue
			}
			df := 1
			if bm := fi.terms[t]; bm != nil {
				df = ix.countLiveLocked(bm)
			}
			cands = append(cands, cand{Suggestion{Term: t, DF: df}, d})
		}
	})
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].dist != cands[j].dist {
			return cands[i].dist < cands[j].dist
		}
		if cands[i].DF != cands[j].DF {
			return cands[i].DF > cands[j].DF
		}
		return cands[i].Term < cands[j].Term
	})
	out := make([]Suggestion, 0, min(limit, len(cands)))
	for i := 0; i < len(cands) && i < limit; i++ {
		out = append(out, cands[i].Suggestion)
	}
	return out
}

// Percolator stores queries and matches documents against them
// (reverse search), using the same schema/analysis as an index.
// It delegates to IndexedPercolator: queries are indexed by required
// terms so Match only evaluates candidate queries.
type Percolator struct {
	inner *IndexedPercolator
}

func NewPercolator(cfg Config) *Percolator {
	return &Percolator{inner: NewIndexedPercolator(cfg)}
}

func (p *Percolator) Register(id string, q Query) { p.inner.Register(id, q) }

func (p *Percolator) Unregister(id string) { p.inner.Unregister(id) }

// Match returns IDs of registered queries matching doc.
func (p *Percolator) Match(doc Document) ([]string, error) {
	return p.inner.Match(doc)
}

// LastMatchStats reports candidates evaluated vs total registered
// queries for the most recent Match (pruning evidence).
func (p *Percolator) LastMatchStats() (candidates, total int) {
	return p.inner.LastMatchStats()
}

// MoreLikeThis builds a query from the most distinctive terms of a document
// (or of an indexed document when LikeID is set).
type MoreLikeThis struct {
	Fields   []string
	Doc      Document
	LikeID   string
	MaxTerms int
	Boost    float64
}

func (ix *Index) moreLikeThisQuery(q MoreLikeThis) Query {
	doc := q.Doc
	if doc == nil && q.LikeID != "" {
		if d, ok := ix.Get(q.LikeID); ok {
			doc = d
		}
	}
	if doc == nil {
		return MatchNone{}
	}
	fields := q.Fields
	if len(fields) == 0 {
		fields = ix.globalTermFields(GlobalTerm{})
	}
	maxTerms := q.MaxTerms
	if maxTerms <= 0 {
		maxTerms = 12
	}
	type termScore struct {
		field, term string
		score       float64
	}
	var scored []termScore
	ix.mu.RLock()
	n := float64(ix.countLiveLocked(ix.live))
	for _, field := range fields {
		opt, ok := ix.cfg.Schema.Fields[field]
		if !ok || !ix.isTextField(field) {
			continue
		}
		raw, ok := doc[field]
		if !ok || raw == nil {
			continue
		}
		tf := map[string]int{}
		for _, t := range analyzeTokens(opt, valueString(raw), false) {
			tf[t.Term]++
		}
		fi := ix.fields[field]
		for term, count := range tf {
			df := 1
			if fi != nil {
				if bm := fi.terms[term]; bm != nil {
					df = ix.countLiveLocked(bm)
				}
			}
			idf := math.Log(1 + (n-float64(df)+0.5)/(float64(df)+0.5))
			scored = append(scored, termScore{field, term, float64(count) * idf})
		}
	}
	ix.mu.RUnlock()
	sort.Slice(scored, func(i, j int) bool { return scored[i].score > scored[j].score })
	if len(scored) > maxTerms {
		scored = scored[:maxTerms]
	}
	clauses := make([]Query, 0, len(scored))
	for _, ts := range scored {
		clauses = append(clauses, BoostQuery{Q: rawTerm{Field: ts.field, Value: ts.term}, Boost: ts.score})
	}
	if len(clauses) == 0 {
		return MatchNone{}
	}
	return Bool{Should: clauses, MinShouldMatch: 1}
}

func (q MoreLikeThis) eval(ix *Index) *Bitmap {
	bm := ix.moreLikeThisQuery(q).eval(ix)
	if q.LikeID != "" {
		ix.mu.RLock()
		if did, ok := ix.extToDoc[q.LikeID]; ok {
			bm.Remove(did)
		}
		ix.mu.RUnlock()
	}
	return bm
}

// HybridSearch fuses lexical and vector results with Reciprocal Rank Fusion.
// rrfK <= 0 uses the standard 60.
func (ix *Index) HybridSearch(lexical SearchRequest, vector VectorQuery, rrfK int, limit int) Result {
	if rrfK <= 0 {
		rrfK = 60
	}
	if limit <= 0 {
		limit = 20
	}
	window := limit * 4
	if window < 100 {
		window = 100
	}
	lexReq := lexical
	lexReq.Limit = window
	lexReq.Offset = 0
	lexRes := ix.Search(lexReq)
	vecReq := SearchRequest{Query: vector, Limit: window}
	vecRes := ix.Search(vecReq)
	scores := map[DocID]float64{}
	ids := map[DocID]string{}
	docs := map[DocID]Document{}
	for rank, h := range lexRes.Hits {
		scores[h.DocID] += 1.0 / float64(rrfK+rank+1)
		ids[h.DocID] = h.ID
		if h.Doc != nil {
			docs[h.DocID] = h.Doc
		}
	}
	for rank, h := range vecRes.Hits {
		scores[h.DocID] += 1.0 / float64(rrfK+rank+1)
		ids[h.DocID] = h.ID
		if h.Doc != nil {
			docs[h.DocID] = h.Doc
		}
	}
	ranked := make([]scoredDoc, 0, len(scores))
	for id, s := range scores {
		ranked = append(ranked, scoredDoc{id: id, score: s})
	}
	sort.Slice(ranked, func(i, j int) bool { return globalRankBetter(ranked[i], ranked[j]) })
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	hits := make([]Hit, 0, len(ranked))
	ix.mu.RLock()
	for _, r := range ranked {
		h := Hit{ID: ids[r.id], DocID: r.id, Score: r.score, Doc: docs[r.id]}
		if lexical.WithDocs && h.Doc == nil {
			h.Doc = ix.projectLocked(r.id, lexical.Projection)
		}
		hits = append(hits, h)
	}
	ix.mu.RUnlock()
	return Result{Total: len(scores), Hits: hits}
}

// VectorRecall measures ANN recall@k against exact search for one query.
func (ix *Index) VectorRecall(field string, q []float64, k int, metric string) float64 {
	if k <= 0 {
		k = 10
	}
	exact := ix.Search(SearchRequest{Query: VectorQuery{Field: field, Vector: q, K: k, Metric: metric, Exact: true}, Limit: k})
	ann := ix.Search(SearchRequest{Query: VectorQuery{Field: field, Vector: q, K: k, Metric: metric}, Limit: k})
	if len(exact.Hits) == 0 {
		return 1
	}
	want := map[DocID]bool{}
	for _, h := range exact.Hits {
		want[h.DocID] = true
	}
	hit := 0
	for _, h := range ann.Hits {
		if want[h.DocID] {
			hit++
		}
	}
	return float64(hit) / float64(len(exact.Hits))
}
