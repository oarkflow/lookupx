package lookupx

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// FunctionScore wraps a query and adjusts its score by a numeric field:
// score * (Factor * fieldValue) for Modifier "field_value_factor", or a
// decay around Origin for Modifier "decay" (score / (1+|value-Origin|/Scale)).
type FunctionScore struct {
	Q        Query
	Field    string
	Modifier string
	Factor   float64
	Origin   float64
	Scale    float64
	Boost    float64
}

func (q FunctionScore) eval(ix *Index) *Bitmap {
	if q.Q == nil {
		return NewBitmap()
	}
	return q.Q.eval(ix)
}

type scoreClause struct {
	field string
	terms []string // alternatives (synonyms); score is the max
	boost float64
	// vector clause
	isVector bool
	vec      []float64
	metric   string
	// geo clause
	isGeo  bool
	lat    float64
	lon    float64
	radius float64
}

type scorePlan struct {
	clauses   []scoreClause
	constant  *float64
	scale     float64
	dismax    []*scorePlan
	tieBreak  float64
	boostNeg  *scorePlan
	negFactor float64
	negQuery  Query
	fn        *FunctionScore
	base      *scorePlan
}

func (ix *Index) fieldBoost(field string) float64 {
	if b := ix.cfg.Schema.Fields[field].Boost; b > 0 {
		return b
	}
	return 1
}

func (ix *Index) bm25Params(field string) (k1, b float64) {
	k1, b = 1.2, 0.75
	if ix.cfg.BM25K1 != nil {
		k1 = *ix.cfg.BM25K1
	}
	if ix.cfg.BM25B != nil {
		b = *ix.cfg.BM25B
	}
	opt := ix.cfg.Schema.Fields[field]
	if opt.BM25K1 != nil {
		k1 = *opt.BM25K1
	}
	if opt.BM25B != nil {
		b = *opt.BM25B
	}
	return k1, b
}

func (ix *Index) isTextField(field string) bool {
	opt, ok := ix.cfg.Schema.Fields[field]
	return ok && (opt.Kind == FieldText || opt.Indexed && opt.Kind != FieldKeyword && opt.Kind != FieldBool)
}

// buildScorePlan collects BM25 clauses from a query tree. Filter/MustNot
// clauses and pure keyword/range predicates contribute no score.
func (ix *Index) buildScorePlan(q Query, boost float64) *scorePlan {
	if boost == 0 {
		boost = 1
	}
	plan := &scorePlan{scale: boost}
	addGroups := func(field string, groups [][]string, b float64) {
		for _, g := range groups {
			plan.clauses = append(plan.clauses, scoreClause{field: field, terms: g, boost: b * ix.fieldBoost(field)})
		}
	}
	switch v := q.(type) {
	case Term:
		if ix.isTextField(v.Field) {
			addGroups(v.Field, ix.matchGroups(v.Field, v.Value), boost)
		}
	case rawTerm:
		if ix.isTextField(v.Field) {
			plan.clauses = append(plan.clauses, scoreClause{field: v.Field, terms: []string{v.Value}, boost: boost * ix.fieldBoost(v.Field)})
		}
	case Terms:
		if ix.isTextField(v.Field) {
			for _, val := range v.Values {
				addGroups(v.Field, ix.matchGroups(v.Field, val), boost)
			}
		}
	case Match:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		addGroups(v.Field, ix.matchGroups(v.Field, v.Text), b)
	case MultiMatch:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		for _, f := range v.Fields {
			fb := b
			if v.FieldBoosts != nil && v.FieldBoosts[f] > 0 {
				fb *= v.FieldBoosts[f]
			}
			addGroups(f, ix.matchGroups(f, v.Text), fb)
		}
	case GlobalTerm:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		for _, word := range v.Words {
			for _, f := range ix.globalTermFields(v) {
				opt := ix.cfg.Schema.Fields[f]
				if opt.Kind != FieldText && opt.Kind != FieldKeyword && opt.Kind != FieldBool {
					continue
				}
				if ix.isTextField(f) {
					addGroups(f, positionGroups(analyzeQueryTokens(opt, word)), b)
				} else {
					plan.clauses = append(plan.clauses, scoreClause{field: f, terms: []string{normalizeStringByKind(ix.specialOf(f), word, opt.Lowercase)}, boost: b * ix.fieldBoost(f)})
				}
				if v.Fuzzy && opt.Fuzzy {
					// Match the partition-corpus scorer: fuzzy expansions
					// contribute 0.8x, exact term is not double-counted.
					for _, c := range ix.fuzzyClauseOpts(f, word, fuzzyOptions{dist: 1, limit: 128, transpositions: true, noScoreDecay: true}, b*0.8) {
						if len(c.terms) == 1 && c.terms[0] == foldString(word, opt.Lowercase) {
							continue
						}
						plan.clauses = append(plan.clauses, c)
					}
				}
			}
		}
	case Phrase:
		opt := ix.cfg.Schema.Fields[v.Field]
		addGroups(v.Field, positionGroups(analyzeQueryTokens(opt, v.Value)), boost)
	case Proximity:
		for _, t := range v.Terms {
			opt := ix.cfg.Schema.Fields[v.Field]
			addGroups(v.Field, positionGroups(analyzeQueryTokens(opt, t)), boost)
		}
	case Fuzzy:
		plan.clauses = append(plan.clauses, ix.fuzzyClause(v.Field, v.Value, v.Distance, v.LimitTerms, boost)...)
	case FuzzyMatch:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		plan.clauses = append(plan.clauses, ix.fuzzyClauseOpts(v.Field, v.Value, fuzzyOptions{
			dist: v.Distance, limit: v.LimitTerms, prefixLen: v.PrefixLength,
			auto: v.Auto, transpositions: !v.NoTranspositions,
		}, b)...)
	case Prefix:
		if ix.isTextField(v.Field) {
			plan.clauses = append(plan.clauses, ix.prefixClause(v.Field, v.Value, boost)...)
		}
	case Contains:
		if ix.isTextField(v.Field) {
			plan.clauses = append(plan.clauses, ix.containsClause(v.Field, v.Value, boost)...)
		}
	case Wildcard:
		if ix.isTextField(v.Field) {
			opt := ix.cfg.Schema.Fields[v.Field]
			pat := foldString(v.Pattern, opt.Lowercase)
			for _, t := range ix.dictTermsMatching(v.Field, func(t string) bool { return wildcardMatch(pat, t) }, 64) {
				plan.clauses = append(plan.clauses, scoreClause{field: v.Field, terms: []string{t}, boost: boost * ix.fieldBoost(v.Field)})
			}
		}
	case Regexp:
		if ix.isTextField(v.Field) {
			for _, t := range ix.dictTermsMatching(v.Field, regexpMatcher(v.Pattern), 64) {
				plan.clauses = append(plan.clauses, scoreClause{field: v.Field, terms: []string{t}, boost: boost * ix.fieldBoost(v.Field)})
			}
		}
	case QueryString:
		return ix.buildScorePlan(v.parse(), boost)
	case Bool:
		for _, c := range v.Must {
			plan.merge(ix.buildScorePlan(c, boost))
		}
		for _, c := range v.Should {
			plan.merge(ix.buildScorePlan(c, boost))
		}
	case And:
		for _, c := range v {
			plan.merge(ix.buildScorePlan(c, boost))
		}
	case Or:
		for _, c := range v {
			plan.merge(ix.buildScorePlan(c, boost))
		}
	case BoostQuery:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		return ix.buildScorePlan(v.Q, b)
	case ConstantScore:
		c := v.Score
		if c == 0 {
			c = 1
		}
		plan.constant = &c
	case DisMax:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		plan.scale = b
		plan.tieBreak = v.TieBreaker
		for _, c := range v.Queries {
			plan.dismax = append(plan.dismax, ix.buildScorePlan(c, 1))
		}
	case Boosting:
		plan.base = ix.buildScorePlan(v.Positive, boost)
		plan.boostNeg = ix.buildScorePlan(v.Negative, 1)
		plan.negQuery = v.Negative
		plan.negFactor = v.NegativeBoost
		if plan.negFactor == 0 {
			plan.negFactor = 0.5
		}
	case FunctionScore:
		b := boost
		if v.Boost > 0 {
			b *= v.Boost
		}
		plan.scale = b
		fn := v
		plan.fn = &fn
		plan.base = ix.buildScorePlan(v.Q, 1)
	case VectorQuery:
		plan.clauses = append(plan.clauses, scoreClause{field: v.Field, boost: boost, isVector: true, vec: v.Vector, metric: v.Metric})
	case GeoDistance:
		plan.clauses = append(plan.clauses, scoreClause{field: v.Field, boost: boost, isGeo: true, lat: v.Lat, lon: v.Lon, radius: v.RadiusKm})
	case latestPerGroupQuery:
		return ix.buildScorePlan(v.Candidate, boost)
	case MoreLikeThis:
		return ix.buildScorePlan(ix.moreLikeThisQuery(v), boost)
	case ExplainQuery:
		return ix.buildScorePlan(v.Q, boost)
	}
	return plan
}

func (p *scorePlan) merge(other *scorePlan) {
	if other == nil {
		return
	}
	if other.constant != nil || len(other.dismax) > 0 || other.fn != nil || other.boostNeg != nil {
		// Nested special plans inside Bool/And/Or: flatten their clauses;
		// constant/dismax semantics apply at the top level only.
		if other.base != nil {
			p.merge(other.base)
		}
		for _, d := range other.dismax {
			p.merge(d)
		}
	}
	p.clauses = append(p.clauses, other.clauses...)
}

func (p *scorePlan) hasScore() bool {
	return p != nil && (len(p.clauses) > 0 || p.constant != nil || len(p.dismax) > 0 ||
		p.fn != nil && p.base.hasScore() || p.boostNeg != nil && p.base.hasScore())
}

func (p *scorePlan) flat() bool {
	return p.constant == nil && len(p.dismax) == 0 && p.fn == nil && p.boostNeg == nil
}

// --- resolved clauses (postings/statistics hoisted out of the doc loop) ---

type resolvedTerm struct {
	term     string
	fi       *fieldIndex
	bm       *Bitmap
	one      DocID
	idf      float64
	avgdl    float64
	k1, b    float64
	extra    map[DocID]uint16
	pos      map[DocID][]uint32
	blockMax []float32
	lastTF   float64
	lastDL   float64
	lastNorm float64
}

type resolvedClause struct {
	field    string
	alts     []resolvedTerm
	boost    float64
	isVector bool
	vec      []float64
	metric   string
	isGeo    bool
	lat, lon float64
	radius   float64
}

const scoreBlockSize = 128

func (ix *Index) resolveClause(c scoreClause, n float64) resolvedClause {
	rc := resolvedClause{field: c.field, boost: c.boost, isVector: c.isVector, vec: c.vec,
		metric: c.metric, isGeo: c.isGeo, lat: c.lat, lon: c.lon, radius: c.radius}
	if c.isVector || c.isGeo {
		return rc
	}
	fi := ix.fields[c.field]
	if fi == nil {
		return rc
	}
	k1, b := ix.bm25Params(c.field)
	avgdl := 1.0
	if docs := fi.exists.Count(); docs > 0 && fi.totalTokens > 0 {
		avgdl = float64(fi.totalTokens) / float64(docs)
	}
	for _, term := range c.terms {
		rt := resolvedTerm{term: term, fi: fi, avgdl: avgdl, k1: k1, b: b,
			extra: fi.extraTF[term], pos: fi.positions[term]}
		df := 0
		if did := fi.unique[term]; did != 0 {
			rt.one, df = did, 1
		} else if did := fi.termOne[term]; did != 0 {
			rt.one, df = did, 1
		} else if bm := fi.terms[term]; bm != nil {
			rt.bm = bm
			df = ix.countLiveLocked(bm)
		}
		if df == 0 {
			continue
		}
		rt.idf = math.Log(1 + (n-float64(df)+0.5)/(float64(df)+0.5))
		rc.alts = append(rc.alts, rt)
	}
	return rc
}

func (rt *resolvedTerm) tfNorm(id DocID) float64 {
	tf := 1.0
	if len(rt.extra) > 0 {
		if v := rt.extra[id]; v > 1 {
			tf = float64(v)
		}
	}
	if tf == 1 && len(rt.pos) > 0 {
		if p := rt.pos[id]; len(p) > 0 {
			tf = float64(len(p))
		}
	}
	dl := 1.0
	if int(id) < len(rt.fi.docLengths) && rt.fi.docLengths[id] > 0 {
		dl = float64(rt.fi.docLengths[id])
	}
	if tf == rt.lastTF && dl == rt.lastDL && rt.lastNorm != 0 {
		return rt.lastNorm
	}
	norm := tf * (rt.k1 + 1) / (tf + rt.k1*(1-rt.b+rt.b*dl/rt.avgdl))
	rt.lastTF, rt.lastDL, rt.lastNorm = tf, dl, norm
	return norm
}

func (rt *resolvedTerm) contains(id DocID) bool {
	if rt.one != 0 {
		return rt.one == id
	}
	return rt.bm != nil && rt.bm.Has(id)
}

func (rc *resolvedClause) score(ix *Index, id DocID) float64 {
	if rc.isVector {
		if v, ok := ix.vectors[rc.field][id]; ok {
			switch normalizeVectorMetric(rc.metric) {
			case "l2":
				return rc.boost * l2(rc.vec, v)
			case "dot":
				return rc.boost * dot(rc.vec, v)
			default:
				return rc.boost * cosine(rc.vec, v)
			}
		}
		return 0
	}
	if rc.isGeo {
		if p, ok := ix.geoPointLocked(rc.field, id); ok {
			d := haversineKm(rc.lat, rc.lon, p.lat, p.lon)
			return rc.boost / (1 + d)
		}
		return 0
	}
	best := 0.0
	for i := range rc.alts {
		rt := &rc.alts[i]
		if rt.contains(id) {
			if s := rc.boost * rt.idf * rt.tfNorm(id); s > best {
				best = s
			}
		}
	}
	return best
}

// blockBound returns an upper bound on this clause's contribution for docs
// in the given 128-doc block, using cached per-term block maxima.
func (rc *resolvedClause) blockBound(ix *Index, block int) float64 {
	if rc.isVector || rc.isGeo {
		return math.Inf(1)
	}
	best := 0.0
	for i := range rc.alts {
		rt := &rc.alts[i]
		bm := rt.blockMaxima(ix)
		if block < len(bm) && rt.idf*float64(bm[block]) > best {
			best = rt.idf * float64(bm[block])
		}
	}
	return rc.boost * best
}

func (rt *resolvedTerm) blockMaxima(ix *Index) []float32 {
	if rt.blockMax != nil {
		return rt.blockMax
	}
	fi := rt.fi
	fi.blockCacheMu.RLock()
	if fi.blockCache != nil && fi.blockCacheGen == fi.gen {
		if cached, ok := fi.blockCache[rt.term]; ok {
			fi.blockCacheMu.RUnlock()
			rt.blockMax = cached
			return cached
		}
	}
	fi.blockCacheMu.RUnlock()
	nBlocks := int(ix.nextDocID)/scoreBlockSize + 1
	out := make([]float32, nBlocks)
	visit := func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		s := float32(rt.tfNorm(id)) // idf-free; blockBound multiplies idf
		if blk := int(id) / scoreBlockSize; blk < len(out) && s > out[blk] {
			out[blk] = s
		}
		return true
	}
	if rt.one != 0 {
		visit(rt.one)
	} else if rt.bm != nil {
		rt.bm.Each(visit)
	}
	rt.blockMax = out
	fi.blockCacheMu.Lock()
	if fi.blockCache == nil || fi.blockCacheGen != fi.gen {
		fi.blockCache = map[string][]float32{}
		fi.blockCacheGen = fi.gen
	}
	if len(fi.blockCache) < 4096 {
		fi.blockCache[rt.term] = out
	}
	fi.blockCacheMu.Unlock()
	return out
}

type resolvedPlan struct {
	plan     *scorePlan
	clauses  []resolvedClause
	dismax   []*resolvedPlan
	base     *resolvedPlan
	neg      *resolvedPlan
	negMatch *Bitmap
}

func (ix *Index) resolvePlan(p *scorePlan, n float64) *resolvedPlan {
	rp := &resolvedPlan{plan: p}
	for _, c := range p.clauses {
		rp.clauses = append(rp.clauses, ix.resolveClause(c, n))
	}
	for _, d := range p.dismax {
		rp.dismax = append(rp.dismax, ix.resolvePlan(d, n))
	}
	if p.base != nil {
		rp.base = ix.resolvePlan(p.base, n)
	}
	if p.boostNeg != nil {
		rp.neg = ix.resolvePlan(p.boostNeg, n)
		if p.negQuery != nil {
			rp.negMatch = p.negQuery.eval(ix)
		}
	}
	return rp
}

func (rp *resolvedPlan) score(ix *Index, id DocID) float64 {
	p := rp.plan
	if p.constant != nil {
		return p.scale * *p.constant
	}
	if len(rp.dismax) > 0 {
		best, sum := 0.0, 0.0
		for _, d := range rp.dismax {
			s := d.score(ix, id)
			sum += s
			if s > best {
				best = s
			}
		}
		return p.scale * (best + p.tieBreak*(sum-best))
	}
	if p.fn != nil {
		base := rp.base.score(ix, id)
		v, ok := ix.numericValueLocked(p.fn.Field, id)
		if !ok {
			if mv := ix.multiNums[p.fn.Field][id]; len(mv) > 0 {
				v, ok = mv[0], true
			}
		}
		if !ok {
			return p.scale * base
		}
		switch p.fn.Modifier {
		case "decay":
			scale := p.fn.Scale
			if scale <= 0 {
				scale = 1
			}
			return p.scale * base / (1 + math.Abs(v-p.fn.Origin)/scale)
		default: // field_value_factor
			factor := p.fn.Factor
			if factor == 0 {
				factor = 1
			}
			return p.scale * base * factor * v
		}
	}
	if p.boostNeg != nil {
		base := rp.base.score(ix, id)
		if rp.negMatch != nil && rp.negMatch.Has(id) {
			base *= p.negFactor
		}
		return base
	}
	sum := 0.0
	for i := range rp.clauses {
		sum += rp.clauses[i].score(ix, id)
	}
	return p.scale * sum
}

func (rp *resolvedPlan) explain(ix *Index, id DocID) string {
	var b strings.Builder
	total := rp.score(ix, id)
	fmt.Fprintf(&b, "score=%.6f", total)
	var walk func(r *resolvedPlan, depth int)
	walk = func(r *resolvedPlan, depth int) {
		indent := strings.Repeat("  ", depth+1)
		if r.plan.constant != nil {
			fmt.Fprintf(&b, "\n%sconstant=%.4f", indent, *r.plan.constant)
		}
		for i := range r.clauses {
			rc := &r.clauses[i]
			if rc.isVector {
				fmt.Fprintf(&b, "\n%svector(%s) contribution=%.6f", indent, rc.field, rc.score(ix, id))
				continue
			}
			if rc.isGeo {
				fmt.Fprintf(&b, "\n%sgeo(%s) contribution=%.6f", indent, rc.field, rc.score(ix, id))
				continue
			}
			for j := range rc.alts {
				rt := &rc.alts[j]
				if !rt.contains(id) {
					continue
				}
				tf := 1.0
				if rt.extra != nil && rt.extra[id] > 1 {
					tf = float64(rt.extra[id])
				} else if rt.pos != nil && len(rt.pos[id]) > 0 {
					tf = float64(len(rt.pos[id]))
				}
				dl := 1.0
				if int(id) < len(rt.fi.docLengths) && rt.fi.docLengths[id] > 0 {
					dl = float64(rt.fi.docLengths[id])
				}
				fmt.Fprintf(&b, "\n%s%s:%s idf=%.4f tf=%.0f dl=%.0f avgdl=%.2f k1=%.2f b=%.2f boost=%.2f contribution=%.6f",
					indent, rc.field, rt.term, rt.idf, tf, dl, rt.avgdl, rt.k1, rt.b, rc.boost,
					rc.boost*rt.idf*rt.tfNorm(id))
			}
		}
		for _, d := range r.dismax {
			walk(d, depth+1)
		}
		if r.base != nil {
			walk(r.base, depth+1)
		}
	}
	walk(rp, 0)
	return b.String()
}

// highlightTerms collects the analyzed terms to mark for a plan.
func (rp *resolvedPlan) highlightTerms() map[string][]string {
	out := map[string][]string{}
	var walk func(r *resolvedPlan)
	walk = func(r *resolvedPlan) {
		for i := range r.clauses {
			rc := &r.clauses[i]
			for j := range rc.alts {
				out[rc.field] = append(out[rc.field], rc.alts[j].term)
			}
		}
		for _, d := range r.dismax {
			walk(d)
		}
		if r.base != nil {
			walk(r.base)
		}
	}
	walk(rp)
	return out
}

// maxScorePage proves a page is final when its first hits all attain
// the sum of the per-term maxima. DocID order then resolves every tie.
// This is common for short titles and filtered autocomplete. On the
// first lower score we fall back to the regular competitive heap.
func (ix *Index) maxScorePage(rp *resolvedPlan, candidates *Bitmap, keep int) []scoredDoc {
	if !rp.accumulable() || len(rp.clauses) > 4 || rp.plan.scale <= 0 {
		return nil
	}
	var peaks [4]float64
	bound := 0.0
	for i := range rp.clauses {
		rc := &rp.clauses[i]
		rt := &rc.alts[0]
		if rc.boost <= 0 || rt.idf <= 0 {
			return nil
		}
		_, peak := rt.blockMaxNorms(ix)
		peaks[i] = peak
		bound += rc.boost * rt.idf * peak
	}
	bound *= rp.plan.scale
	var page []scoredDoc
	candidates.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		// All weights are positive. Require each term to attain its
		// exact maximum before skipping the rest of the candidates.
		for i := range rp.clauses {
			rt := &rp.clauses[i].alts[0]
			if !rt.contains(id) || rt.tfNorm(id) != peaks[i] {
				return false
			}
		}
		if page == nil {
			page = make([]scoredDoc, 0, keep)
		}
		page = append(page, scoredDoc{id: id, score: bound})
		return len(page) < keep
	})
	if len(page) == keep {
		return page
	}
	return nil
}

// scoreCandidates scores the candidate bitmap with block-max pruning and
// returns the top-keep hits in rank order plus the live total. Caller holds
// at least the read lock.
func (ix *Index) scoreTopK(rp *resolvedPlan, candidates *Bitmap, keep int, after *searchAfterCursor) ([]scoredDoc, int) {
	// Large candidate sets: block-ordered exact pruning first, then
	// single-pass accumulation; small sets keep the block-max path.
	total := ix.countLiveLocked(candidates)
	if after == nil && keep > 0 && keep <= 256 && total >= 4*keep && total >= 256 {
		if page := ix.maxScorePage(rp, candidates, keep); page != nil {
			return page, total
		}
	}
	if total > 8192 {
		if heap, _, ok := ix.scoreTopKBlockOrdered(rp, candidates, keep, after, total); ok {
			return heap, total
		}
		if heap, _, ok := ix.scoreTopKAccumulated(rp, candidates, keep, after, total); ok {
			return heap, total
		}
	}
	if keep <= 0 {
		return nil, total
	}
	heap := make([]scoredDoc, 0, min(keep, 1024))
	consider := func(id DocID) {
		if ix.isDeletedOrExpiredLocked(id) {
			return
		}
		score := rp.score(ix, id)
		if after != nil && !after.before(score, id) {
			return
		}
		cand := scoredDoc{id: id, score: score}
		if len(heap) < keep {
			heap = globalTopKPush(heap, cand)
		} else if globalRankBetter(cand, heap[0]) {
			globalTopKReplaceWorst(heap, cand)
		}
	}
	if rp.plan.flat() && len(rp.clauses) > 0 {
		// Block-max pruning: skip 128-doc blocks whose upper bound cannot
		// displace the current worst retained hit.
		bounds := make([]float64, 0, 64)
		blockBound := func(block int) float64 {
			for len(bounds) <= block {
				bounds = append(bounds, -1)
			}
			if bounds[block] < 0 {
				sum := 0.0
				for i := range rp.clauses {
					sum += rp.clauses[i].blockBound(ix, block)
				}
				bounds[block] = rp.plan.scale * sum
			}
			return bounds[block]
		}
		ix.eachCandidateBlock(candidates, func(block int, ids []DocID) {
			if len(heap) >= keep {
				bound := blockBound(block)
				// float32 block maxima may round a hair above the true
				// score; a tied block starting after the worst retained
				// doc cannot displace it (docID tie-break).
				if bound <= heap[0].score || bound <= heap[0].score*(1+1e-6) && DocID(block*scoreBlockSize) > heap[0].id {
					return
				}
			}
			for _, id := range ids {
				consider(id)
			}
		})
	} else {
		candidates.Each(func(id DocID) bool { consider(id); return true })
	}
	sort.Slice(heap, func(i, j int) bool { return globalRankBetter(heap[i], heap[j]) })
	return heap, total
}

// eachCandidateBlock visits candidate IDs grouped by 128-doc block in
// increasing order without materializing the whole set.
func (ix *Index) eachCandidateBlock(bm *Bitmap, fn func(block int, ids []DocID)) {
	if bm == nil {
		return
	}
	var buf [scoreBlockSize]DocID
	curBlock := -1
	n := 0
	flush := func() {
		if n > 0 {
			fn(curBlock, buf[:n])
			n = 0
		}
	}
	bm.Each(func(id DocID) bool {
		blk := int(id) / scoreBlockSize
		if blk != curBlock {
			flush()
			curBlock = blk
		}
		buf[n] = id
		n++
		if n == scoreBlockSize {
			flush()
			curBlock = blk // same block may continue after a full buffer
		}
		return true
	})
	flush()
}

// queryMayScore is an allocation-free check for whether a query can produce
// BM25/function scores, so exact keyword fast paths never build a plan.
func (ix *Index) queryMayScore(q Query) bool {
	switch v := q.(type) {
	case Term:
		return ix.isTextField(v.Field)
	case rawTerm:
		return ix.isTextField(v.Field)
	case Terms:
		return ix.isTextField(v.Field)
	case Phrase:
		return true
	case Proximity:
		return true
	case GlobalTerm, Match, MultiMatch, QueryString, ConstantScore, DisMax,
		Boosting, FunctionScore, MoreLikeThis, VectorQuery, GeoDistance:
		return true
	case Fuzzy:
		return ix.isTextField(v.Field)
	case FuzzyMatch, Wildcard, Regexp:
		return true
	case Prefix:
		return ix.isTextField(v.Field)
	case Contains:
		return ix.isTextField(v.Field)
	case BoostQuery:
		return ix.queryMayScore(v.Q)
	case ExplainQuery:
		return ix.queryMayScore(v.Q)
	case Bool:
		for _, clauses := range [2][]Query{v.Must, v.Should} {
			for _, c := range clauses {
				if ix.queryMayScore(c) {
					return true
				}
			}
		}
		return false
	case And:
		for _, c := range v {
			if ix.queryMayScore(c) {
				return true
			}
		}
	case Or:
		for _, c := range v {
			if ix.queryMayScore(c) {
				return true
			}
		}
	}
	return false
}
