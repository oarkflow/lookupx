package lookupx

import (
	"math"
	"strings"
	"sync"
)

type annNode struct {
	doc    DocID
	vec    []float32
	norm   float32
	neigh  []uint32   // level-0 links
	level  int        // HNSW level of this node
	upper  [][]uint32 // upper[level-1] = links at that level
	qvec   []int8     // int8 scalar quantization of vec
	qscale float32
}

type annCandidate struct {
	idx   uint32
	doc   DocID
	score float32
}

type annWorkspace struct {
	visited []uint32
	mark    uint32
	front   []annCandidate
	top     []annCandidate
	result  []annCandidate
	query   []float32
}

// VectorANN is a dependency-free multi-level HNSW graph for low-latency
// vector retrieval. Searches are concurrent; mutations are exclusive. Query
// workspaces are pooled so steady-state search avoids heap allocation.
type VectorANN struct {
	mu             sync.RWMutex
	M              int
	EFConstruction int
	EFSearch       int
	Dim            int
	Metric         string
	nodes          []annNode
	docIndex       map[DocID]uint32
	docIdx         []int32 // docID -> node index, -1 absent (filtered scan)
	entry          uint32
	maxLevel       int
	rngState       uint64
	pool           sync.Pool
	insertVisited  []uint32
	insertMark     uint32
	insertFront    []annCandidate
	insertTop      []annCandidate
	insertResult   []annCandidate
}

func newVectorANNWithOptions(opt FieldOptions, capHint int) *VectorANN {
	if capHint < 1 {
		capHint = 1
	}
	metric := normalizeVectorMetric(opt.VectorMetric)
	m := opt.VectorM
	if m <= 0 {
		m = 16
	}
	if m < 4 {
		m = 4
	}
	if m > 64 {
		m = 64
	}
	efc := opt.VectorEFConstruction
	if efc <= 0 {
		efc = maxInt(64, m*4)
	}
	if efc < m {
		efc = m
	}
	efs := opt.VectorEFSearch
	if efs <= 0 {
		efs = 64
	}
	a := &VectorANN{M: m, EFConstruction: efc, EFSearch: efs, Dim: opt.Dim, Metric: metric,
		nodes: make([]annNode, 0, capHint), docIndex: make(map[DocID]uint32, capHint), entry: ^uint32(0),
		insertVisited: make([]uint32, capHint+1), insertFront: make([]annCandidate, 0, efc*2),
		insertTop: make([]annCandidate, 0, efc*2), insertResult: make([]annCandidate, 0, m)}
	a.pool.New = func() any {
		return &annWorkspace{
			visited: make([]uint32, capHint+1), front: make([]annCandidate, 0, efs*2),
			top: make([]annCandidate, 0, efs*2), result: make([]annCandidate, 0, 64),
			query: make([]float32, 0, maxInt(opt.Dim, 128)),
		}
	}
	return a
}

func normalizeVectorMetric(metric string) string {
	switch strings.ToLower(metric) {
	case "l2", "euclidean":
		return "l2"
	case "cos", "cosine", "":
		return "cosine"
	case "dot", "inner_product", "ip":
		return "dot"
	default:
		return "cosine"
	}
}

// Add inserts or replaces a vector. Vectors with a dimension different from the
// configured field dimension are rejected. Replacement preserves graph links.
func (a *VectorANN) Add(doc DocID, v []float64) {
	if a == nil || len(v) == 0 || (a.Dim > 0 && len(v) != a.Dim) {
		return
	}
	fv, norm := vector32(v)
	qv, qs := quantizeInt8(fv)
	a.mu.Lock()
	defer a.mu.Unlock()
	if old, ok := a.docIndex[doc]; ok {
		a.nodes[old].vec, a.nodes[old].norm = fv, norm
		a.nodes[old].qvec, a.nodes[old].qscale = qv, qs
		return
	}
	idx := uint32(len(a.nodes))
	for DocID(len(a.docIdx)) <= doc {
		a.docIdx = append(a.docIdx, -1)
	}
	a.docIdx[doc] = int32(idx)
	node := annNode{doc: doc, vec: fv, norm: norm, qvec: qv, qscale: qs, level: a.randomLevel()}
	if len(a.nodes) == 0 {
		a.entry = idx
		a.maxLevel = node.level
		a.docIndex[doc] = idx
		a.nodes = append(a.nodes, node)
		if node.level > 0 {
			a.nodes[idx].upper = make([][]uint32, node.level)
		}
		return
	}
	candidates := a.insertNeighborsLocked(fv, norm)
	node.neigh = make([]uint32, len(candidates))
	for i, c := range candidates {
		node.neigh[i] = c.idx
	}
	a.docIndex[doc] = idx
	a.nodes = append(a.nodes, node)
	for _, c := range candidates {
		ns := append(a.nodes[c.idx].neigh, idx)
		a.nodes[c.idx].neigh = a.pruneNeighborsLocked(c.idx, ns)
	}
	a.linkUpperLocked(idx, fv, norm)
}

// insertNeighborsLocked selects neighbors for a new vector using the existing
// proximity graph instead of a full scan. Small indexes still use an exact scan
// to bootstrap graph quality; larger indexes use EFConstruction to bound insert
// cost to roughly O(EFConstruction*M) instead of O(N).
func (a *VectorANN) insertNeighborsLocked(fv []float32, norm float32) []annCandidate {
	a.insertResult = a.insertResult[:0]
	if len(a.nodes) <= a.M*2 || a.entry == ^uint32(0) {
		for i := range a.nodes {
			sc := scoreVector(a.Metric, fv, norm, a.nodes[i].vec, a.nodes[i].norm)
			a.insertResult = insertTop(a.insertResult, annCandidate{idx: uint32(i), doc: a.nodes[i].doc, score: sc}, a.M*2)
		}
		return a.insertResult
	}
	ef := a.EFConstruction
	if ef <= 0 {
		ef = maxInt(64, a.M*4)
	}
	if ef > len(a.nodes) {
		ef = len(a.nodes)
	}
	if len(a.insertVisited) < len(a.nodes) {
		a.insertVisited = make([]uint32, len(a.nodes))
	}
	a.insertMark++
	if a.insertMark == 0 {
		clear(a.insertVisited)
		a.insertMark = 1
	}
	a.insertFront = a.insertFront[:0]
	a.insertTop = a.insertTop[:0]
	entry := a.greedyDescend(fv, norm, a.Metric, a.entry)
	es := scoreVector(a.Metric, fv, norm, a.nodes[entry].vec, a.nodes[entry].norm)
	seed := annCandidate{idx: entry, doc: a.nodes[entry].doc, score: es}
	a.insertFront = heapPushFront(a.insertFront, seed)
	a.insertTop = heapPushTop(a.insertTop, seed)
	a.insertVisited[entry] = a.insertMark
	maxSteps := maxInt(ef*8, 64)
	for steps := 0; len(a.insertFront) > 0 && steps < maxSteps; steps++ {
		var cur annCandidate
		a.insertFront, cur = heapPopFront(a.insertFront)
		worst := worstScore(a.insertTop)
		if len(a.insertTop) >= ef && cur.score < worst {
			break
		}
		for _, nb := range a.nodes[cur.idx].neigh {
			if int(nb) >= len(a.insertVisited) || a.insertVisited[nb] == a.insertMark {
				continue
			}
			a.insertVisited[nb] = a.insertMark
			n := &a.nodes[nb]
			sc := scoreVector(a.Metric, fv, norm, n.vec, n.norm)
			if len(a.insertTop) < ef || sc > worst {
				c := annCandidate{idx: nb, doc: n.doc, score: sc}
				a.insertTop = insertTop(a.insertTop, c, ef)
				a.insertFront = heapPushFront(a.insertFront, c)
				worst = worstScore(a.insertTop)
			}
		}
	}
	cands := append([]annCandidate(nil), a.insertTop...)
	a.insertResult = append(a.insertResult[:0], a.selectNeighborsHeuristic(fv, norm, cands, a.M*2)...)
	return a.insertResult
}

// Search performs ANN search unless exact is true. metric may override the
// field metric. EFSearch and oversample are per-query controls.
func (a *VectorANN) Search(q []float64, k int, metric string, efSearch int, oversample int, exact bool, allowed *Bitmap, ix *Index, dst []Hit, limit int) []Hit {
	if a == nil || len(q) == 0 || k == 0 || (a.Dim > 0 && len(q) != a.Dim) {
		return dst[:0]
	}
	if k < 0 {
		k = 10
	}
	if limit <= 0 || limit > k {
		limit = k
	}
	m := normalizeVectorMetric(metric)
	if metric == "" {
		m = a.Metric
	}
	qv, qn := vector32(q)
	a.mu.RLock()
	defer a.mu.RUnlock()
	dst = dst[:0]
	if len(a.nodes) == 0 {
		return dst
	}
	ws := a.pool.Get().(*annWorkspace)
	defer a.pool.Put(ws)
	ws.query = append(ws.query[:0], qv...)
	if exact {
		ws.result = ws.result[:0]
		for i := range a.nodes {
			n := &a.nodes[i]
			if allowed != nil && !allowed.Has(n.doc) {
				continue
			}
			if ix != nil && ix.isDeletedOrExpiredLocked(n.doc) {
				continue
			}
			sc := scoreVector(m, ws.query, qn, n.vec, n.norm)
			ws.result = insertTop(ws.result, annCandidate{idx: uint32(i), doc: n.doc, score: sc}, k)
		}
		return appendHits(ix, ws.result, dst, limit)
	}
	if allowed != nil {
		// Selectivity-based strategy: when the allowed set is small
		// relative to the graph, an exact scan over allowed docs is both
		// faster and exact (recall 1.0) compared with graph traversal.
		allowedCount := allowed.Count()
		if allowedCount <= 8192 || allowedCount*4 <= len(a.nodes) {
			ws.result = ws.result[:0]
			allowed.Each(func(doc DocID) bool {
				if int(doc) >= len(a.docIdx) || a.docIdx[doc] < 0 {
					return true
				}
				idx := uint32(a.docIdx[doc])
				n := &a.nodes[idx]
				if ix != nil && ix.isDeletedOrExpiredLocked(n.doc) {
					return true
				}
				sc := scoreVector(m, ws.query, qn, n.vec, n.norm)
				ws.result = insertTop(ws.result, annCandidate{idx: idx, doc: n.doc, score: sc}, k)
				return true
			})
			return appendHits(ix, ws.result, dst, limit)
		}
	}
	if efSearch <= 0 {
		efSearch = a.EFSearch
	}
	if oversample <= 0 {
		oversample = 4
	}
	ef := maxInt(efSearch, k*oversample)
	if allowed != nil {
		ef = maxInt(ef, k*8)
	}
	if ef > len(a.nodes) {
		ef = len(a.nodes)
	}
	if len(ws.visited) < len(a.nodes) {
		ws.visited = make([]uint32, len(a.nodes))
	}
	ws.mark++
	if ws.mark == 0 {
		clear(ws.visited)
		ws.mark = 1
	}
	ws.front = ws.front[:0]
	ws.top = ws.top[:0]
	ws.result = ws.result[:0]
	entry := a.greedyDescend(ws.query, qn, m, a.entry)
	es := scoreVector(m, ws.query, qn, a.nodes[entry].vec, a.nodes[entry].norm)
	seed := annCandidate{idx: entry, doc: a.nodes[entry].doc, score: es}
	ws.front = heapPushFront(ws.front, seed)
	ws.top = heapPushTop(ws.top, seed)
	ws.visited[entry] = ws.mark
	maxSteps := maxInt(ef*8, 64)
	for steps := 0; len(ws.front) > 0 && steps < maxSteps; steps++ {
		var cur annCandidate
		ws.front, cur = heapPopFront(ws.front)
		worst := worstScore(ws.top)
		if len(ws.top) >= ef && cur.score < worst {
			break
		}
		for _, nb := range a.nodes[cur.idx].neigh {
			if int(nb) >= len(ws.visited) || ws.visited[nb] == ws.mark {
				continue
			}
			ws.visited[nb] = ws.mark
			n := &a.nodes[nb]
			sc := scoreVector(m, ws.query, qn, n.vec, n.norm)
			if len(ws.top) < ef || sc > worst {
				c := annCandidate{idx: nb, doc: n.doc, score: sc}
				ws.top = insertTop(ws.top, c, ef)
				ws.front = heapPushFront(ws.front, c)
				worst = worstScore(ws.top)
			}
		}
	}
	for _, c := range ws.top {
		n := &a.nodes[c.idx]
		if allowed != nil && !allowed.Has(n.doc) {
			continue
		}
		if ix != nil && ix.isDeletedOrExpiredLocked(n.doc) {
			continue
		}
		ws.result = insertTop(ws.result, annCandidate{idx: c.idx, doc: n.doc, score: scoreVector(m, ws.query, qn, n.vec, n.norm)}, k)
	}
	if allowed != nil && len(ws.result) < limit {
		// Highly selective tenant/ACL/category filters can exclude every ANN
		// candidate. Reliability is more important than returning an empty false
		// negative, so fall back to an exact scan over the allowed bitmap only.
		ws.result = ws.result[:0]
		allowed.Each(func(doc DocID) bool {
			idx, ok := a.docIndex[doc]
			if !ok || int(idx) >= len(a.nodes) {
				return true
			}
			n := &a.nodes[idx]
			if ix != nil && ix.isDeletedOrExpiredLocked(n.doc) {
				return true
			}
			ws.result = insertTop(ws.result, annCandidate{idx: idx, doc: n.doc, score: scoreVector(m, ws.query, qn, n.vec, n.norm)}, k)
			return true
		})
	}
	return appendHits(ix, ws.result, dst, limit)
}

func appendHits(ix *Index, xs []annCandidate, dst []Hit, limit int) []Hit {
	sortCandidatesDesc(xs)
	if limit > len(xs) {
		limit = len(xs)
	}
	for i := 0; i < limit; i++ {
		c := xs[i]
		id := ""
		if ix != nil && c.doc < ix.nextDocID {
			id = ix.externalID(c.doc)
		}
		dst = append(dst, Hit{ID: id, DocID: c.doc, Score: float64(c.score)})
	}
	return dst
}

func vector32(v []float64) ([]float32, float32) {
	out := make([]float32, len(v))
	var ss float32
	for i, x := range v {
		f := float32(x)
		out[i] = f
		ss += f * f
	}
	return out, float32(math.Sqrt(float64(ss)))
}
func scoreVector(metric string, aq []float32, an float32, bv []float32, bn float32) float32 {
	if len(aq) != len(bv) {
		return -float32(math.MaxFloat32)
	}
	var s float32
	switch metric {
	case "l2":
		// Consistent with the flat l2() helper: negative Euclidean distance.
		for i := range aq {
			d := aq[i] - bv[i]
			s += d * d
		}
		return -float32(math.Sqrt(float64(s)))
	case "dot":
		for i := range aq {
			s += aq[i] * bv[i]
		}
		return s
	default:
		for i := range aq {
			s += aq[i] * bv[i]
		}
		if an == 0 || bn == 0 {
			return 0
		}
		return s / (an * bn)
	}
}

// selectNeighborsHeuristic is HNSW Algorithm 4: keep a candidate only
// if it is closer to the base than to every already-selected neighbor.
// This preserves long-range diversity and materially improves recall
// on clustered data vs closest-M selection.
func (a *VectorANN) selectNeighborsHeuristic(baseVec []float32, baseNorm float32, cands []annCandidate, m int) []annCandidate {
	sortCandidatesDesc(cands)
	var selected []annCandidate
	for _, c := range cands {
		if len(selected) >= m {
			break
		}
		good := true
		for _, sel := range selected {
			sn := &a.nodes[sel.idx]
			cn := &a.nodes[c.idx]
			if scoreVector(a.Metric, cn.vec, cn.norm, sn.vec, sn.norm) > c.score {
				good = false
				break
			}
		}
		if good {
			selected = append(selected, c)
		}
	}
	// Backfill with closest remaining if heuristic selected too few.
	if len(selected) < m {
		in := map[uint32]bool{}
		for _, sel := range selected {
			in[sel.idx] = true
		}
		for _, c := range cands {
			if len(selected) >= m {
				break
			}
			if !in[c.idx] {
				selected = append(selected, c)
			}
		}
	}
	return selected
}

func (a *VectorANN) pruneNeighborsLocked(node uint32, ns []uint32) []uint32 {
	// Level-0 degree bound is 2M (standard HNSW Mmax0).
	if len(ns) <= a.M*2 {
		return ns
	}
	base := a.nodes[node]
	var cands []annCandidate
	for _, nb := range ns {
		if int(nb) >= len(a.nodes) || nb == node {
			continue
		}
		o := a.nodes[nb]
		cands = append(cands, annCandidate{idx: nb, doc: o.doc, score: scoreVector(a.Metric, base.vec, base.norm, o.vec, o.norm)})
	}
	top := a.selectNeighborsHeuristic(base.vec, base.norm, cands, a.M*2)
	out := make([]uint32, len(top))
	for i, c := range top {
		out[i] = c.idx
	}
	return out
}
func annBetter(a, b annCandidate) bool {
	return a.score > b.score || a.score == b.score && a.doc < b.doc
}

// insertTop maintains xs as a min-heap by annBetter (worst candidate at
// xs[0]) bounded to k entries: O(log k) per insert.
func insertTop(xs []annCandidate, c annCandidate, k int) []annCandidate {
	if k <= 0 {
		return xs
	}
	if len(xs) < k {
		return heapPushTop(xs, c)
	}
	if annBetter(c, xs[0]) {
		xs[0] = c
		siftDownTop(xs, 0)
	}
	return xs
}

func heapPushTop(xs []annCandidate, c annCandidate) []annCandidate {
	xs = append(xs, c)
	for i := len(xs) - 1; i > 0; {
		parent := (i - 1) / 2
		if !annBetter(xs[parent], xs[i]) {
			break
		}
		xs[parent], xs[i] = xs[i], xs[parent]
		i = parent
	}
	return xs
}

func siftDownTop(xs []annCandidate, i int) {
	for {
		left := i*2 + 1
		if left >= len(xs) {
			return
		}
		worst := left
		if right := left + 1; right < len(xs) && annBetter(xs[left], xs[right]) {
			worst = right
		}
		if !annBetter(xs[i], xs[worst]) {
			return
		}
		xs[i], xs[worst] = xs[worst], xs[i]
		i = worst
	}
}

// heapPushFront/heapPopFront maintain a max-heap frontier (best at [0]).
func heapPushFront(xs []annCandidate, c annCandidate) []annCandidate {
	xs = append(xs, c)
	for i := len(xs) - 1; i > 0; {
		parent := (i - 1) / 2
		if !annBetter(xs[i], xs[parent]) {
			break
		}
		xs[parent], xs[i] = xs[i], xs[parent]
		i = parent
	}
	return xs
}

func heapPopFront(xs []annCandidate) ([]annCandidate, annCandidate) {
	top := xs[0]
	last := xs[len(xs)-1]
	xs = xs[:len(xs)-1]
	if len(xs) > 0 {
		xs[0] = last
		for i := 0; ; {
			left := i*2 + 1
			if left >= len(xs) {
				break
			}
			best := left
			if right := left + 1; right < len(xs) && annBetter(xs[right], xs[left]) {
				best = right
			}
			if !annBetter(xs[best], xs[i]) {
				break
			}
			xs[i], xs[best] = xs[best], xs[i]
			i = best
		}
	}
	return xs, top
}

func worstScore(xs []annCandidate) float32 {
	if len(xs) == 0 {
		return -float32(math.MaxFloat32)
	}
	return xs[0].score
}

func bestCandidate(xs []annCandidate) int { return 0 }

func sortCandidatesDesc(xs []annCandidate) {
	for i := 1; i < len(xs); i++ {
		x := xs[i]
		j := i - 1
		for j >= 0 && annBetter(x, xs[j]) {
			xs[j+1] = xs[j]
			j--
		}
		xs[j+1] = x
	}
}
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func quantizeInt8(v []float32) ([]int8, float32) {
	maxAbs := float32(0)
	for _, x := range v {
		if x < 0 {
			x = -x
		}
		if x > maxAbs {
			maxAbs = x
		}
	}
	if maxAbs == 0 {
		return make([]int8, len(v)), 1
	}
	scale := maxAbs / 127
	out := make([]int8, len(v))
	for i, x := range v {
		q := int32(math.Round(float64(x / scale)))
		if q > 127 {
			q = 127
		}
		if q < -127 {
			q = -127
		}
		out[i] = int8(q)
	}
	return out, scale
}

// SearchQuantized ranks with int8-quantized vectors (4x less memory traffic
// than float32) and rescores the oversampled shortlist with exact float32
// vectors, so returned scores are exact.
func (a *VectorANN) SearchQuantized(q []float64, k int, metric string, oversample int, allowed *Bitmap, ix *Index, dst []Hit) []Hit {
	if a == nil || len(q) == 0 || k <= 0 {
		return dst[:0]
	}
	if oversample <= 0 {
		oversample = 4
	}
	m := normalizeVectorMetric(metric)
	if metric == "" {
		m = a.Metric
	}
	qv, qn := vector32(q)
	qq, qscale := quantizeInt8(qv)
	a.mu.RLock()
	defer a.mu.RUnlock()
	shortlist := make([]annCandidate, 0, k*oversample)
	for i := range a.nodes {
		n := &a.nodes[i]
		if allowed != nil && !allowed.Has(n.doc) {
			continue
		}
		if ix != nil && ix.isDeletedOrExpiredLocked(n.doc) {
			continue
		}
		var approx float32
		if m == "l2" {
			var s float32
			for j := range qq {
				d := float32(qq[j])*qscale - float32(n.qvec[j])*n.qscale
				s += d * d
			}
			approx = -s
		} else {
			var s int32
			for j := range qq {
				s += int32(qq[j]) * int32(n.qvec[j])
			}
			approx = float32(s) * qscale * n.qscale
			if m == "cosine" && qn > 0 && n.norm > 0 {
				approx /= qn * n.norm
			}
		}
		shortlist = insertTop(shortlist, annCandidate{idx: uint32(i), doc: n.doc, score: approx}, k*oversample)
	}
	result := make([]annCandidate, 0, k)
	for _, c := range shortlist {
		n := &a.nodes[c.idx]
		sc := scoreVector(m, qv, qn, n.vec, n.norm)
		result = insertTop(result, annCandidate{idx: c.idx, doc: n.doc, score: sc}, k)
	}
	return appendHits(ix, result, dst[:0], k)
}
