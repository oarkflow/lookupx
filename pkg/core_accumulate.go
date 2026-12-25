package lookupx

import (
	"math/bits"
	"slices"
	"sort"
	"sync"
)

// Exact ranked top-K for flat plans where every clause has exactly one
// alternative (the common Match/MultiMatch/Term/Bool-of-terms shape).
//
// Two exact strategies, chosen by candidate-set size:
//   - scoreTopKBlockOrdered: process 128-doc blocks in descending
//     block-max bound order; once the heap is full, blocks whose bound
//     cannot displace the worst retained hit are skipped entirely.
//     Bounds are true upper bounds (max tfNorm in block x idf x boost,
//     summed over clauses), so results are identical to full scoring.
//   - scoreTopKAccumulated: single-pass accumulation over postings
//     into a pooled dense score array (fallback for sparse candidates
//     and small block counts).
//
// Per clause the walk is split: base contribution assumes tf=1 (norm
// cached by document length), then a delta pass over cached sorted
// extraTF entries (only docs with tf>1) adjusts.

type scoreWorkspace struct {
	scores  []float64
	touched []DocID
	seen    []uint32
	counts  []uint16
	gen     uint32
	bounds  []float64
	order   []int
	norms   [][1024]float64
	normSet [][1024]bool
	walks   []clauseWalk
}

var scoreWorkspacePool = sync.Pool{New: func() any { return &scoreWorkspace{} }}

func (rp *resolvedPlan) accumulable() bool {
	if !rp.plan.flat() || len(rp.clauses) == 0 || rp.plan.base != nil {
		return false
	}
	for i := range rp.clauses {
		rc := &rp.clauses[i]
		if rc.isVector || rc.isGeo || len(rc.alts) != 1 {
			return false
		}
	}
	return true
}

type clauseWalk struct {
	rt         *resolvedTerm
	weight     float64
	extra      []extraEntry
	docLengths []uint32
	normCache  *[1024]float64
	normSet    *[1024]bool
}

func (cw *clauseWalk) norm1(id DocID) float64 {
	dl := uint32(1)
	if int(id) < len(cw.docLengths) && cw.docLengths[id] > 0 {
		dl = cw.docLengths[id]
	}
	if dl < 1024 {
		if !cw.normSet[dl] {
			cw.normSet[dl] = true
			rt := cw.rt
			cw.normCache[dl] = (rt.k1 + 1) / (1 + rt.k1*(1-rt.b+rt.b*float64(dl)/rt.avgdl))
		}
		return cw.normCache[dl]
	}
	rt := cw.rt
	return (rt.k1 + 1) / (1 + rt.k1*(1-rt.b+rt.b*float64(dl)/rt.avgdl))
}

func (cw *clauseWalk) deltaNorm(id DocID, tf float64) float64 {
	rt := cw.rt
	dl := 1.0
	if int(id) < len(cw.docLengths) && cw.docLengths[id] > 0 {
		dl = float64(cw.docLengths[id])
	}
	normTF := tf * (rt.k1 + 1) / (tf + rt.k1*(1-rt.b+rt.b*dl/rt.avgdl))
	return cw.weight * (normTF - cw.norm1(id))
}

func (ws *scoreWorkspace) clauseWalks(ix *Index, rp *resolvedPlan) []clauseWalk {
	scale := rp.plan.scale
	if scale == 0 {
		scale = 1
	}
	ws.walks = ws.walks[:0]
	for ci := range rp.clauses {
		rc := &rp.clauses[ci]
		rt := &rc.alts[0]
		weight := scale * rc.boost * rt.idf
		if weight == 0 {
			continue
		}
		i := len(ws.walks)
		for len(ws.norms) <= i {
			ws.norms = append(ws.norms, [1024]float64{})
			ws.normSet = append(ws.normSet, [1024]bool{})
		}
		ws.normSet[i] = [1024]bool{}
		ws.walks = append(ws.walks, clauseWalk{rt: rt, weight: weight,
			extra: rt.sortedExtra(), docLengths: rt.fi.docLengths,
			normCache: &ws.norms[i], normSet: &ws.normSet[i]})
	}
	return ws.walks
}

func (ws *scoreWorkspace) reset(n int) uint32 {
	if cap(ws.scores) < n {
		ws.scores = make([]float64, n)
		ws.seen = make([]uint32, n)
	}
	ws.scores = ws.scores[:n]
	ws.seen = ws.seen[:n]
	ws.gen++
	if ws.gen == 0 {
		for i := range ws.seen {
			ws.seen[i] = 0
		}
		ws.gen = 1
	}
	ws.touched = ws.touched[:0]
	return ws.gen
}

// scoreTopKAccumulated: full single-pass accumulation. total is the
// precomputed live candidate count. Caller holds at least read lock.
func (ix *Index) scoreTopKAccumulated(rp *resolvedPlan, candidates *Bitmap, keep int, after *searchAfterCursor, total int) ([]scoredDoc, int, bool) {
	if !rp.accumulable() || keep <= 0 {
		return nil, 0, false
	}
	ws := scoreWorkspacePool.Get().(*scoreWorkspace)
	defer scoreWorkspacePool.Put(ws)
	n := int(ix.nextDocID)
	gen := ws.reset(n)
	scores, seen := ws.scores, ws.seen
	candDense := candidates != nil && candidates.isDense()
	var candWords []uint64
	if candDense {
		candWords = candidates.words
	}
	checkLive := ix.hasDeletes || ix.hasTTL
	walks := ws.clauseWalks(ix, rp)
	for wi := range walks {
		cw := &walks[wi]
		rt := cw.rt
		add := func(id DocID) {
			if seen[id] != gen {
				seen[id] = gen
				scores[id] = 0
				ws.touched = append(ws.touched, id)
			}
			scores[id] += cw.weight * cw.norm1(id)
		}
		switch {
		case rt.one != 0:
			id := rt.one
			if int(id) < n && candidates.Has(id) && (!checkLive || !ix.isDeletedOrExpiredLocked(id)) {
				add(id)
			}
		case rt.bm == nil:
		case rt.bm.isDense() && candDense:
			words := rt.bm.words
			m := min(len(words), len(candWords))
			for wIdx := 0; wIdx < m; wIdx++ {
				w := words[wIdx] & candWords[wIdx]
				for w != 0 {
					id := DocID(wIdx*64 + bits.TrailingZeros64(w))
					w &= w - 1
					if int(id) >= n {
						continue
					}
					if checkLive && ix.isDeletedOrExpiredLocked(id) {
						continue
					}
					add(id)
				}
			}
		case rt.bm.isDense():
			for wIdx, w := range rt.bm.words {
				for w != 0 {
					id := DocID(wIdx*64 + bits.TrailingZeros64(w))
					w &= w - 1
					if int(id) >= n || !candidates.Has(id) {
						continue
					}
					if checkLive && ix.isDeletedOrExpiredLocked(id) {
						continue
					}
					add(id)
				}
			}
		default: // sparse posting
			for _, id := range rt.bm.sparse {
				if int(id) >= n {
					continue
				}
				if candDense {
					if int(id>>6) >= len(candWords) || candWords[id>>6]&(1<<(id&63)) == 0 {
						continue
					}
				} else if !candidates.Has(id) {
					continue
				}
				if checkLive && ix.isDeletedOrExpiredLocked(id) {
					continue
				}
				add(id)
			}
		}
		for _, en := range cw.extra {
			if int(en.id) < n && seen[en.id] == gen {
				scores[en.id] += cw.deltaNorm(en.id, float64(en.tf))
			}
		}
	}
	heap := ix.heapFromTouched(ws, keep, after)
	heap = ix.fillZeroScore(heap, candidates, ws, gen, keep, after)
	sortScoredDocs(heap)
	return heap, total, true
}

func (ix *Index) heapFromTouched(ws *scoreWorkspace, keep int, after *searchAfterCursor) []scoredDoc {
	heap := make([]scoredDoc, 0, min(keep, 1024))
	for _, id := range ws.touched {
		score := ws.scores[id]
		if after != nil && !after.before(score, id) {
			continue
		}
		cand := scoredDoc{id: id, score: score}
		if len(heap) < keep {
			heap = globalTopKPush(heap, cand)
		} else if globalRankBetter(cand, heap[0]) {
			globalTopKReplaceWorst(heap, cand)
		}
	}
	return heap
}

// fillZeroScore adds candidate docs with no clause score (filter-only
// matches) when keep exceeds scored docs.
func (ix *Index) fillZeroScore(heap []scoredDoc, candidates *Bitmap, ws *scoreWorkspace, gen uint32, keep int, after *searchAfterCursor) []scoredDoc {
	if len(heap) >= keep {
		return heap
	}
	n := len(ws.scores)
	candidates.Each(func(id DocID) bool {
		if int(id) < n && ws.seen[id] == gen {
			return true
		}
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if after != nil && !after.before(0, id) {
			return true
		}
		cand := scoredDoc{id: id, score: 0}
		if len(heap) < keep {
			heap = globalTopKPush(heap, cand)
		} else if globalRankBetter(cand, heap[0]) {
			globalTopKReplaceWorst(heap, cand)
		}
		return true
	})
	return heap
}

// scoreTopKBlockOrdered processes blocks in descending bound order and
// skips blocks that cannot displace the worst retained hit. Exact:
// bounds are true upper bounds on any doc's score in the block.
func (ix *Index) scoreTopKBlockOrdered(rp *resolvedPlan, candidates *Bitmap, keep int, after *searchAfterCursor, total int) ([]scoredDoc, int, bool) {
	if !rp.accumulable() || keep <= 0 || candidates == nil || !candidates.isDense() {
		return nil, 0, false
	}
	n := int(ix.nextDocID)
	nBlocks := n/scoreBlockSize + 1
	if nBlocks < 32 {
		return nil, 0, false
	}
	ws := scoreWorkspacePool.Get().(*scoreWorkspace)
	defer scoreWorkspacePool.Put(ws)
	walks := ws.clauseWalks(ix, rp)
	if len(walks) == 0 {
		return nil, 0, false
	}
	gen := ws.reset(n)
	scores, seen := ws.scores, ws.seen
	if cap(ws.bounds) < nBlocks {
		ws.bounds = make([]float64, nBlocks)
		ws.order = make([]int, nBlocks)
	}
	bounds := ws.bounds[:nBlocks]
	order := ws.order[:nBlocks]
	for i := range bounds {
		bounds[i] = 0
		order[i] = i
	}
	for wi := range walks {
		cw := &walks[wi]
		maxima, _ := cw.rt.blockMaxNorms(ix)
		for blk := 0; blk < nBlocks && blk < len(maxima); blk++ {
			bounds[blk] += cw.weight * float64(maxima[blk])
		}
	}
	slices.SortFunc(order, func(a, b int) int {
		if bounds[a] != bounds[b] {
			if bounds[a] > bounds[b] {
				return -1
			}
			return 1
		}
		return a - b
	})
	candWords := candidates.words
	checkLive := ix.hasDeletes || ix.hasTTL
	heap := make([]scoredDoc, 0, min(keep, 1024))
	var blockTouched []DocID
	for _, blk := range order {
		bound := bounds[blk]
		if len(heap) >= keep {
			worst := heap[0]
			// Skip if no doc in this block can displace the worst:
			// bound (float32 maxima, epsilon-guarded) below worst
			// score, or bound ties worst and every doc in the block
			// loses the docID tie-break.
			if bound < worst.score*(1-1e-6) || (bound <= worst.score*(1+1e-6) && DocID(blk*scoreBlockSize) > worst.id) {
				continue
			}
		}
		lo := DocID(blk * scoreBlockSize)
		hi := lo + scoreBlockSize
		if int(hi) > n {
			hi = DocID(n)
		}
		blockTouched = blockTouched[:0]
		for wi := range walks {
			cw := &walks[wi]
			rt := cw.rt
			add := func(id DocID) {
				if seen[id] != gen {
					seen[id] = gen
					scores[id] = 0
					blockTouched = append(blockTouched, id)
				}
				scores[id] += cw.weight * cw.norm1(id)
			}
			switch {
			case rt.one != 0:
				id := rt.one
				if id >= lo && id < hi && candidates.Has(id) &&
					(!checkLive || !ix.isDeletedOrExpiredLocked(id)) {
					add(id)
				}
			case rt.bm == nil:
			case rt.bm.isDense():
				wLo, wHi := int(lo>>6), int((hi-1)>>6)
				for wIdx := wLo; wIdx <= wHi; wIdx++ {
					if wIdx >= len(rt.bm.words) || wIdx >= len(candWords) {
						break
					}
					w := rt.bm.words[wIdx] & candWords[wIdx]
					for w != 0 {
						id := DocID(wIdx*64 + bits.TrailingZeros64(w))
						w &= w - 1
						if id < lo || id >= hi {
							continue
						}
						if checkLive && ix.isDeletedOrExpiredLocked(id) {
							continue
						}
						add(id)
					}
				}
			default:
				sparse := rt.bm.sparse
				i := sort.Search(len(sparse), func(i int) bool { return sparse[i] >= lo })
				for ; i < len(sparse) && sparse[i] < hi; i++ {
					id := sparse[i]
					if int(id>>6) >= len(candWords) || candWords[id>>6]&(1<<(id&63)) == 0 {
						continue
					}
					if checkLive && ix.isDeletedOrExpiredLocked(id) {
						continue
					}
					add(id)
				}
			}
			// Delta for extraTF entries inside this block.
			extra := cw.extra
			i := sort.Search(len(extra), func(i int) bool { return extra[i].id >= lo })
			for ; i < len(extra) && extra[i].id < hi; i++ {
				if seen[extra[i].id] == gen {
					scores[extra[i].id] += cw.deltaNorm(extra[i].id, float64(extra[i].tf))
				}
			}
		}
		for _, id := range blockTouched {
			ws.touched = append(ws.touched, id)
			score := scores[id]
			if after != nil && !after.before(score, id) {
				continue
			}
			cand := scoredDoc{id: id, score: score}
			if len(heap) < keep {
				heap = globalTopKPush(heap, cand)
			} else if globalRankBetter(cand, heap[0]) {
				globalTopKReplaceWorst(heap, cand)
			}
		}
	}
	heap = ix.fillZeroScore(heap, candidates, ws, gen, keep, after)
	sortScoredDocs(heap)
	return heap, total, true
}

func sortScoredDocs(heap []scoredDoc) {
	for i := 1; i < len(heap); i++ {
		for j := i; j > 0 && globalRankBetter(heap[j], heap[j-1]); j-- {
			heap[j], heap[j-1] = heap[j-1], heap[j]
		}
	}
}

// countShouldMatches returns docs matching at least msm should clauses,
// using pooled dense counters instead of a map.
func (ix *Index) countShouldMatches(should []Query, msm int) *Bitmap {
	ws := scoreWorkspacePool.Get().(*scoreWorkspace)
	defer scoreWorkspacePool.Put(ws)
	n := int(ix.nextDocID)
	if cap(ws.counts) < n {
		ws.counts = make([]uint16, n)
		ws.seen = make([]uint32, n)
	}
	ws.counts = ws.counts[:n]
	ws.seen = ws.seen[:n]
	ws.gen++
	if ws.gen == 0 {
		for i := range ws.seen {
			ws.seen[i] = 0
		}
		ws.gen = 1
	}
	gen := ws.gen
	ws.touched = ws.touched[:0]
	for _, sq := range should {
		sq.eval(ix).Each(func(id DocID) bool {
			if int(id) >= n {
				return true
			}
			if ws.seen[id] != gen {
				ws.seen[id] = gen
				ws.counts[id] = 0
				ws.touched = append(ws.touched, id)
			}
			ws.counts[id]++
			return true
		})
	}
	s := NewBitmap()
	for _, id := range ws.touched {
		if int(ws.counts[id]) >= msm {
			s.Add(id)
		}
	}
	return s
}
