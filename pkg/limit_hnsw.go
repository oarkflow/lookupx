package lookupx

import "math"

// Multi-level HNSW support for VectorANN: nodes get a geometric level
// (p = 1/ln(M)), upper levels hold sparse long-range links, search
// greedily descends from the top level before the level-0 beam search.
// Level assignment is deterministic (splitmix64 over insertion order)
// so builds are reproducible.

// randomLevel returns a level >= 0 for the next inserted node.
func (a *VectorANN) randomLevel() int {
	a.rngState += 0x9E3779B97F4A7C15
	z := a.rngState
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	z = z ^ (z >> 31)
	// uniform in (0,1]
	u := float64(z>>11+1) / float64(1<<53)
	ml := 1 / math.Log(float64(maxInt(a.M, 2)))
	level := int(-math.Log(u) * ml)
	if level > 16 {
		level = 16
	}
	return level
}

// greedyDescend walks upper levels from entry, returning the closest
// node found at level 0's doorstep. Caller holds at least RLock.
func (a *VectorANN) greedyDescend(q []float32, qn float32, metric string, entry uint32) uint32 {
	if entry == ^uint32(0) || int(entry) >= len(a.nodes) {
		return entry
	}
	cur := entry
	curScore := scoreVector(metric, q, qn, a.nodes[cur].vec, a.nodes[cur].norm)
	for level := a.maxLevel; level >= 1; level-- {
		improved := true
		for improved {
			improved = false
			if level-1 >= len(a.nodes[cur].upper) {
				break
			}
			for _, nb := range a.nodes[cur].upper[level-1] {
				if int(nb) >= len(a.nodes) {
					continue
				}
				sc := scoreVector(metric, q, qn, a.nodes[nb].vec, a.nodes[nb].norm)
				if sc > curScore {
					cur, curScore = nb, sc
					improved = true
				}
			}
		}
	}
	return cur
}

// linkUpperLocked connects node idx at its upper levels to the closest
// existing nodes at each level (greedy walk from entry). Caller holds Lock
// and idx is already appended to a.nodes.
func (a *VectorANN) linkUpperLocked(idx uint32, fv []float32, norm float32) {
	level := a.nodes[idx].level
	if level == 0 {
		return
	}
	a.nodes[idx].upper = make([][]uint32, level)
	cur := a.entry
	if cur == idx || cur == ^uint32(0) {
		return
	}
	curScore := scoreVector(a.Metric, fv, norm, a.nodes[cur].vec, a.nodes[cur].norm)
	for l := a.maxLevel; l >= 1; l-- {
		// Greedy walk at level l.
		improved := true
		for improved {
			improved = false
			if l-1 >= len(a.nodes[cur].upper) {
				break
			}
			for _, nb := range a.nodes[cur].upper[l-1] {
				if nb == idx || int(nb) >= len(a.nodes) {
					continue
				}
				sc := scoreVector(a.Metric, fv, norm, a.nodes[nb].vec, a.nodes[nb].norm)
				if sc > curScore {
					cur, curScore = nb, sc
					improved = true
				}
			}
		}
		if l > level {
			continue
		}
		// Link idx <-> cur and cur's level-l neighbors (bounded by M).
		cands := []uint32{cur}
		if l-1 < len(a.nodes[cur].upper) {
			cands = append(cands, a.nodes[cur].upper[l-1]...)
		}
		seen := map[uint32]bool{idx: true}
		var links []uint32
		for _, c := range cands {
			if seen[c] || int(c) >= len(a.nodes) || a.nodes[c].level < l {
				continue
			}
			seen[c] = true
			links = append(links, c)
			if len(links) >= a.M {
				break
			}
		}
		a.nodes[idx].upper[l-1] = links
		for _, c := range links {
			for len(a.nodes[c].upper) < l {
				a.nodes[c].upper = append(a.nodes[c].upper, nil)
			}
			ns := append(a.nodes[c].upper[l-1], idx)
			if len(ns) > a.M {
				// Keep closest M to c.
				type scored struct {
					id uint32
					sc float32
				}
				var ss []scored
				for _, n := range ns {
					ss = append(ss, scored{n, scoreVector(a.Metric, a.nodes[c].vec, a.nodes[c].norm, a.nodes[n].vec, a.nodes[n].norm)})
				}
				for i := 1; i < len(ss); i++ {
					for j := i; j > 0 && ss[j].sc > ss[j-1].sc; j-- {
						ss[j], ss[j-1] = ss[j-1], ss[j]
					}
				}
				ns = ns[:0]
				for i := 0; i < a.M && i < len(ss); i++ {
					ns = append(ns, ss[i].id)
				}
			}
			a.nodes[c].upper[l-1] = ns
		}
	}
	if level > a.maxLevel {
		a.maxLevel = level
		a.entry = idx
	}
}

// Levels returns the current maximum HNSW level (0 = single layer).
func (a *VectorANN) Levels() int {
	if a == nil {
		return 0
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.maxLevel
}
