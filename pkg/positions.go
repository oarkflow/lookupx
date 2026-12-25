package lookupx

// Many fields contain repeated labels. A term that appears once at a
// consistent offset needs one bitmap instead of a slice and map entry per
// document. Other offsets and repeated occurrences stay in positions.
// Scorers already use TF=1 when a posting has no explicit position list.
type singlePosition struct {
	offset [1]uint32
	docs   Bitmap
}

func addPos(fi *fieldIndex, term string, id DocID, pos uint32) {
	pm := fi.positions[term]
	single := fi.singles[term]
	if single != nil {
		if single.docs.Has(id) {
			// A second occurrence moves the complete list to the ordinary map.
			single.docs.Remove(id)
			pm[id] = []uint32{single.offset[0], pos}
			return
		}
		if single.offset[0] == pos && len(pm[id]) == 0 {
			single.docs.AddUnsafe(id)
			return
		}
	}
	if pm == nil {
		pm = map[DocID][]uint32{}
		fi.positions[term] = pm
	}
	pm[id] = append(pm[id], pos)
	if single == nil && len(pm) == 64 && len(pm[id]) == 1 {
		fi.packPositions(term, pm, pos)
	}
}

func (fi *fieldIndex) packPositions(term string, pm map[DocID][]uint32, pos uint32) {
	for _, list := range pm {
		if len(list) != 1 || list[0] != pos {
			return
		}
	}
	single := &singlePosition{offset: [1]uint32{pos}}
	for id := range pm {
		single.docs.Add(id)
	}
	if fi.singles == nil {
		fi.singles = make(map[string]*singlePosition)
	}
	fi.singles[term] = single
	fi.positions[term] = make(map[DocID][]uint32)
}

func (fi *fieldIndex) positionsAt(term string, id DocID) []uint32 {
	if single := fi.singles[term]; single != nil && single.docs.Has(id) {
		return single.offset[:]
	}
	return fi.positions[term][id]
}

// Expand only at the storage boundary to preserve all existing formats.
func (fi *fieldIndex) dumpPositions(clone bool) map[string]map[DocID][]uint32 {
	if !clone && len(fi.singles) == 0 {
		return fi.positions
	}
	out := make(map[string]map[DocID][]uint32, len(fi.positions))
	for term, pm := range fi.positions {
		single := fi.singles[term]
		if single == nil && !clone {
			out[term] = pm
			continue
		}
		n := len(pm)
		if single != nil {
			n += single.docs.Count()
		}
		docs := make(map[DocID][]uint32, n)
		for id, list := range pm {
			if clone {
				list = append([]uint32(nil), list...)
			}
			docs[id] = list
		}
		if single != nil {
			arena := make([]uint32, single.docs.Count())
			single.docs.Each(func(id DocID) bool {
				arena[0] = single.offset[0]
				docs[id] = arena[:1:1]
				arena = arena[1:]
				return true
			})
		}
		out[term] = docs
	}
	return out
}
