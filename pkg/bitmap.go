package lookupx

import (
	"math/bits"
	"slices"
	"sort"
)

const sparseBitmapLimit = 4096

func shouldPromoteSparse(count int, max DocID) bool {
	// Dense bitmaps are only smaller when the number of set bits is close to the
	// number of uint64 words needed to cover max. A fixed 4096 threshold promoted
	// medium-frequency text terms too early in million-row indexes.
	words := int(max>>6) + 1
	// Promote locally dense postings early when a bitset uses at most
	// one third of the space. Keep small lists sparse as the index grows.
	if count >= 512 && count >= 3*words {
		return true
	}
	if words < sparseBitmapLimit {
		words = sparseBitmapLimit
	}
	return count > words
}

// Bitmap is an adaptive posting container. Small/sparse postings stay as a
// sorted DocID slice; large/dense postings are promoted to a classic bitset.
// This avoids allocating a full max-doc bitmap for every repeated token in
// large text indexes.
type Bitmap struct {
	words  []uint64
	sparse []DocID
}

func NewBitmap() *Bitmap { return &Bitmap{} }
func NewBitmapCap(max DocID) *Bitmap {
	if max == 0 {
		return &Bitmap{}
	}
	return &Bitmap{words: make([]uint64, int((max+63)>>6))}
}
func (b *Bitmap) isDense() bool { return len(b.words) != 0 }
func (b *Bitmap) Reset() {
	for i := range b.words {
		b.words[i] = 0
	}
	b.sparse = b.sparse[:0]
}
func (b *Bitmap) ensure(id DocID) {
	idx := int(id >> 6)
	if idx >= len(b.words) {
		newLen := len(b.words) * 2
		if newLen < idx+1 {
			newLen = idx + 1
		}
		if newLen < 64 {
			newLen = 64
		}
		nw := make([]uint64, newLen)
		copy(nw, b.words)
		b.words = nw
	}
}
func (b *Bitmap) promote(max DocID) {
	if b.isDense() {
		b.ensure(max)
		return
	}
	capTo := max
	if len(b.sparse) > 0 {
		last := b.sparse[len(b.sparse)-1]
		if last > capTo {
			capTo = last
		}
	}
	if capTo == 0 {
		b.words = []uint64{0}
	} else {
		b.words = make([]uint64, int(capTo>>6)+1)
	}
	for _, id := range b.sparse {
		b.words[id>>6] |= 1 << (id & 63)
	}
	b.sparse = nil
}
func (b *Bitmap) Add(id DocID) {
	if b.isDense() {
		b.ensure(id)
		b.words[id>>6] |= 1 << (id & 63)
		return
	}
	if n := len(b.sparse); n > 0 {
		last := b.sparse[n-1]
		if id == last {
			return
		}
		if id > last {
			b.sparse = append(b.sparse, id)
		} else {
			i := sort.Search(len(b.sparse), func(i int) bool { return b.sparse[i] >= id })
			if i < len(b.sparse) && b.sparse[i] == id {
				return
			}
			b.sparse = append(b.sparse, 0)
			copy(b.sparse[i+1:], b.sparse[i:])
			b.sparse[i] = id
		}
	} else {
		b.sparse = append(b.sparse, id)
	}
	if shouldPromoteSparse(len(b.sparse), b.sparse[len(b.sparse)-1]) {
		b.promote(id)
	}
}

// AddUnsafe sets a bit without bounds checks/growth. Use only on dense bitmaps
// pre-sized to include id. Sparse bitmaps fall back to Add for correctness.
func (b *Bitmap) AddUnsafe(id DocID) {
	if !b.isDense() || int(id>>6) >= len(b.words) {
		b.Add(id)
		return
	}
	b.words[id>>6] |= 1 << (id & 63)
}
func (b *Bitmap) Remove(id DocID) {
	if b.isDense() {
		idx := int(id >> 6)
		if idx < len(b.words) {
			b.words[idx] &^= 1 << (id & 63)
		}
		return
	}
	i := sort.Search(len(b.sparse), func(i int) bool { return b.sparse[i] >= id })
	if i < len(b.sparse) && b.sparse[i] == id {
		copy(b.sparse[i:], b.sparse[i+1:])
		b.sparse = b.sparse[:len(b.sparse)-1]
	}
}
func (b *Bitmap) Has(id DocID) bool {
	if b == nil {
		return false
	}
	if b.isDense() {
		idx := int(id >> 6)
		return idx < len(b.words) && (b.words[idx]&(1<<(id&63))) != 0
	}
	_, found := slices.BinarySearch(b.sparse, id)
	return found
}
func (b *Bitmap) Clone() *Bitmap {
	if b == nil {
		return NewBitmap()
	}
	w := make([]uint64, len(b.words))
	copy(w, b.words)
	s := make([]DocID, len(b.sparse))
	copy(s, b.sparse)
	return &Bitmap{words: w, sparse: s}
}
func (b *Bitmap) Count() int {
	if b == nil {
		return 0
	}
	if !b.isDense() {
		return len(b.sparse)
	}
	n := 0
	words := b.words
	for len(words) >= 4 {
		n += bits.OnesCount64(words[0]) + bits.OnesCount64(words[1]) +
			bits.OnesCount64(words[2]) + bits.OnesCount64(words[3])
		words = words[4:]
	}
	for _, w := range words {
		n += bits.OnesCount64(w)
	}
	return n
}
func (b *Bitmap) Empty() bool {
	if b == nil {
		return true
	}
	if len(b.sparse) > 0 {
		return false
	}
	for _, w := range b.words {
		if w != 0 {
			return false
		}
	}
	return true
}

// IntersectionCount counts matches without materializing a temporary posting.
func (b *Bitmap) IntersectionCount(o *Bitmap) int {
	if b == nil || o == nil {
		return 0
	}
	n := 0
	if b.isDense() && o.isDense() {
		for i, w := range b.words[:min(len(b.words), len(o.words))] {
			n += bits.OnesCount64(w & o.words[i])
		}
		return n
	}
	if b.isDense() || (!o.isDense() && len(o.sparse) < len(b.sparse)) {
		b, o = o, b
	}
	for _, id := range b.sparse {
		if o.Has(id) {
			n++
		}
	}
	return n
}

func (b *Bitmap) andNot(o *Bitmap) *Bitmap {
	if b == nil || o == nil {
		return b
	}
	if !b.isDense() {
		out := b.sparse[:0]
		for _, id := range b.sparse {
			if !o.Has(id) {
				out = append(out, id)
			}
		}
		b.sparse = out
	} else if o.isDense() {
		for i, w := range o.words[:min(len(b.words), len(o.words))] {
			b.words[i] &^= w
		}
	} else {
		for _, id := range o.sparse {
			b.Remove(id)
		}
	}
	return b
}
func (b *Bitmap) And(o *Bitmap) *Bitmap { return b.Clone().AndInPlace(o) }
func (b *Bitmap) Or(o *Bitmap) *Bitmap  { return b.Clone().OrInPlace(o) }
func (b *Bitmap) OrInPlace(o *Bitmap) *Bitmap {
	if o == nil || o.Empty() {
		if b == nil {
			return NewBitmap()
		}
		return b
	}
	if b == nil {
		return o.Clone()
	}
	if b == o {
		return b
	}
	if b.Empty() {
		b.words = append(b.words[:0], o.words...)
		b.sparse = append(b.sparse[:0], o.sparse...)
		return b
	}
	if !b.isDense() && !o.isDense() && !shouldPromoteSparse(len(b.sparse)+len(o.sparse), max(b.sparse[len(b.sparse)-1], o.sparse[len(o.sparse)-1])) {
		merged := make([]DocID, 0, len(b.sparse)+len(o.sparse))
		i, j := 0, 0
		for i < len(b.sparse) && j < len(o.sparse) {
			if b.sparse[i] == o.sparse[j] {
				merged = append(merged, b.sparse[i])
				i++
				j++
			} else if b.sparse[i] < o.sparse[j] {
				merged = append(merged, b.sparse[i])
				i++
			} else {
				merged = append(merged, o.sparse[j])
				j++
			}
		}
		merged = append(merged, b.sparse[i:]...)
		merged = append(merged, o.sparse[j:]...)
		b.sparse = merged
		return b
	}
	if !b.isDense() {
		max := DocID(0)
		if len(b.sparse) > 0 {
			max = b.sparse[len(b.sparse)-1]
		}
		if o.isDense() && DocID(len(o.words)*64) > max {
			max = DocID(len(o.words) * 64)
		}
		b.promote(max)
	}
	if o.isDense() {
		if len(o.words) > len(b.words) {
			nw := make([]uint64, len(o.words))
			copy(nw, b.words)
			b.words = nw
		}
		for i := 0; i < len(o.words); i++ {
			b.words[i] |= o.words[i]
		}
		return b
	}
	for _, id := range o.sparse {
		b.Add(id)
	}
	return b
}
func (b *Bitmap) AndInPlace(o *Bitmap) *Bitmap {
	if b == nil {
		return NewBitmap()
	}
	if b == o || b.Empty() {
		return b
	}
	if o == nil || o.Empty() {
		b.Reset()
		return b
	}
	if !b.isDense() && !o.isDense() {
		// Both lists are sorted. Merge similar sizes and probe the longer
		// list for skewed inputs. Output never overtakes the read cursor on b.
		small, large := b.sparse, o.sparse
		if len(small) > len(large) {
			small, large = large, small
		}
		out := b.sparse[:0]
		probe := len(large)/len(small) > 16
		for _, id := range small {
			if probe {
				i := sort.Search(len(large), func(i int) bool { return large[i] >= id })
				large = large[i:]
			} else {
				for len(large) > 0 && large[0] < id {
					large = large[1:]
				}
			}
			if len(large) == 0 {
				break
			}
			if large[0] == id {
				out = append(out, id)
				large = large[1:]
			}
		}
		b.sparse = out
		return b
	}
	if !b.isDense() {
		out := b.sparse[:0]
		for _, id := range b.sparse {
			if o.Has(id) {
				out = append(out, id)
			}
		}
		b.sparse = out
		return b
	}
	if !o.isDense() {
		out := make([]DocID, 0, minInt(o.Count(), sparseBitmapLimit))
		for _, id := range o.sparse {
			if b.Has(id) {
				out = append(out, id)
			}
		}
		b.words = nil
		b.sparse = out
		return b
	}
	n := len(b.words)
	if len(o.words) < n {
		n = len(o.words)
	}
	for i := 0; i < n; i++ {
		b.words[i] &= o.words[i]
	}
	for i := n; i < len(b.words); i++ {
		b.words[i] = 0
	}
	return b
}
func (b *Bitmap) Not(max DocID) *Bitmap {
	r := NewBitmapCap(max)
	for i := range r.words {
		r.words[i] = ^uint64(0)
	}
	if b != nil {
		if b.isDense() {
			for i, w := range b.words {
				if i < len(r.words) {
					r.words[i] &^= w
				}
			}
		} else {
			for _, id := range b.sparse {
				if int(id>>6) < len(r.words) {
					r.words[id>>6] &^= 1 << (id & 63)
				}
			}
		}
	}
	if len(r.words) > 0 {
		if rem := uint(max & 63); rem != 0 {
			r.words[len(r.words)-1] &= (uint64(1) << rem) - 1
		}
	}
	return r
}
func (b *Bitmap) Each(fn func(DocID) bool) {
	if b == nil {
		return
	}
	if !b.isDense() {
		for _, id := range b.sparse {
			if !fn(id) {
				return
			}
		}
		return
	}
	for wi, w := range b.words {
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			id := DocID(wi*64 + tz)
			if !fn(id) {
				return
			}
			w &= w - 1
		}
	}
}

// eachFromOffset visits posting ranks [offset, count) in document order.
func (b *Bitmap) eachFromOffset(offset int, fn func(DocID) bool) {
	if !b.isDense() {
		for _, id := range b.sparse[min(offset, len(b.sparse)):] {
			if !fn(id) {
				return
			}
		}
		return
	}
	for wi, word := range b.words {
		if offset > 0 {
			if n := bits.OnesCount64(word); n <= offset {
				offset -= n
				continue
			}
			for ; offset > 0; offset-- {
				word &= word - 1
			}
		}
		for word != 0 {
			if !fn(DocID(wi*64 + bits.TrailingZeros64(word))) {
				return
			}
			word &= word - 1
		}
	}
}

// EachAfter visits set document IDs strictly greater than after. Sparse
// postings seek with binary search and dense postings start at the matching
// word, so cursor pagination does not walk earlier result IDs.
func (b *Bitmap) EachAfter(after DocID, fn func(DocID) bool) {
	if b == nil {
		return
	}
	if !b.isDense() {
		i := sort.Search(len(b.sparse), func(i int) bool { return b.sparse[i] > after })
		for ; i < len(b.sparse); i++ {
			if !fn(b.sparse[i]) {
				return
			}
		}
		return
	}
	wi := int(after >> 6)
	if wi >= len(b.words) {
		return
	}
	w := b.words[wi] & (^uint64(0) << ((after & 63) + 1))
	if after&63 == 63 {
		w = 0
	}
	for ; ; wi++ {
		if wi >= len(b.words) {
			return
		}
		if wi != int(after>>6) {
			w = b.words[wi]
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			if !fn(DocID(wi*64 + tz)) {
				return
			}
			w &= w - 1
		}
	}
}
func (b *Bitmap) Words(max DocID) []uint64 {
	if b == nil {
		return nil
	}
	if b.isDense() {
		return append([]uint64(nil), b.words...)
	}
	w := make([]uint64, int((max+63)>>6))
	for _, id := range b.sparse {
		idx := int(id >> 6)
		if idx >= len(w) {
			nw := make([]uint64, idx+1)
			copy(nw, w)
			w = nw
		}
		w[idx] |= 1 << (id & 63)
	}
	return w
}
func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// CloneInto copies b into dst reusing dst's backing arrays, avoiding
// the two allocations Clone makes per call. Partition serving clones
// candidate bitmaps per query; pooling dst + CloneInto removes those
// allocations from the hot path. Returns dst.
func (b *Bitmap) CloneInto(dst *Bitmap) *Bitmap {
	if dst == nil {
		dst = NewBitmap()
	}
	if b == nil {
		dst.words = dst.words[:0]
		dst.sparse = dst.sparse[:0]
		return dst
	}
	dst.words = append(dst.words[:0], b.words...)
	dst.sparse = append(dst.sparse[:0], b.sparse...)
	return dst
}

// EachRange visits set IDs in [lo, hi) without scanning outside the
// range. Dense bitmaps start/end at the covering words; sparse
// postings binary-search the start.
func (b *Bitmap) EachRange(lo, hi DocID, fn func(DocID) bool) {
	if b == nil || lo >= hi {
		return
	}
	if !b.isDense() {
		i := sort.Search(len(b.sparse), func(i int) bool { return b.sparse[i] >= lo })
		for ; i < len(b.sparse) && b.sparse[i] < hi; i++ {
			if !fn(b.sparse[i]) {
				return
			}
		}
		return
	}
	wLo, wHi := int(lo>>6), int((hi-1)>>6)
	for wi := wLo; wi <= wHi && wi < len(b.words); wi++ {
		w := b.words[wi]
		if wi == wLo && lo&63 != 0 {
			w &= ^uint64(0) << (lo & 63)
		}
		if wi == wHi && hi&63 != 0 {
			w &= (uint64(1) << (hi & 63)) - 1
		}
		for w != 0 {
			id := DocID(wi*64 + bits.TrailingZeros64(w))
			if !fn(id) {
				return
			}
			w &= w - 1
		}
	}
}
