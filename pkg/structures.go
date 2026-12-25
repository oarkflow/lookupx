package lookupx

import "sort"

// Radix is a byte trie mapping keys to id lists. Prefix walks are
// deterministic (children visited in byte order).
type radixNode struct {
	children map[byte]*radixNode
	ids      []string
}

type Radix struct{ root *radixNode }

func NewRadix() *Radix { return &Radix{root: &radixNode{}} }
func (r *Radix) Add(key, id string) {
	n := r.root
	for i := 0; i < len(key); i++ {
		if n.children == nil {
			n.children = map[byte]*radixNode{}
		}
		c := key[i]
		nn := n.children[c]
		if nn == nil {
			nn = &radixNode{}
			n.children[c] = nn
		}
		n = nn
	}
	n.ids = append(n.ids, id)
}

func (r *Radix) node(key string) *radixNode {
	n := r.root
	for i := 0; i < len(key); i++ {
		if n.children == nil {
			return nil
		}
		n = n.children[key[i]]
		if n == nil {
			return nil
		}
	}
	return n
}

// Get returns ids stored under the exact key.
func (r *Radix) Get(key string) []string {
	n := r.node(key)
	if n == nil {
		return nil
	}
	return append([]string(nil), n.ids...)
}

// Delete removes one id from key; reports whether it was present.
func (r *Radix) Delete(key, id string) bool {
	n := r.node(key)
	if n == nil {
		return false
	}
	for i, x := range n.ids {
		if x == id {
			n.ids = append(n.ids[:i], n.ids[i+1:]...)
			return true
		}
	}
	return false
}

func (r *Radix) Prefix(prefix string) []string {
	n := r.node(prefix)
	if n == nil {
		return nil
	}
	out := make([]string, 0, 32)
	var walk func(*radixNode)
	walk = func(n *radixNode) {
		out = append(out, n.ids...)
		if len(n.children) == 0 {
			return
		}
		keys := make([]byte, 0, len(n.children))
		for c := range n.children {
			keys = append(keys, c)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		for _, c := range keys {
			walk(n.children[c])
		}
	}
	walk(n)
	return out
}

// ReverseRadix indexes reversed keys for suffix lookup. Reversal is
// rune-aware, so UTF-8 keys (e.g. Devanagari) stay intact.
type ReverseRadix struct{ r *Radix }

func NewReverseRadix() *ReverseRadix                  { return &ReverseRadix{NewRadix()} }
func (r *ReverseRadix) Add(key, id string)            { r.r.Add(reverseRunes(key), id) }
func (r *ReverseRadix) Suffix(suffix string) []string { return r.r.Prefix(reverseRunes(suffix)) }
func (r *ReverseRadix) Delete(key, id string) bool    { return r.r.Delete(reverseRunes(key), id) }
func reverseRunes(s string) string {
	rs := []rune(s)
	for i, j := 0, len(rs)-1; i < j; i, j = i+1, j-1 {
		rs[i], rs[j] = rs[j], rs[i]
	}
	return string(rs)
}
func reverseASCII(s string) string { return reverseRunes(s) }

// WeightedTerm is one FST completion with its weight.
type WeightedTerm struct {
	Term   string
	Weight int
}

// FST provides weighted prefix completion over a term set. Internally it is
// a sorted term array with binary-search range location (not a minimized
// finite-state transducer); completions are ranked by weight.
type FST struct {
	terms  map[string]int
	sorted []string
	dirty  bool
}

func NewFST() *FST { return &FST{terms: map[string]int{}} }
func (f *FST) Add(term string, weight int) {
	if _, ok := f.terms[term]; !ok {
		f.dirty = true
	}
	f.terms[term] = weight
}
func (f *FST) Delete(term string) {
	if _, ok := f.terms[term]; ok {
		delete(f.terms, term)
		f.dirty = true
	}
}
func (f *FST) ensureSorted() {
	if !f.dirty {
		return
	}
	f.sorted = f.sorted[:0]
	for t := range f.terms {
		f.sorted = append(f.sorted, t)
	}
	sort.Strings(f.sorted)
	f.dirty = false
}

// CompleteWeighted returns completions ranked by weight desc, then term asc.
func (f *FST) CompleteWeighted(prefix string, limit int) []WeightedTerm {
	f.ensureSorted()
	i := sort.SearchStrings(f.sorted, prefix)
	var out []WeightedTerm
	for ; i < len(f.sorted); i++ {
		t := f.sorted[i]
		if len(t) < len(prefix) || t[:len(prefix)] != prefix {
			break
		}
		out = append(out, WeightedTerm{t, f.terms[t]})
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Weight != out[b].Weight {
			return out[a].Weight > out[b].Weight
		}
		return out[a].Term < out[b].Term
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (f *FST) Complete(prefix string, limit int) []string {
	weighted := f.CompleteWeighted(prefix, limit)
	out := make([]string, len(weighted))
	for i, w := range weighted {
		out[i] = w.Term
	}
	return out
}

// PerfectHash is an FKS two-level perfect hash table: O(1) worst-case Get
// with two hash evaluations and no collision chains. Keys are stored for
// verification, so non-member keys correctly report absence.
type PerfectHash struct {
	keys    []string
	seed1   uint64
	buckets []phBucket
}
type phBucket struct {
	seed  uint64
	slots []int
}

func NewPerfectHash(keys []string) *PerfectHash {
	p := &PerfectHash{keys: append([]string(nil), keys...)}
	n := len(keys)
	if n == 0 {
		return p
	}
	for seed := uint64(0); ; seed++ {
		buckets := make([][]int, n)
		for i, k := range keys {
			b := hash64(k, seed) % uint64(n)
			buckets[b] = append(buckets[b], i)
		}
		total := 0
		for _, b := range buckets {
			total += len(b) * len(b)
		}
		if total <= 4*n {
			p.seed1 = seed
			p.buckets = make([]phBucket, n)
			for bi, members := range buckets {
				if len(members) == 0 {
					continue
				}
				size := len(members) * len(members)
				for s2 := uint64(0); ; s2++ {
					slots := make([]int, size)
					for i := range slots {
						slots[i] = -1
					}
					ok := true
					for _, ki := range members {
						pos := hash64(keys[ki], s2+1000) % uint64(size)
						if slots[pos] != -1 {
							ok = false
							break
						}
						slots[pos] = ki
					}
					if ok {
						p.buckets[bi] = phBucket{seed: s2 + 1000, slots: slots}
						break
					}
				}
			}
			return p
		}
	}
}

func (p *PerfectHash) Get(k string) (int, bool) {
	n := len(p.keys)
	if n == 0 {
		return 0, false
	}
	b := p.buckets[hash64(k, p.seed1)%uint64(n)]
	if len(b.slots) == 0 {
		return 0, false
	}
	ki := b.slots[hash64(k, b.seed)%uint64(len(b.slots))]
	if ki < 0 || p.keys[ki] != k {
		return 0, false
	}
	return ki, true
}

// Bloom is a classic Bloom filter (no deletions).
type Bloom struct {
	bits []uint64
	k    uint64
}

func NewBloom(size int, k uint64) *Bloom {
	if size <= 0 {
		size = 1024
	}
	if k == 0 {
		k = 3
	}
	return &Bloom{bits: make([]uint64, (size+63)/64), k: k}
}
func (b *Bloom) Add(s string) {
	for i := uint64(0); i < b.k; i++ {
		h := hash64(s, i) % uint64(len(b.bits)*64)
		b.bits[h>>6] |= 1 << (h & 63)
	}
}
func (b *Bloom) Has(s string) bool {
	for i := uint64(0); i < b.k; i++ {
		h := hash64(s, i) % uint64(len(b.bits)*64)
		if b.bits[h>>6]&(1<<(h&63)) == 0 {
			return false
		}
	}
	return true
}

// Cuckoo is a cuckoo filter: 4-slot buckets of 16-bit fingerprints with
// partial-key cuckoo hashing, supporting Add, Has and Delete.
type Cuckoo struct {
	buckets [][4]uint16
	count   int
}

func NewCuckoo(capacity int) *Cuckoo {
	if capacity < 4 {
		capacity = 4
	}
	nb := 1
	for nb*4 < capacity {
		nb <<= 1
	}
	return &Cuckoo{buckets: make([][4]uint16, nb)}
}

func cuckooFingerprint(s string) uint16 {
	fp := uint16(hash64(s, 0xC0FFEE) >> 48)
	if fp == 0 {
		fp = 1
	}
	return fp
}

func cuckooAltBucket(bucket int, fp uint16, nb int) int {
	mask := uint64(nb - 1)
	return int((uint64(bucket) ^ hash64(string([]byte{byte(fp >> 8), byte(fp)}), 13)) & mask)
}

func (c *Cuckoo) bucketPair(s string, fp uint16) (int, int) {
	mask := uint64(len(c.buckets) - 1)
	i1 := int(hash64(s, 7) & mask)
	return i1, cuckooAltBucket(i1, fp, len(c.buckets))
}

func (c *Cuckoo) Add(s string) bool {
	fp := cuckooFingerprint(s)
	i1, i2 := c.bucketPair(s, fp)
	for _, bi := range [2]int{i1, i2} {
		for slot := 0; slot < 4; slot++ {
			if c.buckets[bi][slot] == 0 {
				c.buckets[bi][slot] = fp
				c.count++
				return true
			}
		}
	}
	cur, curFP := i1, fp
	for kick := 0; kick < 500; kick++ {
		slot := kick % 4
		c.buckets[cur][slot], curFP = curFP, c.buckets[cur][slot]
		cur = cuckooAltBucket(cur, curFP, len(c.buckets))
		for slot := 0; slot < 4; slot++ {
			if c.buckets[cur][slot] == 0 {
				c.buckets[cur][slot] = curFP
				c.count++
				return true
			}
		}
	}
	return false
}

func (c *Cuckoo) Has(s string) bool {
	fp := cuckooFingerprint(s)
	i1, i2 := c.bucketPair(s, fp)
	for _, bi := range [2]int{i1, i2} {
		for slot := 0; slot < 4; slot++ {
			if c.buckets[bi][slot] == fp {
				return true
			}
		}
	}
	return false
}

// Delete removes one fingerprint for s; reports whether one was present.
func (c *Cuckoo) Delete(s string) bool {
	fp := cuckooFingerprint(s)
	i1, i2 := c.bucketPair(s, fp)
	for _, bi := range [2]int{i1, i2} {
		for slot := 0; slot < 4; slot++ {
			if c.buckets[bi][slot] == fp {
				c.buckets[bi][slot] = 0
				c.count--
				return true
			}
		}
	}
	return false
}

func (c *Cuckoo) Len() int { return c.count }

func hash64(s string, seed uint64) uint64 {
	var h uint64 = 1469598103934665603 + seed*1099511628211
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// QuantizeVector quantizes values assumed in [-1,1] to int8.
func QuantizeVector(v []float64) []int8 {
	out := make([]int8, len(v))
	for i, x := range v {
		if x > 1 {
			x = 1
		}
		if x < -1 {
			x = -1
		}
		out[i] = int8(x * 127)
	}
	return out
}
func DequantizeVector(v []int8) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = float64(x) / 127
	}
	return out
}

// QuantizeVectorScaled quantizes arbitrary-range values, returning the
// per-vector scale needed to dequantize.
func QuantizeVectorScaled(v []float64) ([]int8, float64) {
	fv := make([]float32, len(v))
	for i, x := range v {
		fv[i] = float32(x)
	}
	q, scale := quantizeInt8(fv)
	return q, float64(scale)
}

func DequantizeVectorScaled(v []int8, scale float64) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = float64(x) * scale
	}
	return out
}
