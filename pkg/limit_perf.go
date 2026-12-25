package lookupx

import (
	"bytes"
	"context"
	"math/bits"
	"sort"
	"sync"
	"unsafe"
	"weak"
)

// --- per-term caches (extraTF sorted entries + block-max norms) ---
//
// Both caches are keyed by weak pointer to the field index so dead
// indexes do not leak, and validated against fieldIndex.gen, which
// increments on every addTerm. Deletes do not bump gen: cached bounds
// may include deleted docs, which keeps them valid upper bounds, and
// cached extraTF entries for deleted docs are filtered by the seen
// stamp during scoring. avgdl/k1/b are part of the block-max entry and
// must match the current clause or the entry is rebuilt.

type extraEntry struct {
	id DocID
	tf uint16
}

type termCacheEntry struct {
	gen     uint64
	extra   []extraEntry // sorted by docID; nil if none/not built
	extraOK bool
	// blockMaxNorm[block] = max tfNorm over docs in block (idf-free).
	blockMaxNorm []float32
	avgdl        float64
	k1, b        float64
}

type fieldTermCache struct {
	mu    sync.Mutex
	terms map[string]*termCacheEntry
}

var termCaches sync.Map // weak.Pointer[fieldIndex] -> *fieldTermCache
var termCacheCount int64
var termCacheMu sync.Mutex

func cacheFor(fi *fieldIndex) *fieldTermCache {
	key := weak.Make(fi)
	if v, ok := termCaches.Load(key); ok {
		return v.(*fieldTermCache)
	}
	c := &fieldTermCache{terms: map[string]*termCacheEntry{}}
	v, loaded := termCaches.LoadOrStore(key, c)
	if !loaded {
		termCacheMu.Lock()
		termCacheCount++
		if termCacheCount > 1024 {
			// Prune dead field indexes.
			termCaches.Range(func(k, _ any) bool {
				if k.(weak.Pointer[fieldIndex]).Value() == nil {
					termCaches.Delete(k)
					termCacheCount--
				}
				return true
			})
		}
		termCacheMu.Unlock()
	}
	return v.(*fieldTermCache)
}

func (c *fieldTermCache) entry(fi *fieldIndex, term string) *termCacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.terms[term]
	if e == nil || e.gen != fi.gen {
		if len(c.terms) >= 8192 {
			c.terms = map[string]*termCacheEntry{}
		}
		e = &termCacheEntry{gen: fi.gen}
		c.terms[term] = e
	}
	return e
}

// sortedExtra returns extraTF entries for the term sorted by docID,
// building and caching them on first use after a write generation.
// Falls back to positions length when extraTF is absent (row-writer
// paths that only recorded positions).
func (rt *resolvedTerm) sortedExtra() []extraEntry {
	if len(rt.extra) == 0 && len(rt.pos) == 0 {
		return nil
	}
	c := cacheFor(rt.fi)
	e := c.entry(rt.fi, rt.term)
	c.mu.Lock()
	if e.extraOK {
		out := e.extra
		c.mu.Unlock()
		return out
	}
	c.mu.Unlock()
	var out []extraEntry
	if len(rt.extra) > 0 {
		out = make([]extraEntry, 0, len(rt.extra))
		for id, tf := range rt.extra {
			if tf > 1 {
				out = append(out, extraEntry{id, tf})
			}
		}
	} else {
		out = make([]extraEntry, 0, len(rt.pos))
		for id, p := range rt.pos {
			if len(p) > 1 {
				tf := len(p)
				if tf > 65535 {
					tf = 65535
				}
				out = append(out, extraEntry{id, uint16(tf)})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	c.mu.Lock()
	if e.gen == rt.fi.gen {
		e.extra, e.extraOK = out, true
	}
	c.mu.Unlock()
	return out
}

// blockMaxNorms returns per-128-doc-block maximum tfNorm for the term.
// Caller holds at least the index read lock.
func (rt *resolvedTerm) blockMaxNorms(ix *Index) []float32 {
	c := cacheFor(rt.fi)
	e := c.entry(rt.fi, rt.term)
	c.mu.Lock()
	if e.blockMaxNorm != nil && e.avgdl == rt.avgdl && e.k1 == rt.k1 && e.b == rt.b {
		out := e.blockMaxNorm
		c.mu.Unlock()
		return out
	}
	c.mu.Unlock()

	nBlocks := int(ix.nextDocID)/scoreBlockSize + 1
	out := make([]float32, nBlocks)
	docLengths := rt.fi.docLengths
	norm := func(tf float64, id DocID) float64 {
		dl := 1.0
		if int(id) < len(docLengths) && docLengths[id] > 0 {
			dl = float64(docLengths[id])
		}
		return tf * (rt.k1 + 1) / (tf + rt.k1*(1-rt.b+rt.b*dl/rt.avgdl))
	}
	visit := func(id DocID) {
		if s := float32(norm(1, id)); int(id)/scoreBlockSize < len(out) && s > out[int(id)/scoreBlockSize] {
			out[int(id)/scoreBlockSize] = s
		}
	}
	if rt.one != 0 {
		visit(rt.one)
	} else if rt.bm != nil {
		if rt.bm.isDense() {
			for wi, w := range rt.bm.words {
				for w != 0 {
					visit(DocID(wi*64 + bits.TrailingZeros64(w)))
					w &= w - 1
				}
			}
		} else {
			for _, id := range rt.bm.sparse {
				visit(id)
			}
		}
	}
	// tf>1 docs can exceed the tf=1 norm for their block.
	for _, en := range rt.sortedExtra() {
		if s := float32(norm(float64(en.tf), en.id)); int(en.id)/scoreBlockSize < len(out) && s > out[int(en.id)/scoreBlockSize] {
			out[int(en.id)/scoreBlockSize] = s
		}
	}
	c.mu.Lock()
	if e.gen == rt.fi.gen {
		e.blockMaxNorm, e.avgdl, e.k1, e.b = out, rt.avgdl, rt.k1, rt.b
	}
	c.mu.Unlock()
	return out
}

// --- positions arena compaction ---

// CompactPositionsArena rewrites every positions slice in the field to
// share one backing array, eliminating per-(term,doc) allocation
// overhead and fragmentation. The map type is unchanged, so phrase
// queries and persistence keep working; appends to a slice (new docs
// for an existing term/doc) reallocate as usual because cap == len.
// Caller must hold the index write lock (Freeze does).
// Returns (entries, positions, arenaBytes).
func CompactPositionsArena(fi *fieldIndex) (int, int, int) {
	if fi == nil || len(fi.positions) == 0 {
		return 0, 0, 0
	}
	total, entries := 0, 0
	for _, docs := range fi.positions {
		entries += len(docs)
		for _, pos := range docs {
			total += len(pos)
		}
	}
	if total == 0 {
		return entries, 0, 0
	}
	arena := make([]uint32, 0, total)
	for _, docs := range fi.positions {
		for id, pos := range docs {
			start := len(arena)
			arena = append(arena, pos...)
			docs[id] = arena[start : start+len(pos) : start+len(pos)]
		}
	}
	return entries, total, total * 4
}

// PositionsHeapEstimate estimates heap bytes held by a positions map:
// map buckets/entries plus slice backing arrays. Used by tests/docs to
// measure compaction; it is an estimate, not runtime accounting.
func PositionsHeapEstimate(fi *fieldIndex) int64 {
	if fi == nil {
		return 0
	}
	type span struct{ lo, hi uintptr }
	var spans []span
	var n int64
	for _, docs := range fi.positions {
		n += 128 // outer map entry + inner map header/buckets base
		for _, pos := range docs {
			n += 48 // inner map entry incl. slice header
			if len(pos) > 0 {
				lo := uintptr(unsafe.Pointer(&pos[0]))
				spans = append(spans, span{lo, lo + uintptr(len(pos)*4)})
			}
		}
	}
	// Count each backing array once: arena slices overlap into one
	// span; standalone slices are disjoint (min size class 16B).
	sort.Slice(spans, func(i, j int) bool { return spans[i].lo < spans[j].lo })
	var curLo, curHi uintptr
	for _, sp := range spans {
		if sp.lo > curHi {
			if curHi > curLo {
				n += int64(max(curHi-curLo, 16))
			}
			curLo, curHi = sp.lo, sp.hi
		} else if sp.hi > curHi {
			curHi = sp.hi
		}
	}
	if curHi > curLo {
		n += int64(max(curHi-curLo, 16))
	}
	return n
}

// --- compressed segment (codec) encode/decode with legacy fallback ---
//
// The mapped partition format (segment.dat, LXMM) is uncompressed so
// pages can be mmap-served. For storage-bound deployments this codec
// segment is the compressed alternative: snapshot dump under the read
// lock (copy), encode outside the lock so writers are not paused for
// the encode, checksummed envelope, atomic file replace.

const compressedSegmentMagic = "LXCS"

// EncodeCompressedSegment snapshots the index and returns the
// checksummed compressed segment bytes. The index lock is held only
// for the dump copy, not for encoding.
func (ix *Index) EncodeCompressedSegment() ([]byte, error) {
	ix.mu.RLock()
	dump, err := ix.persistentDumpLocked()
	ix.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	payload, err := encodeDumpCodec(dump)
	if err != nil {
		return nil, err
	}
	return encodeEnvelope(compressedSegmentMagic, payload)
}

// DecodeCompressedSegment decodes a compressed segment into a new
// index. It also accepts legacy payloads for migration: mapped
// segment.dat (LXMM) and gob/gzip persistent dumps, detected by magic.
func DecodeCompressedSegment(data []byte, cfg Config) (*Index, error) {
	var dump persistentDump
	switch {
	case len(data) >= 4 && string(data[:4]) == compressedSegmentMagic:
		payload, err := decodeEnvelope(data, compressedSegmentMagic)
		if err != nil {
			return nil, err
		}
		d, err := decodeDumpCodec(payload)
		if err != nil {
			return nil, err
		}
		dump = *d
	case len(data) >= len(mappedMagic) && isMappedMagic(string(data[:len(mappedMagic)])):
		if err := decodeMapped(data, &dump, false); err != nil {
			return nil, err
		}
	default:
		if err := decodePersistent(bytes.NewReader(data), &dump); err != nil {
			return nil, err
		}
	}
	if cfg.Schema.Fields != nil {
		dump.Config.Schema = cfg.Schema
	}
	dump.Config.InitialCapacity = 0
	ix, err := New(dump.Config)
	if err != nil {
		return nil, err
	}
	if err := restoreValidatedDump(ix, &dump); err != nil {
		_ = ix.Close()
		return nil, err
	}
	return ix, nil
}

// SaveCompressedSegmentFile atomically writes a compressed segment.
// Writers are paused only for the in-memory dump copy.
func (ix *Index) SaveCompressedSegmentFile(ctx context.Context, path string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	data, err := ix.EncodeCompressedSegment()
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := writeSyncedFile(path, data, 0o600); err != nil {
		return 0, err
	}
	return int64(len(data)), nil
}

// LoadCompressedSegmentFile reads a compressed (or legacy mapped/gob)
// segment file into a new index.
func LoadCompressedSegmentFile(ctx context.Context, path string, cfg Config) (*Index, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := readFileBounded(path, MaxSegmentFileBytes)
	if err != nil {
		return nil, err
	}
	return DecodeCompressedSegment(data, cfg)
}
