package lookupx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
)

// validateDocumentLocked performs mutation preflight checks while the caller
// holds ix.mu. It prevents partially indexed documents caused by bad vector
// values, dimension mismatches, NaN/Inf coordinates, or unsupported vector
// encodings.
func (ix *Index) validateDocumentLocked(doc Document) error {
	if err := ix.guardMutationLocked(); err != nil {
		return err
	}
	if doc == nil {
		return nil
	}
	// Single-pass preflight: admission limits + non-finite + numeric/time/
	// geo/vector validity. (Previously three separate doc iterations.)
	lim := ix.storageLimits().withDefaults()
	if len(doc) > lim.MaxFields {
		return fmt.Errorf("%w: document has %d fields (max %d)", ErrTooLarge, len(doc), lim.MaxFields)
	}
	total := 0
	for name, v := range doc {
		if s, ok := v.(string); ok && len(s) > lim.MaxFieldBytes {
			return fmt.Errorf("%w: field %q is %d bytes (max %d)", ErrTooLarge, name, len(s), lim.MaxFieldBytes)
		}
		if vec, ok := v.([]float64); ok && len(vec) > lim.MaxVectorDim {
			return fmt.Errorf("%w: field %q vector dim %d (max %d)", ErrTooLarge, name, len(vec), lim.MaxVectorDim)
		}
		if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			return fmt.Errorf("field %q contains non-finite number", name)
		}
		total += len(name) + estimateValueBytes(v, 0)
		if total > lim.MaxDocBytes {
			return fmt.Errorf("%w: document exceeds %d bytes", ErrTooLarge, lim.MaxDocBytes)
		}
	}
	for _, sf := range ix.fieldList {
		v, ok := doc[sf.name]
		if !ok || v == nil {
			continue
		}
		switch sf.opt.Kind {
		case FieldInt, FieldFloat:
			for _, e := range ix.sliceValuesInto(v) {
				if str, isStr := e.(string); isStr && str == "" {
					continue
				}
				f, ok := toFloatScalar(e)
				if !ok {
					return fmt.Errorf("%w: field %q value %v is not numeric", ErrInvalidDocument, sf.name, e)
				}
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("%w: field %q value is not finite", ErrInvalidDocument, sf.name)
				}
			}
		case FieldTime:
			for _, e := range ix.sliceValuesInto(v) {
				if str, isStr := e.(string); isStr {
					if str == "" {
						continue
					}
					if sf.opt.TimeFormat != "" {
						if _, err := parseTemporalValue(str, sf.opt.TimeFormat); err != nil {
							return fmt.Errorf("%w: field %q: %v", ErrInvalidDocument, sf.name, err)
						}
					} else if _, ok := toFloatScalar(str); !ok {
						return fmt.Errorf("%w: field %q value %q is not a time", ErrInvalidDocument, sf.name, str)
					}
				} else if f, ok := toFloatScalar(e); !ok || math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("%w: field %q value %v is not a time", ErrInvalidDocument, sf.name, e)
				}
			}
		case FieldGeo:
			if _, ok := parseGeoValue(v); !ok {
				return fmt.Errorf("%w: field %q value %v is not a valid geo point", ErrInvalidDocument, sf.name, v)
			}
		}
		if sf.opt.Kind == FieldVector || sf.opt.Dim > 0 {
			vec, ok := toVector(v)
			if !ok {
				return fmt.Errorf("vector field %q must be []float64, []int, or JSON numeric array", sf.name)
			}
			if len(vec) == 0 {
				return fmt.Errorf("vector field %q must not be empty", sf.name)
			}
			if sf.opt.Dim > 0 && len(vec) != sf.opt.Dim {
				return fmt.Errorf("vector field %q dimension mismatch: got %d want %d", sf.name, len(vec), sf.opt.Dim)
			}
			for i, x := range vec {
				if math.IsNaN(x) || math.IsInf(x, 0) {
					return fmt.Errorf("vector field %q contains non-finite value at dimension %d", sf.name, i)
				}
			}
		}
	}
	return nil
}

// Compact removes deleted postings without renumbering live documents.
func (ix *Index) Compact() error { return ix.compact(context.Background()) }

// CompactAsync schedules one compaction. Cancellation is checked between
// fields. Each field is individually consistent when its write lock is released.
func (ix *Index) CompactAsync(ctx context.Context) <-chan error {
	done := make(chan error, 1)
	go func() { defer close(done); done <- ix.compact(ctx) }()
	return done
}

func (ix *Index) compact(ctx context.Context) error {
	if ix == nil {
		return errors.New("nil index")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ix.mu.RLock()
	mapped, deleted := ix.mappedRelease != nil, ix.hasDeletes
	ix.mu.RUnlock()
	if mapped {
		return errors.New("cannot compact a mapped serving partition")
	}
	if err := ix.RebuildVectorIndexes(); err != nil || !deleted {
		return err
	}
	for name, opt := range ix.cfg.Schema.Fields {
		if opt.IndexAlias != "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ix.mu.Lock()
		ix.compactFieldLocked(name)
		ix.mu.Unlock()
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.deleted.Each(func(id DocID) bool {
		if int(id) < len(ix.docs) {
			ix.docs[id] = nil
		}
		delete(ix.expires, id)
		return true
	})
	return nil
}

func (ix *Index) compactFieldLocked(name string) {
	fi := ix.fields[name]
	if fi == nil {
		return
	}
	for _, one := range []map[string]DocID{fi.unique, fi.termOne, fi.prefixOne, fi.suffixOne, fi.ngramOne, fi.phraseOne} {
		for key, id := range one {
			if ix.deleted.Has(id) {
				delete(one, key)
			}
		}
	}
	for _, many := range []map[string]*Bitmap{fi.terms, fi.prefix, fi.suffix, fi.ngram, fi.phrases} {
		for key, b := range many {
			b.andNot(ix.deleted)
			if b.Empty() {
				delete(many, key)
			}
		}
	}
	for key, single := range fi.singles {
		single.docs.andNot(ix.deleted)
		if single.docs.Empty() {
			delete(fi.singles, key)
		}
	}
	for key, ids := range fi.positions {
		for id := range ids {
			if ix.deleted.Has(id) {
				delete(ids, id)
			}
		}
		if len(ids) == 0 && fi.singles[key] == nil {
			delete(fi.positions, key)
		}
	}
	for key, ids := range fi.extraTF {
		for id := range ids {
			if ix.deleted.Has(id) {
				delete(ids, id)
			}
		}
		if len(ids) == 0 {
			delete(fi.extraTF, key)
		}
	}
	for first, terms := range fi.fuzzyTerms {
		kept := terms[:0]
		for _, term := range terms {
			if fi.terms[term] != nil || fi.termOne[term] != 0 || fi.unique[term] != 0 {
				kept = append(kept, term)
			}
		}
		clear(terms[len(kept):])
		fi.fuzzyTerms[first] = kept
	}
	fi.exists.andNot(ix.deleted)
	fi.termKeys = nil
	fi.patternCache = nil
	fi.patternCacheOrder = nil
	fi.patternCacheBytes = 0
	if ex := ix.numericExists[name]; ex != nil {
		ex.andNot(ix.deleted)
		ix.numDirty[name] = true
	}
	ix.deleted.Each(func(id DocID) bool {
		if int(id) < len(fi.docLengths) {
			fi.totalTokens -= uint64(fi.docLengths[id])
			fi.docLengths[id] = 0
		}
		if col := ix.strings[name]; int(id) < len(col) {
			col[id] = ""
		}
		delete(ix.numeric[name], id)
		delete(ix.ip4[name], id)
		return true
	})
	if ix.ip4[name] != nil {
		ix.ip4Dirty[name] = true
	}
}

// RebuildVectorIndexes rebuilds every vector ANN graph from currently live
// vectors. It is safe to run online, but it takes the index write lock while the
// live vector maps are swapped.
func (ix *Index) RebuildVectorIndexes() error {
	if ix == nil {
		return errors.New("nil index")
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	newVectors := make(map[string]map[DocID][]float64, len(ix.vectors))
	newANNs := make(map[string]*VectorANN, len(ix.anns))
	for _, sf := range ix.fieldList {
		if sf.opt.Kind != FieldVector && sf.opt.Dim <= 0 {
			continue
		}
		field := sf.name
		old := ix.vectors[field]
		live := make(map[DocID][]float64, len(old))
		ann := newVectorANNWithOptions(sf.opt, len(old))
		for did, vec := range old {
			if ix.isDeletedOrExpiredLocked(did) {
				continue
			}
			if sf.opt.Dim > 0 && len(vec) != sf.opt.Dim {
				return fmt.Errorf("vector field %q stored dimension mismatch for doc %d: got %d want %d", field, did, len(vec), sf.opt.Dim)
			}
			copyVec := append([]float64(nil), vec...)
			live[did] = copyVec
			ann.Add(did, copyVec)
		}
		newVectors[field] = live
		newANNs[field] = ann
	}
	ix.vectors = newVectors
	ix.anns = newANNs
	return nil
}

func (a *VectorANN) NodeCount() int {
	if a == nil {
		return 0
	}
	a.mu.RLock()
	n := len(a.nodes)
	a.mu.RUnlock()
	return n
}

func syncDir(path string) error {
	if path == "" {
		path = "."
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// AutoCompactPolicy triggers compaction when tombstones accumulate.
type AutoCompactPolicy struct {
	DeletedRatio float64 // deleted/(live+deleted) threshold, e.g. 0.3
	MinDeleted   int     // minimum tombstones before triggering
	ForceMerge   bool    // renumber (true) vs posting prune (false)
}

func (ix *Index) SetAutoCompactPolicy(p AutoCompactPolicy) {
	ex := extras(ix)
	ex.mu.Lock()
	ex.autoCompact = p
	ex.mu.Unlock()
}

// MaybeAutoCompact compacts if the configured policy threshold is met.
func (ix *Index) MaybeAutoCompact(ctx context.Context) (bool, error) {
	ex := extras(ix)
	ex.mu.RLock()
	pol := ex.autoCompact
	ex.mu.RUnlock()
	if pol.DeletedRatio <= 0 && pol.MinDeleted <= 0 {
		return false, nil
	}
	ix.mu.RLock()
	deleted := ix.deleted.Count()
	live := ix.countLiveLocked(ix.live)
	ix.mu.RUnlock()
	total := deleted + live
	if total == 0 || deleted < pol.MinDeleted {
		return false, nil
	}
	if pol.DeletedRatio > 0 && float64(deleted)/float64(total) < pol.DeletedRatio {
		return false, nil
	}
	if pol.ForceMerge {
		return true, ix.ForceMerge(ctx)
	}
	return true, ix.compact(ctx)
}

// SweepExpired tombstones TTL-expired documents so space can be reclaimed
// by compaction. Returns the number swept.
func (ix *Index) SweepExpired() (int, error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if err := ix.guardMutationLocked(); err != nil {
		return 0, err
	}
	if !ix.hasTTL {
		return 0, nil
	}
	now := ix.clock.Unix()
	swept := 0
	for id, exp := range ix.expires {
		if exp > 0 && exp <= now && !ix.deleted.Has(id) {
			ix.deleted.Add(id)
			ix.live.Remove(id)
			ix.hasDeletes = true
			if ext := ix.externalID(id); ext != "" {
				delete(ix.extToDoc, ext)
			}
			swept++
		}
	}
	return swept, nil
}

// ForceMerge renumbers live documents densely, dropping tombstones and
// expired docs, shrinking every column/posting structure. This is the
// space-reclaiming merge; plain Compact only prunes postings in place.
func (ix *Index) ForceMerge(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ix.mu.RLock()
	if ix.mappedRelease != nil {
		ix.mu.RUnlock()
		return ErrReadOnly
	}
	if err := ix.guardMutationLocked(); err != nil {
		ix.mu.RUnlock()
		return err
	}
	dump, err := ix.persistentDumpLocked()
	// Determine survivors under the same lock snapshot.
	remap := make(map[DocID]DocID)
	var survivors []DocID
	for id := DocID(1); id < ix.nextDocID; id++ {
		if ix.live.Has(id) && !ix.deleted.Has(id) && !ix.isDeletedOrExpiredLocked(id) {
			remap[id] = DocID(len(survivors) + 1)
			survivors = append(survivors, id)
		}
	}
	ix.mu.RUnlock()
	if err != nil {
		return err
	}
	merged := mergeDump(dump, remap, survivors)
	if err := ctx.Err(); err != nil {
		return err
	}
	return restoreValidatedDump(ix, merged)
}

// ForceMergeAndPersist force-merges, saves a new generation, then truncates
// the WAL guarded by the saved snapshot seq.
func (ix *Index) ForceMergeAndPersist(ctx context.Context, store PersistentStore, indexID string) (PersistentManifest, error) {
	if err := ix.ForceMerge(ctx); err != nil {
		return PersistentManifest{}, err
	}
	man, err := store.SaveIndex(ctx, indexID, ix)
	if err != nil {
		return man, err
	}
	if ix.cfg.WALPath != "" {
		if err := ix.TruncateWALGuarded(man.WALSeq); err != nil {
			return man, err
		}
	}
	return man, nil
}

func mergeDump(d *persistentDump, remap map[DocID]DocID, survivors []DocID) *persistentDump {
	out := &persistentDump{
		Config: d.Config, NextDocID: DocID(len(survivors) + 1),
		DocToExt: make([]string, len(survivors)+1),
		Fields:   map[string]fieldDump{}, NumericDense: map[string][]float64{},
		NumericExists: map[string][]uint64{}, Strings: map[string]map[DocID]string{},
		StringColumns: map[string][]string{}, IP4: map[string]map[DocID]uint32{},
		Vectors: map[string]map[DocID][]float64{}, Expires: map[DocID]int64{},
		HasTTL: d.HasTTL, Frozen: d.Frozen,
	}
	if d.ExtToDoc != nil {
		out.ExtToDoc = map[string]DocID{}
	}
	if d.Docs != nil {
		out.Docs = make([]Document, len(survivors)+1)
	}
	liveIDs := make([]DocID, 0, len(survivors))
	for _, old := range survivors {
		nw := remap[old]
		liveIDs = append(liveIDs, nw)
		if int(old) < len(d.DocToExt) {
			out.DocToExt[nw] = d.DocToExt[old]
			if out.ExtToDoc != nil && d.DocToExt[old] != "" {
				out.ExtToDoc[d.DocToExt[old]] = nw
			}
		}
		if out.Docs != nil && int(old) < len(d.Docs) {
			out.Docs[nw] = d.Docs[old]
		}
		if exp, ok := d.Expires[old]; ok {
			out.Expires[nw] = exp
		}
	}
	out.Live = docIDsToWords(liveIDs)
	remapList := func(ids []DocID) []DocID {
		var res []DocID
		for _, id := range ids {
			if nw, ok := remap[id]; ok {
				res = append(res, nw)
			}
		}
		return res
	}
	remapPostings := func(dense map[string][]uint64, sparse map[string][]DocID, one map[string]DocID) (map[string][]DocID, map[string]DocID) {
		newSparse := map[string][]DocID{}
		newOne := map[string]DocID{}
		add := func(term string, ids []DocID) {
			mapped := remapList(ids)
			if len(mapped) == 1 {
				newOne[term] = mapped[0]
			} else if len(mapped) > 1 {
				newSparse[term] = mapped
			}
		}
		for term, words := range dense {
			add(term, bitmapDocIDs(words, nil))
		}
		for term, ids := range sparse {
			add(term, ids)
		}
		for term, id := range one {
			if nw, ok := remap[id]; ok {
				newOne[term] = nw
			}
		}
		return newSparse, newOne
	}
	for name, fd := range d.Fields {
		var nf fieldDump
		nf.TermsSparse, nf.TermOne = remapPostings(fd.Terms, fd.TermsSparse, fd.TermOne)
		nf.PrefixSparse, nf.PrefixOne = remapPostings(fd.Prefix, fd.PrefixSparse, fd.PrefixOne)
		nf.SuffixSparse, nf.SuffixOne = remapPostings(fd.Suffix, fd.SuffixSparse, fd.SuffixOne)
		nf.NgramSparse, nf.NgramOne = remapPostings(fd.Ngram, fd.NgramSparse, fd.NgramOne)
		nf.Unique = map[string]DocID{}
		for term, id := range fd.Unique {
			if nw, ok := remap[id]; ok {
				nf.Unique[term] = nw
			}
		}
		nf.Exists = docIDsToWords(remapList(bitmapDocIDs(fd.Exists, nil)))
		nf.DocLengths = make([]uint32, len(survivors)+1)
		for _, old := range survivors {
			if int(old) < len(fd.DocLengths) {
				nf.DocLengths[remap[old]] = fd.DocLengths[old]
				nf.TotalTokens += uint64(fd.DocLengths[old])
			}
		}
		nf.Positions = map[string]map[DocID][]uint32{}
		for term, docs := range fd.Positions {
			nd := map[DocID][]uint32{}
			for id, pos := range docs {
				if nw, ok := remap[id]; ok {
					nd[nw] = pos
				}
			}
			if len(nd) > 0 {
				nf.Positions[term] = nd
			}
		}
		nf.ExtraTF = map[string]map[DocID]uint16{}
		for term, docs := range fd.ExtraTF {
			nd := map[DocID]uint16{}
			for id, tf := range docs {
				if nw, ok := remap[id]; ok {
					nd[nw] = tf
				}
			}
			if len(nd) > 0 {
				nf.ExtraTF[term] = nd
			}
		}
		out.Fields[name] = nf
	}
	for name, col := range d.NumericDense {
		nc := make([]float64, len(survivors)+1)
		for _, old := range survivors {
			if int(old) < len(col) {
				nc[remap[old]] = col[old]
			}
		}
		out.NumericDense[name] = nc
	}
	for name, words := range d.NumericExists {
		out.NumericExists[name] = docIDsToWords(remapList(bitmapDocIDs(words, nil)))
	}
	for name, col := range d.StringColumns {
		nc := make([]string, len(survivors)+1)
		for _, old := range survivors {
			if int(old) < len(col) {
				nc[remap[old]] = col[old]
			}
		}
		out.StringColumns[name] = nc
	}
	for name, m := range d.Strings {
		nm := map[DocID]string{}
		for id, v := range m {
			if nw, ok := remap[id]; ok {
				nm[nw] = v
			}
		}
		out.Strings[name] = nm
	}
	for name, m := range d.IP4 {
		nm := map[DocID]uint32{}
		for id, v := range m {
			if nw, ok := remap[id]; ok {
				nm[nw] = v
			}
		}
		out.IP4[name] = nm
	}
	for name, m := range d.Vectors {
		nm := map[DocID][]float64{}
		for id, v := range m {
			if nw, ok := remap[id]; ok {
				nm[nw] = v
			}
		}
		out.Vectors[name] = nm
	}
	// Composite accelerator is derived; dropped and rebuilt on Freeze.
	return out
}
