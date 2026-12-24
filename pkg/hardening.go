package pkg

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
	if doc == nil {
		return nil
	}
	for _, sf := range ix.fieldList {
		if sf.opt.Kind != FieldVector && sf.opt.Dim <= 0 {
			continue
		}
		v, ok := doc[sf.name]
		if !ok || v == nil {
			continue
		}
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
	for key, ids := range fi.positions {
		for id := range ids {
			if ix.deleted.Has(id) {
				delete(ids, id)
			}
		}
		if len(ids) == 0 {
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
