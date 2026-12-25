package lookupx

import (
	"context"
	"errors"
	"sync"
)

// Per-index extension state kept outside Index itself, so persistent
// segments, composite lookup, frozen mode and plan/task metadata can be
// attached to any index instance without changing its public constructor.

type indexExtras struct {
	mu                sync.RWMutex
	frozen            bool
	composite         *TupleCompositeIndex // deprecated/domain-specific wrapper
	genericComposites map[string]*CompositeIndex
	planner           *QueryPlanCache
	storeDir          string
	// Storage-hardening state (segment_codec.go / maintenance.go).
	readOnly      bool
	refs          int
	refsZero      chan struct{} // closed when refs drops to 0 while closing
	closing       bool
	snapshotSeq   uint64
	walCorrupt    uint64
	limits        StorageLimits
	limitsSet     bool
	autoCompact   AutoCompactPolicy
	durability    DurabilityMode
	checkpoint    CheckpointBinding
	hasCheckpoint bool
}

var extraIndexes sync.Map // map[*Index]*indexExtras

func extras(ix *Index) *indexExtras {
	if ix == nil {
		return nil
	}
	if ix.extrasPtr != nil {
		return ix.extrasPtr
	}
	if v, ok := extraIndexes.Load(ix); ok {
		ix.extrasPtr = v.(*indexExtras)
		return ix.extrasPtr
	}
	ex := &indexExtras{planner: NewQueryPlanCache(1024)}
	v, _ := extraIndexes.LoadOrStore(ix, ex)
	ix.extrasPtr = v.(*indexExtras)
	return ix.extrasPtr
}

// Freeze compacts and prepares read-mostly acceleration structures. It is safe to
// call after a full or incremental load. Mutable operations still work, but the
// method records that readers can use frozen fast paths and builds the composite
// record index when possible.
func (ix *Index) Freeze() error {
	if ix == nil {
		return errors.New("nil index")
	}
	// Write lock: Freeze rewrites positions slices into arenas.
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for _, fi := range ix.fields {
		CompactPositionsArena(fi)
	}
	ex := extras(ix)
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.composite == nil && ix.fields["term"] != nil && ix.fields["group_id"] != nil && ix.fields["date_key"] != nil {
		ex.composite = NewTupleCompositeIndex()
		if err := ex.composite.buildLocked(ix); err != nil {
			return err
		}
	}
	ex.frozen = true
	return nil
}

func (ix *Index) IsFrozen() bool {
	ex := extras(ix)
	if ex == nil {
		return false
	}
	ex.mu.RLock()
	v := ex.frozen
	ex.mu.RUnlock()
	return v
}

// FreezeReadOnly freezes and marks the index read-only: mutations then fail
// with ErrReadOnly. Plain Freeze remains a read-mostly optimization hint.
func (ix *Index) FreezeReadOnly() error {
	if err := ix.Freeze(); err != nil {
		return err
	}
	ix.SetReadOnly(true)
	return nil
}

// SetReadOnly toggles mutation rejection. Mapped serving partitions are
// always treated read-only regardless of this flag.
func (ix *Index) SetReadOnly(ro bool) {
	ex := extras(ix)
	ex.mu.Lock()
	ex.readOnly = ro
	ex.mu.Unlock()
}

func (ix *Index) IsReadOnly() bool {
	if ix == nil {
		return true
	}
	ix.mu.RLock()
	mapped := ix.mappedRelease != nil
	ix.mu.RUnlock()
	if mapped {
		return true
	}
	ex := extras(ix)
	ex.mu.RLock()
	defer ex.mu.RUnlock()
	return ex.readOnly
}

// guardMutationLocked rejects mutations on closed/read-only/mapped indexes.
// Callers hold ix.mu (read or write). Enforced from validateDocumentLocked
// (upsert path) and applyRecordLocked (source path); Delete/BatchDelete in
// index.go still need the same check — see integrator note.
func (ix *Index) guardMutationLocked() error {
	if ix.closed {
		return ErrClosed
	}
	if ix.mappedRelease != nil {
		return ErrReadOnly
	}
	ex := extras(ix)
	ex.mu.RLock()
	ro := ex.readOnly
	ex.mu.RUnlock()
	if ro {
		return ErrReadOnly
	}
	return nil
}

// GuardMutation is the exported form for layers outside the package files.
func (ix *Index) GuardMutation() error {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.guardMutationLocked()
}

// SetStorageLimits sets admission limits enforced on document writes.
func (ix *Index) SetStorageLimits(l StorageLimits) {
	ex := extras(ix)
	ex.mu.Lock()
	ex.limits, ex.limitsSet = l, true
	ex.mu.Unlock()
}

func (ix *Index) storageLimits() StorageLimits {
	ex := extras(ix)
	ex.mu.RLock()
	defer ex.mu.RUnlock()
	if ex.limitsSet {
		return ex.limits
	}
	return DefaultStorageLimits()
}

// AcquireReader leases the index so CloseIndexSafely defers unmap/close
// until the lease is released. Returns ErrClosed if closing/closed.
func (ix *Index) AcquireReader() (release func(), err error) {
	ix.mu.RLock()
	closed := ix.closed
	ix.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	ex := extras(ix)
	ex.mu.Lock()
	if ex.closing {
		ex.mu.Unlock()
		return nil, ErrClosed
	}
	ex.refs++
	ex.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			ex.mu.Lock()
			ex.refs--
			if ex.refs == 0 && ex.refsZero != nil {
				close(ex.refsZero)
				ex.refsZero = nil
			}
			ex.mu.Unlock()
		})
	}, nil
}

// CloseIndexSafely flushes the WAL, waits for reader leases to drain
// (bounded by ctx), then closes. Prevents munmap-under-reader SIGSEGV for
// callers that lease via AcquireReader / partition cache.
func (ix *Index) CloseIndexSafely(ctx context.Context) error {
	if ix == nil {
		return nil
	}
	ex := extras(ix)
	ex.mu.Lock()
	ex.closing = true
	var wait chan struct{}
	if ex.refs > 0 {
		if ex.refsZero == nil {
			ex.refsZero = make(chan struct{})
		}
		wait = ex.refsZero
	}
	ex.mu.Unlock()
	if wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	_ = ix.Flush() // durability: WAL sync before close (no-op without WAL)
	return ix.Close()
}
