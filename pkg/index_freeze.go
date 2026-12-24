package pkg

import (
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
}

var extraIndexes sync.Map // map[*Index]*indexExtras

func extras(ix *Index) *indexExtras {
	if ix == nil {
		return nil
	}
	if v, ok := extraIndexes.Load(ix); ok {
		return v.(*indexExtras)
	}
	ex := &indexExtras{planner: NewQueryPlanCache(1024)}
	v, _ := extraIndexes.LoadOrStore(ix, ex)
	return v.(*indexExtras)
}

// Freeze compacts and prepares read-mostly acceleration structures. It is safe to
// call after a full or incremental load. Mutable operations still work, but the
// method records that readers can use frozen fast paths and builds the composite
// record index when possible.
func (ix *Index) Freeze() error {
	if ix == nil {
		return errors.New("nil index")
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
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
