package lookupx

import (
	"strconv"
	"strings"
	"sync"
)

// A latest-per-group rule must select dates across the whole dataset before
// each partition applies its page limit. Merging partition-local top hits can
// otherwise return an older date, or omit a group's true latest record.
type partitionLatestQuery struct {
	rule    latestPerGroupQuery
	maxima  *groupMaxima
	matches *Bitmap
}

func latestGroupKey(ix *Index, fields []string, id DocID) (string, bool) {
	if len(fields) == 1 {
		field := fields[0]
		raw, ok := ix.stringValue(field, id)
		return normalize(raw, ix.cfg.Schema.Fields[field].Lowercase), ok
	}
	var b strings.Builder
	for _, field := range fields {
		if int(id) >= ix.stringColumnLen(field) {
			return "", false
		}
		raw, _ := ix.stringValue(field, id)
		value := normalize(raw, ix.cfg.Schema.Fields[field].Lowercase)
		b.WriteString(strconv.Itoa(len(value)))
		b.WriteByte(58)
		b.WriteString(value)
	}
	return b.String(), true
}
func (q partitionLatestQuery) eval(ix *Index) *Bitmap {
	candidates := q.matches
	if candidates == nil {
		candidates = q.rule.Candidate.eval(ix)
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	dates, exists := ix.numericDense[q.rule.DateField], ix.numericExists[q.rule.DateField]
	out := NewBitmap()
	candidates.Each(func(id DocID) bool {
		if id == 0 || int(id) >= len(dates) || exists == nil || !exists.Has(id) || ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if key, ok := latestGroupKey(ix, q.rule.GroupBy, id); ok {
			if index, found := q.maxima.ids[key]; found && dates[id] == q.maxima.dates[index] {
				out.Add(id)
			}
		}
		return true
	})
	return out
}
func (q partitionLatestQuery) accumulate(ix *Index) *Bitmap {
	candidates := q.rule.Candidate.eval(ix)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	dates, exists := ix.numericDense[q.rule.DateField], ix.numericExists[q.rule.DateField]
	candidates.Each(func(id DocID) bool {
		if int(id) >= len(dates) || !exists.Has(id) || ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		key, ok := latestGroupKey(ix, q.rule.GroupBy, id)
		if !ok {
			return true
		}
		q.maxima.record(key, dates[id])
		return true
	})
	return candidates
}

// Only distinct keys cross the lease boundary. A builder appends to
// immutable string prefixes so each distinct key need not allocate separately.
type groupMaxima struct {
	ids   map[string]int
	dates []float64
	keys  strings.Builder
}

func (g *groupMaxima) record(key string, date float64) {
	if n, ok := g.ids[key]; ok {
		g.dates[n] = max(g.dates[n], date)
		return
	}
	offset := g.keys.Len()
	g.keys.WriteString(key)
	g.ids[g.keys.String()[offset:]] = len(g.dates)
	g.dates = append(g.dates, date)
}

// groupMaximaPool reuses a search's latest-per-group scratch state across
// calls instead of allocating a fresh map, string builder and date slice on
// every grouped query. The pool is scoped to one call to
// SearchPartitionedPersistentResult: acquire before the first partition pass
// and release once the merged result no longer needs it.
var groupMaximaPool = sync.Pool{New: func() any { return &groupMaxima{ids: map[string]int{}} }}

func acquireGroupMaxima() *groupMaxima { return groupMaximaPool.Get().(*groupMaxima) }

func releaseGroupMaxima(g *groupMaxima) {
	if g == nil {
		return
	}
	if len(g.ids) > 4096 || g.keys.Cap() > 1<<20 {
		return
	}
	clear(g.ids)
	g.dates = g.dates[:0]
	g.keys.Reset()
	groupMaximaPool.Put(g)
}
