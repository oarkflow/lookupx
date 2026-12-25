package lookupx

import (
	"sort"
	"time"
)

// A corpus contains only statistics needed by this request. The strings in
// its maps must outlive the partition lease.
type scoreTerm struct{ field, term string }
type fieldLength struct {
	docs   int
	tokens uint64
}
type scoreCorpus struct {
	n       float64
	df      map[scoreTerm]int
	lengths map[string]fieldLength
}

func (ix *Index) explain(q Query, took time.Duration, hits int) []ProfileEvent {
	events := []ProfileEvent{{Clause: "search", TookNS: took.Nanoseconds(), Hits: hits}}
	var clauses []Query
	switch v := q.(type) {
	case latestPerGroupQuery:
		return ix.explain(v.Candidate, took, hits)
	case Bool:
		clauses = append(clauses, v.Must...)
		clauses = append(clauses, v.Filter...)
	case And:
		clauses = append(clauses, v...)
	default:
		clauses = []Query{q}
	}
	sort.SliceStable(clauses, func(i, j int) bool { return ix.estimateCardinality(clauses[i]) < ix.estimateCardinality(clauses[j]) })
	for _, cl := range clauses {
		event := ProfileEvent{Clause: queryName(cl), Estimated: ix.estimateCardinality(cl)}
		switch v := cl.(type) {
		case Term:
			event.Field = v.Field
		case Prefix:
			event.Clause = "prefix"
			event.Field = v.Field
		case Range:
			event.Field = v.Field
		case GlobalTerm:
			event.Clause = "global_term"
		case sourceStringFilter:
			event.Clause = "scan"
			event.Field = v.Field
		}
		start := time.Now()
		event.Hits = ix.Count(cl)
		event.TookNS = time.Since(start).Nanoseconds()
		events = append(events, event)
	}
	return events
}
