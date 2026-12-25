package lookupx

import (
	"sort"
	"strings"
	"sync"
)

// IndexedPercolator is the optimized percolator: registered queries are
// indexed by their REQUIRED terms (terms that must be present for the
// query to match), so Match only evaluates candidate queries whose
// required terms all appear in the document. Queries with no extractable
// required terms (e.g. pure range / must_not) are always candidates.
//
// This replaces the fresh-index-per-Match evaluation of every query in
// the original Percolator (core_extra.go); integrator: make Percolator
// an alias/wrapper of this type.
type IndexedPercolator struct {
	mu        sync.RWMutex
	cfg       Config
	queries   map[string]Query
	order     []string
	required  map[string][]string // query id -> required term keys
	byTerm    map[string][]string // term key -> query ids
	always    map[string]bool     // queries with no required terms
	lastCands int
	lastTotal int
}

func NewIndexedPercolator(cfg Config) *IndexedPercolator {
	return &IndexedPercolator{
		cfg: cfg, queries: map[string]Query{},
		required: map[string][]string{}, byTerm: map[string][]string{},
		always: map[string]bool{},
	}
}

func termKey(field, term string) string { return field + "\x00" + term }

// requiredTerms extracts term keys that MUST be present in a matching
// document. Conservative: anything uncertain contributes nothing, which
// only widens the candidate set, never narrows it incorrectly.
func (p *IndexedPercolator) requiredTerms(q Query) []string {
	// Analyze with a throwaway index's schema helpers.
	probe := &Index{cfg: p.cfg}
	var out []string
	seen := map[string]bool{}
	add := func(field, term string) {
		k := termKey(field, term)
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	var walk func(q Query)
	walk = func(q Query) {
		switch v := q.(type) {
		case Term:
			for _, t := range spanTermsOf(probe, v.Field, v.Value) {
				add(v.Field, t)
			}
		case rawTerm:
			add(v.Field, v.Value)
		case Match:
			if strings.EqualFold(v.Operator, "and") {
				for _, g := range probe.matchGroups(v.Field, v.Text) {
					if len(g) == 1 {
						add(v.Field, g[0])
					}
				}
			}
		case Phrase:
			for _, t := range spanTermsOf(probe, v.Field, v.Value) {
				add(v.Field, t)
			}
		case SpanTerm:
			for _, t := range spanTermsOf(probe, v.Field, v.Value) {
				add(v.Field, t)
			}
		case SpanNear:
			for _, c := range v.Clauses {
				walk(c)
			}
		case SpanNot:
			walk(v.Include)
		case Intervals:
			for _, t := range v.Rule.intervalsTerms(probe, v.Field) {
				add(v.Field, t)
			}
		case Bool:
			for _, c := range v.Must {
				walk(c)
			}
			for _, c := range v.Filter {
				walk(c)
			}
			// Should with msm == len(Should) is effectively required.
			if len(v.Should) > 0 && v.minShouldMatch() >= len(v.Should) {
				for _, c := range v.Should {
					walk(c)
				}
			}
		case And:
			for _, c := range v {
				walk(c)
			}
		case BoostQuery:
			walk(v.Q)
		case ConstantScore:
			walk(v.Q)
		case FunctionScore:
			walk(v.Q)
		case Boosting:
			walk(v.Positive)
		}
	}
	walk(q)
	sort.Strings(out)
	return out
}

func (p *IndexedPercolator) Register(id string, q Query) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.queries[id]; !ok {
		p.order = append(p.order, id)
	} else {
		p.removeFromIndexLocked(id)
	}
	p.queries[id] = q
	req := p.requiredTerms(q)
	p.required[id] = req
	if len(req) == 0 {
		p.always[id] = true
		return
	}
	delete(p.always, id)
	for _, k := range req {
		p.byTerm[k] = append(p.byTerm[k], id)
	}
}

func (p *IndexedPercolator) removeFromIndexLocked(id string) {
	for _, k := range p.required[id] {
		ids := p.byTerm[k]
		for i, x := range ids {
			if x == id {
				p.byTerm[k] = append(ids[:i], ids[i+1:]...)
				break
			}
		}
	}
	delete(p.required, id)
	delete(p.always, id)
}

func (p *IndexedPercolator) Unregister(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.removeFromIndexLocked(id)
	delete(p.queries, id)
	for i, x := range p.order {
		if x == id {
			p.order = append(p.order[:i], p.order[i+1:]...)
			break
		}
	}
}

// docTermKeys analyzes a document into the set of term keys it contains,
// mirroring index-time analysis per schema field.
func (p *IndexedPercolator) docTermKeys(doc Document) map[string]bool {
	probe := &Index{cfg: p.cfg}
	flat := flattenDoc(doc)
	keys := map[string]bool{}
	for field, opt := range p.cfg.Schema.Fields {
		raw, ok := flat[field]
		if !ok || raw == nil {
			continue
		}
		for _, val := range valuesInto(raw, nil) {
			if opt.Kind == FieldText || opt.Indexed && opt.Kind != FieldKeyword {
				for _, tok := range analyzeTokens(opt, val, false) {
					keys[termKey(field, tok.Term)] = true
				}
			} else {
				v := normalizeStringByKind(probe.specialOf(field), val, opt.Lowercase)
				if v != "" {
					keys[termKey(field, v)] = true
				}
			}
		}
	}
	return keys
}

// Candidates returns query ids whose required terms all appear in doc
// (plus always-candidates), in registration order.
func (p *IndexedPercolator) Candidates(doc Document) []string {
	keys := p.docTermKeys(doc)
	p.mu.RLock()
	defer p.mu.RUnlock()
	hits := map[string]int{}
	for k := range keys {
		for _, id := range p.byTerm[k] {
			hits[id]++
		}
	}
	var out []string
	for _, id := range p.order {
		if p.always[id] || hits[id] == len(p.required[id]) && len(p.required[id]) > 0 {
			out = append(out, id)
		}
	}
	return out
}

// Match returns ids of registered queries matching doc, evaluating only
// candidate queries against a single-document index.
func (p *IndexedPercolator) Match(doc Document) ([]string, error) {
	cands := p.Candidates(doc)
	p.mu.Lock()
	p.lastCands = len(cands)
	p.lastTotal = len(p.queries)
	queries := make(map[string]Query, len(cands))
	for _, id := range cands {
		queries[id] = p.queries[id]
	}
	p.mu.Unlock()
	if len(cands) == 0 {
		return nil, nil
	}
	cfg := p.cfg
	cfg.DisableSource = false
	cfg.EnableWAL = false
	cfg.WALPath = ""
	cfg.SnapshotPath = ""
	ix, err := New(cfg)
	if err != nil {
		return nil, err
	}
	defer ix.Close()
	if err := ix.Upsert("__percolator_doc__", doc); err != nil {
		return nil, err
	}
	var out []string
	for _, id := range cands {
		if q, ok := queries[id]; ok && ix.Count(q) > 0 {
			out = append(out, id)
		}
	}
	return out, nil
}

// LastMatchStats reports (candidates evaluated, total registered) for
// the most recent Match — evidence the index is pruning.
func (p *IndexedPercolator) LastMatchStats() (candidates, total int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.lastCands, p.lastTotal
}
