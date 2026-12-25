package lookupx

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/oarkflow/fh"
)

// ---------------------------------------------------------------------------
// HTTP wire exposure for the full query surface.
//
// WireQuery is the JSON form accepted by POST /v1/indexes/{id}/search (and
// count / msearch / delete-by-query / percolator registration). Built-in
// types: term, terms, prefix, suffix, contains, fuzzy, fuzzy_match, phrase,
// proximity, range, exists, missing, cidr, domain_wildcard, compound,
// vector, and, or, bool, simple, match, multi_match, query_string,
// wildcard, regexp, geo_distance, geo_bbox, constant_score, dis_max,
// boosting, function_score, more_like_this, boost, match_all, match_none.
//
// Extension point: new core query types (span, intervals, terms_set,
// rank_feature, nested, sparse_vector, new aggregations, ...) are wired by
// registering a builder under their JSON type name — no handler changes:
//
//	RegisterWireQueryType("span_near", func(w WireQuery) (Query, error) {
//	    // read w.Field / w.Values / w.Slop / w.Params["clauses"], ...
//	})
//
// Registered types are accepted by validate() (the builder runs there so
// bad params surface as 400) and built by ToQuery(). Type-specific
// parameters travel in the "params" object; built-in types reject params.
// ---------------------------------------------------------------------------

// WireQueryBuilder builds a core Query from its JSON wire form.
type WireQueryBuilder func(w WireQuery) (Query, error)

var (
	wireQueryBuildersMu sync.RWMutex
	wireQueryBuilders   = map[string]WireQueryBuilder{}
)

// RegisterWireQueryType registers a JSON query type name for the HTTP API.
// It panics on an empty name or nil builder (programmer error at startup).
func RegisterWireQueryType(name string, b WireQueryBuilder) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || b == nil {
		panic("RegisterWireQueryType: name and builder are required")
	}
	wireQueryBuildersMu.Lock()
	defer wireQueryBuildersMu.Unlock()
	wireQueryBuilders[name] = b
}

func isRegisteredWireQueryType(name string) bool {
	wireQueryBuildersMu.RLock()
	defer wireQueryBuildersMu.RUnlock()
	_, ok := wireQueryBuilders[strings.ToLower(name)]
	return ok
}

// RegisteredWireQueryTypes lists extension type names (sorted).
func RegisteredWireQueryTypes() []string {
	wireQueryBuildersMu.RLock()
	defer wireQueryBuildersMu.RUnlock()
	out := make([]string, 0, len(wireQueryBuilders))
	for name := range wireQueryBuilders {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func buildRegisteredWireQuery(w WireQuery) (Query, error) {
	wireQueryBuildersMu.RLock()
	b := wireQueryBuilders[strings.ToLower(w.Type)]
	wireQueryBuildersMu.RUnlock()
	if b == nil {
		return nil, fmt.Errorf("unsupported query type %q", w.Type)
	}
	return b(w)
}

func (w WireQuery) text() string {
	if w.Text != "" {
		return w.Text
	}
	if w.QueryText != "" {
		return w.QueryText
	}
	return w.Value
}

func (w WireQuery) pattern() string {
	if w.Pattern != "" {
		return w.Pattern
	}
	return w.Value
}

func (w WireQuery) innerQuery() Query {
	if w.Inner == nil {
		return nil
	}
	return w.Inner.ToQuery()
}

func derefFloat(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

func finiteFloat(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// validateWireExtras validates the full-text/compound fields and the
// request-level options. Called from WireQuery.validate for every node, so
// nested clauses are checked recursively; request options are only
// meaningful at depth 0 but are validated wherever they appear.
func (w WireQuery) validateWireExtras(ix *Index, depth int) error {
	typ := strings.ToLower(w.Type)
	if len(w.Params) > 0 && !isRegisteredWireQueryType(typ) {
		return fmt.Errorf("params is only supported for registered extension query types")
	}
	if isRegisteredWireQueryType(typ) {
		if _, err := buildRegisteredWireQuery(w); err != nil {
			return err
		}
	}
	if w.MinShouldMatchPercent < 0 || w.MinShouldMatchPercent > 100 {
		return fmt.Errorf("min_should_match_percent must be 0-100")
	}
	if w.PrefixLength < 0 || w.PrefixLength > 64 || w.MaxTerms < 0 || w.MaxTerms > 1000 ||
		w.RescoreWindow < 0 || w.RescoreWindow > maxOffset {
		return fmt.Errorf("invalid query bounds")
	}
	for _, v := range []float64{w.Boost, w.NegativeBoost, w.TieBreaker, w.Factor, w.Origin, w.Scale, w.RadiusKm} {
		if !finiteFloat(v) {
			return fmt.Errorf("non-finite numeric query parameter")
		}
	}
	for field, b := range w.FieldBoosts {
		if !finiteFloat(b) {
			return fmt.Errorf("non-finite field boost for %q", field)
		}
		if ix != nil && len(ix.cfg.Schema.Fields) > 0 {
			if _, ok := ix.cfg.Schema.Fields[field]; !ok {
				return fmt.Errorf("unknown field %q", field)
			}
		}
	}
	switch typ {
	case "match", "multi_match":
		if w.text() == "" {
			return fmt.Errorf("%s requires text", typ)
		}
		switch strings.ToLower(w.Operator) {
		case "", "or", "and":
		default:
			return fmt.Errorf("operator must be \"or\" or \"and\"")
		}
		if typ == "match" && w.Field == "" {
			return fmt.Errorf("match requires field")
		}
		if typ == "multi_match" {
			if len(w.Fields) == 0 {
				return fmt.Errorf("multi_match requires fields")
			}
			switch strings.ToLower(w.MatchType) {
			case "", "best_fields", "most_fields", "cross_fields", "phrase":
			default:
				return fmt.Errorf("unknown multi_match match_type %q", w.MatchType)
			}
		}
	case "query_string":
		if w.text() == "" {
			return fmt.Errorf("query_string requires query_text (or text/value)")
		}
		if w.Field == "" && len(w.Fields) == 0 {
			return fmt.Errorf("query_string requires field or fields")
		}
	case "wildcard":
		if w.Field == "" || w.pattern() == "" {
			return fmt.Errorf("wildcard requires field and pattern")
		}
	case "regexp":
		if w.Field == "" || w.pattern() == "" {
			return fmt.Errorf("regexp requires field and pattern")
		}
		if _, err := regexp.Compile("^(?:" + w.pattern() + ")$"); err != nil {
			return fmt.Errorf("invalid regexp pattern: %v", err)
		}
	case "geo_distance":
		if w.Field == "" || w.Lat == nil || w.Lon == nil {
			return fmt.Errorf("geo_distance requires field, lat and lon")
		}
		if !validLatLon(*w.Lat, *w.Lon) {
			return fmt.Errorf("geo_distance lat/lon out of range")
		}
		if w.RadiusKm <= 0 {
			return fmt.Errorf("geo_distance requires radius_km > 0")
		}
	case "geo_bbox", "geo_bounding_box":
		if w.Field == "" || w.MinLat == nil || w.MaxLat == nil || w.MinLon == nil || w.MaxLon == nil {
			return fmt.Errorf("geo_bbox requires field, min_lat, max_lat, min_lon and max_lon")
		}
		if !validLatLon(*w.MinLat, *w.MinLon) || !validLatLon(*w.MaxLat, *w.MaxLon) ||
			*w.MinLat > *w.MaxLat || *w.MinLon > *w.MaxLon {
			return fmt.Errorf("geo_bbox bounds out of range or inverted")
		}
	case "constant_score", "function_score", "boost":
		if w.Inner == nil {
			return fmt.Errorf("%s requires inner query", typ)
		}
		if typ == "function_score" {
			if w.Field == "" {
				return fmt.Errorf("function_score requires field")
			}
			switch strings.ToLower(w.Modifier) {
			case "", "field_value_factor", "decay":
			default:
				return fmt.Errorf("unknown function_score modifier %q", w.Modifier)
			}
		}
	case "dis_max":
		if len(w.Queries) == 0 {
			return fmt.Errorf("dis_max requires queries")
		}
		if len(w.Queries) > 256 {
			return fmt.Errorf("dis_max queries exceeds 256")
		}
	case "boosting":
		if w.Positive == nil || w.Negative == nil {
			return fmt.Errorf("boosting requires positive and negative queries")
		}
		if w.NegativeBoost < 0 || w.NegativeBoost > 1 {
			return fmt.Errorf("negative_boost must be 0-1")
		}
	case "more_like_this":
		if len(w.Doc) == 0 && w.LikeID == "" {
			return fmt.Errorf("more_like_this requires doc or like_id")
		}
	}
	// Request-level options.
	if ix != nil && len(ix.cfg.Schema.Fields) > 0 {
		known := func(field string) bool {
			_, ok := ix.cfg.Schema.Fields[field]
			return ok
		}
		if w.CollapseField != "" && !known(w.CollapseField) {
			return fmt.Errorf("unknown collapse_field %q", w.CollapseField)
		}
		if w.Highlight != nil {
			for _, f := range w.Highlight.Fields {
				if !known(f) {
					return fmt.Errorf("unknown highlight field %q", f)
				}
			}
		}
		for field := range w.FacetOptions {
			if !known(field) {
				return fmt.Errorf("unknown facet_options field %q", field)
			}
		}
		for _, agg := range w.Aggregations {
			if agg.Field == "" || !known(agg.Field) {
				return fmt.Errorf("unknown aggregation field %q", agg.Field)
			}
		}
	}
	for _, agg := range w.Aggregations {
		switch strings.ToLower(agg.Type) {
		case "terms", "range", "histogram", "date_histogram", "stats", "cardinality", "":
		default:
			if !isRegisteredWireQueryType("agg:" + strings.ToLower(agg.Type)) {
				return fmt.Errorf("unsupported aggregation type %q", agg.Type)
			}
		}
		if agg.Size < 0 || agg.MinDocCount < 0 || !finiteFloat(agg.Interval) || agg.Interval < 0 {
			return fmt.Errorf("invalid aggregation bounds for field %q", agg.Field)
		}
	}
	if w.Highlight != nil && (w.Highlight.FragmentSize < 0 || w.Highlight.MaxFragments < 0) {
		return fmt.Errorf("invalid highlight bounds")
	}
	// Recurse into nested clauses not covered by validate()'s clause lists.
	nested := []*WireQuery{w.Inner, w.Positive, w.Negative, w.Rescore, w.PostFilter}
	for _, n := range nested {
		if n != nil {
			if err := n.validate(ix, depth+1); err != nil {
				return err
			}
		}
	}
	for i := range w.Queries {
		if err := w.Queries[i].validate(ix, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// toSearchRequest builds the core SearchRequest from the wire form,
// honouring explain/highlight/aggregations/facet_options/search_after/
// collapse/rescore. post_filter is applied by the caller (see
// applyPostFilter) because it must not affect aggregations/facets.
func (w WireQuery) toSearchRequest(limit int, withDocs, verbose bool) SearchRequest {
	req := SearchRequest{
		Query:         w.ToQuery(),
		Limit:         limit,
		Offset:        w.Offset,
		AfterDocID:    w.AfterDocID,
		SkipTotal:     w.SkipTotal || !verbose,
		WithDocs:      withDocs,
		Sort:          w.Sort,
		Facets:        w.Facets,
		FacetOptions:  w.FacetOptions,
		Projection:    w.Projection,
		Profile:       w.Profile,
		Cursor:        w.Cursor,
		Explain:       w.Explain,
		Highlight:     w.Highlight,
		Aggregations:  w.Aggregations,
		SearchAfter:   w.SearchAfter,
		CollapseField: w.CollapseField,
		RescoreWindow: w.RescoreWindow,
	}
	if w.Rescore != nil {
		req.RescoreQuery = w.Rescore.ToQuery()
	}
	return req
}

// postFilterRequest returns the hit request with post_filter applied as a
// filter clause and aggregations/facets stripped (they are computed over
// the unfiltered query by the caller and merged back).
func (w WireQuery) postFilterRequest(req SearchRequest) SearchRequest {
	if w.PostFilter == nil {
		return req
	}
	req.Query = Bool{Must: []Query{req.Query}, Filter: []Query{w.PostFilter.ToQuery()}}
	req.Aggregations = nil
	req.Facets = nil
	req.FacetOptions = nil
	return req
}

func (w WireQuery) wantsAggregates() bool {
	return len(w.Aggregations) > 0 || len(w.Facets) > 0
}

// ---------------------------------------------------------------------------
// Percolator endpoints (reverse search), per index, in memory.
//   PUT    /v1/indexes/{id}/percolator/queries/{qid}  {"query": WireQuery}
//   DELETE /v1/indexes/{id}/percolator/queries/{qid}
//   GET    /v1/indexes/{id}/percolator/queries
//   POST   /v1/indexes/{id}/percolator/match          {"doc": {...}}
// Scopes: register/delete = docs:write, list/match = search:read
// (see requiredScopeFor). Registrations persist to
// <DataDir>/percolator-<index>.json (0600, atomic) and are restored
// lazily on first use after restart.
// ---------------------------------------------------------------------------

type percolatorStore struct {
	mu      sync.Mutex
	byIndex map[string]*percolatorEntry
}

type percolatorEntry struct {
	perc    *Percolator
	queries map[string]WireQuery
	order   []string
}

func (s *MultiServer) percolators() *percolatorStore {
	s.percolatorOnce.Do(func() {
		s.percolatorStore = &percolatorStore{byIndex: map[string]*percolatorEntry{}}
	})
	return s.percolatorStore
}

func (s *MultiServer) percolatorPath(id string) string {
	dir := s.DataDir
	if dir == "" {
		dir = os.Getenv("LOOKUPX_DATA_DIR")
	}
	if dir == "" {
		dir = filepath.Join("data", "indexes")
	}
	return filepath.Join(dir, "percolator-"+cleanIndexID(id)+".json")
}

type percolatorFile struct {
	Order   []string             `json:"order"`
	Queries map[string]WireQuery `json:"queries"`
}

func (s *MultiServer) persistPercolatorLocked(id string, entry *percolatorEntry) {
	path := s.percolatorPath(id)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	data, err := json.Marshal(percolatorFile{Order: entry.order, Queries: entry.queries})
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

func (s *MultiServer) percolatorEntryFor(ix *Index, id string, create bool) *percolatorEntry {
	store := s.percolators()
	store.mu.Lock()
	defer store.mu.Unlock()
	entry := store.byIndex[id]
	if entry == nil {
		// Restore persisted registrations after restart.
		if data, err := os.ReadFile(s.percolatorPath(id)); err == nil {
			var pf percolatorFile
			if json.Unmarshal(data, &pf) == nil && len(pf.Queries) > 0 {
				entry = &percolatorEntry{perc: NewPercolator(ix.cfg), queries: pf.Queries, order: pf.Order}
				for _, qid := range entry.order {
					if wq, ok := entry.queries[qid]; ok {
						entry.perc.Register(qid, wq.ToQuery())
					}
				}
				store.byIndex[id] = entry
				return entry
			}
		}
	}
	if entry == nil && create {
		entry = &percolatorEntry{perc: NewPercolator(ix.cfg), queries: map[string]WireQuery{}}
		store.byIndex[id] = entry
	}
	return entry
}

func (s *MultiServer) percolatorRegisterFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		qid := strings.Clone(c.Param("qid"))
		if qid == "" || len(qid) > 128 {
			return fhError(c, 400, "invalid percolator query id")
		}
		var body struct {
			Query WireQuery `json:"query"`
		}
		if err := decodeJSONStrict(c, &body, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if err := body.Query.validate(ix, 0); err != nil {
			return fhError(c, 400, err.Error())
		}
		entry := s.percolatorEntryFor(ix, id, true)
		store := s.percolators()
		store.mu.Lock()
		if _, ok := entry.queries[qid]; !ok {
			entry.order = append(entry.order, qid)
		}
		entry.queries[qid] = body.Query
		s.persistPercolatorLocked(id, entry)
		store.mu.Unlock()
		entry.perc.Register(qid, body.Query.ToQuery())
		s.recordAudit("percolator.register", actorOf(c), id+"/"+qid, "ok")
		return c.JSON(map[string]any{"ok": true, "index": id, "query_id": qid})
	})
}

func (s *MultiServer) percolatorDeleteFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		qid := strings.Clone(c.Param("qid"))
		entry := s.percolatorEntryFor(ix, id, false)
		if entry == nil {
			return fhError(c, 404, "percolator query not found")
		}
		store := s.percolators()
		store.mu.Lock()
		if _, ok := entry.queries[qid]; !ok {
			store.mu.Unlock()
			return fhError(c, 404, "percolator query not found")
		}
		delete(entry.queries, qid)
		for i, x := range entry.order {
			if x == qid {
				entry.order = append(entry.order[:i], entry.order[i+1:]...)
				break
			}
		}
		s.persistPercolatorLocked(id, entry)
		store.mu.Unlock()
		entry.perc.Unregister(qid)
		s.recordAudit("percolator.delete", actorOf(c), id+"/"+qid, "ok")
		return c.JSON(map[string]any{"ok": true, "index": id, "query_id": qid})
	})
}

func (s *MultiServer) percolatorListFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		entry := s.percolatorEntryFor(ix, id, false)
		queries := []map[string]any{}
		if entry != nil {
			store := s.percolators()
			store.mu.Lock()
			for _, qid := range entry.order {
				queries = append(queries, map[string]any{"query_id": qid, "query": entry.queries[qid]})
			}
			store.mu.Unlock()
		}
		return c.JSON(map[string]any{"index": id, "queries": queries})
	})
}

func (s *MultiServer) percolatorMatchFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		var body struct {
			Doc Document `json:"doc"`
		}
		if err := decodeJSONStrict(c, &body, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if len(body.Doc) == 0 {
			return fhError(c, 400, "doc is required")
		}
		entry := s.percolatorEntryFor(ix, id, false)
		matches := []string{}
		if entry != nil {
			var err error
			matches, err = entry.perc.Match(body.Doc)
			if err != nil {
				return fhError(c, 400, err.Error())
			}
			if matches == nil {
				matches = []string{}
			}
		}
		return c.JSON(map[string]any{"index": id, "matches": matches})
	})
}
