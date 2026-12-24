package pkg

import (
	"crypto/subtle"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"
)

type Server struct {
	Index          *Index
	Requests       uint64
	SlowQueries    uint64
	Errors         uint64
	LatencyBuckets [6]uint64
	lastSecond     int64
	secondCount    int64
}

type WireQuery struct {
	Projection     []string    `json:"projection,omitempty"`
	Cursor         string      `json:"cursor,omitempty"`
	Profile        bool        `json:"profile,omitempty"`
	Type           string      `json:"type"`
	Field          string      `json:"field,omitempty"`
	Value          string      `json:"value,omitempty"`
	Values         []string    `json:"values,omitempty"`
	GTE            any         `json:"gte,omitempty"`
	GT             any         `json:"gt,omitempty"`
	LTE            any         `json:"lte,omitempty"`
	LT             any         `json:"lt,omitempty"`
	Distance       int         `json:"distance,omitempty"`
	LimitTerms     int         `json:"limit_terms,omitempty"`
	Slop           int         `json:"slop,omitempty"`
	Ordered        bool        `json:"ordered,omitempty"`
	Metric         string      `json:"metric,omitempty"`
	Vector         []float64   `json:"vector,omitempty"`
	K              int         `json:"k,omitempty"`
	EFSearch       int         `json:"ef_search,omitempty"`
	Oversample     int         `json:"oversample,omitempty"`
	Exact          bool        `json:"exact,omitempty"`
	Fields         []string    `json:"fields,omitempty"`
	Must           []WireQuery `json:"must,omitempty"`
	Should         []WireQuery `json:"should,omitempty"`
	Filter         []WireQuery `json:"filter,omitempty"`
	MustNot        []WireQuery `json:"must_not,omitempty"`
	MinShouldMatch int         `json:"min_should_match,omitempty"`
	Limit          int         `json:"limit,omitempty"`
	Offset         int         `json:"offset,omitempty"`
	AfterDocID     DocID       `json:"after_doc_id,omitempty"`
	SkipTotal      bool        `json:"skip_total,omitempty"`
	WithDocs       bool        `json:"with_docs,omitempty"`
	Verbose        bool        `json:"verbose,omitempty"`
	Sort           []SortField `json:"sort,omitempty"`
	Facets         []string    `json:"facets,omitempty"`
}

func (w WireQuery) ToQuery() Query {
	switch strings.ToLower(w.Type) {
	case "term":
		return Term{w.Field, w.Value}
	case "terms", "in":
		return Terms{Field: w.Field, Values: w.Values}
	case "prefix":
		return Prefix{w.Field, w.Value}
	case "suffix":
		return Suffix{w.Field, w.Value}
	case "contains":
		return Contains{w.Field, w.Value}
	case "fuzzy":
		return Fuzzy{w.Field, w.Value, w.Distance, w.LimitTerms}
	case "exists":
		return Exists{w.Field}
	case "missing":
		return Missing{w.Field}
	case "range":
		return Range{Field: w.Field, GTE: w.GTE, GT: w.GT, LTE: w.LTE, LT: w.LT}
	case "phrase":
		return Phrase{Field: w.Field, Value: w.Value, Slop: w.Slop}
	case "proximity":
		return Proximity{Field: w.Field, Terms: w.Values, Slop: w.Slop, Ordered: w.Ordered}
	case "cidr":
		return CIDR{Field: w.Field, Value: w.Value}
	case "domain_wildcard":
		return DomainWildcard{Field: w.Field, Pattern: w.Value}
	case "compound":
		return Compound{Fields: w.Fields, Values: w.Values}
	case "vector":
		return VectorQuery{Field: w.Field, Vector: w.Vector, K: w.K, Metric: w.Metric, Filter: w.vectorFilter(), EFSearch: w.EFSearch, Oversample: w.Oversample, Exact: w.Exact}
	case "and":
		return And(toQueries(w.Must))
	case "or":
		return Or(toQueries(w.Should))
	case "bool":
		return Bool{Must: toQueries(w.Must), Should: toQueries(w.Should), Filter: toQueries(w.Filter), MustNot: toQueries(w.MustNot), MinShouldMatch: w.MinShouldMatch}
	case "simple":
		return Simple(w.Field, w.Value)
	default:
		return MatchAll{}
	}
}
func (w WireQuery) vectorFilter() Query {
	if len(w.Filter) == 0 {
		return nil
	}
	return Bool{Filter: toQueries(w.Filter)}
}

func toQueries(ws []WireQuery) []Query {
	qs := make([]Query, 0, len(ws))
	for _, w := range ws {
		qs = append(qs, w.ToQuery())
	}
	return qs
}
func constantTimeStringEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func (s *Server) sanitizeLimit(limit int) int {
	if limit <= 0 {
		limit = 20
	}
	max := 1000
	if s != nil && s.Index != nil && s.Index.cfg.MaxSearchLimit > 0 {
		max = s.Index.cfg.MaxSearchLimit
	}
	if limit > max {
		limit = max
	}
	return limit
}

func (s *Server) observeLatency(d time.Duration) {
	ns := d.Nanoseconds()
	idx := 5
	switch {
	case ns <= int64(time.Millisecond):
		idx = 0
	case ns <= int64(5*time.Millisecond):
		idx = 1
	case ns <= int64(10*time.Millisecond):
		idx = 2
	case ns <= int64(50*time.Millisecond):
		idx = 3
	case ns <= int64(100*time.Millisecond):
		idx = 4
	}
	atomic.AddUint64(&s.LatencyBuckets[idx], 1)
}

// Keep the HTTP result window bounded. Larger exports use cursor paging.
const maxOffset = 100000

func (w WireQuery) validate(ix *Index, depth int) error {
	if depth > 32 {
		return fmt.Errorf("query nesting exceeds 32 levels")
	}
	switch strings.ToLower(w.Type) {
	case "", "all", "match_all", "term", "terms", "in", "prefix", "suffix", "contains", "fuzzy", "exists", "missing", "range", "phrase", "proximity", "cidr", "domain_wildcard", "compound", "vector", "and", "or", "bool", "simple":
	default:
		return fmt.Errorf("unsupported query type %q", w.Type)
	}
	if w.Offset < 0 || w.Offset > maxOffset || w.Limit < 0 {
		return fmt.Errorf("invalid limit or offset, use a cursor for deep pages")
	}
	if strings.EqualFold(w.Type, "range") {
		if w.GTE != nil && w.GT != nil || w.LTE != nil && w.LT != nil {
			return fmt.Errorf("range has conflicting bounds")
		}
		for _, v := range []any{w.GTE, w.GT, w.LTE, w.LT} {
			if v != nil {
				if f, ok := toFloatScalar(v); !ok || math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("invalid range bound")
				}
			}
		}
	}
	if w.EFSearch < 0 || w.Oversample < 0 || w.Slop < 0 || w.K < 0 || w.K > maxOffset || w.Distance < 0 || w.LimitTerms < 0 || w.MinShouldMatch < 0 {
		return fmt.Errorf("invalid query bounds")
	}
	if (w.Cursor != "" || w.AfterDocID != 0) && (w.Offset != 0 || len(w.Sort) > 0 || len(w.Facets) > 0) || w.Cursor != "" && w.AfterDocID != 0 {
		return fmt.Errorf("incompatible cursor and paging options")
	}
	if w.AfterDocID != 0 && strings.EqualFold(w.Type, "vector") {
		return fmt.Errorf("after_doc_id cannot page vector rankings")
	}
	for _, field := range w.Projection {
		if _, ok := ix.cfg.Schema.Fields[field]; !ok {
			return fmt.Errorf("unknown projection field %q", field)
		}
	}
	for _, list := range [][]WireQuery{w.Must, w.Filter, w.MustNot, w.Should} {
		for i := range list {
			if err := list[i].validate(ix, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}
func resultResponse(res Result, latency time.Duration, verbose bool) map[string]any {
	out := hitResponse(res.Hits, res.Total, latency, verbose)
	if len(res.Facets) > 0 {
		out["facets"] = res.Facets
	}
	if len(res.Profile) > 0 {
		out["profile"] = res.Profile
	}
	if res.NextCursor != "" {
		out["next_cursor"] = res.NextCursor
	}
	return out
}
