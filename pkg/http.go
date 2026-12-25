package lookupx

import (
	"bytes"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/fh"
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
	TimeoutMS      int         `json:"timeout_ms,omitempty"`
	// Full-text / compound query fields (see docs/http-api.md).
	Text                  string             `json:"text,omitempty"`
	QueryText             string             `json:"query_text,omitempty"`
	Operator              string             `json:"operator,omitempty"`
	MinShouldMatchPercent int                `json:"min_should_match_percent,omitempty"`
	Boost                 float64            `json:"boost,omitempty"`
	FieldBoosts           map[string]float64 `json:"field_boosts,omitempty"`
	MatchType             string             `json:"match_type,omitempty"`
	Pattern               string             `json:"pattern,omitempty"`
	PrefixLength          int                `json:"prefix_length,omitempty"`
	Auto                  bool               `json:"auto,omitempty"`
	NoTranspositions      bool               `json:"no_transpositions,omitempty"`
	Lat                   *float64           `json:"lat,omitempty"`
	Lon                   *float64           `json:"lon,omitempty"`
	RadiusKm              float64            `json:"radius_km,omitempty"`
	MinLat                *float64           `json:"min_lat,omitempty"`
	MaxLat                *float64           `json:"max_lat,omitempty"`
	MinLon                *float64           `json:"min_lon,omitempty"`
	MaxLon                *float64           `json:"max_lon,omitempty"`
	Inner                 *WireQuery         `json:"inner,omitempty"`
	Queries               []WireQuery        `json:"queries,omitempty"`
	Positive              *WireQuery         `json:"positive,omitempty"`
	Negative              *WireQuery         `json:"negative,omitempty"`
	NegativeBoost         float64            `json:"negative_boost,omitempty"`
	TieBreaker            float64            `json:"tie_breaker,omitempty"`
	Score                 *float64           `json:"score,omitempty"`
	Modifier              string             `json:"modifier,omitempty"`
	Factor                float64            `json:"factor,omitempty"`
	Origin                float64            `json:"origin,omitempty"`
	Scale                 float64            `json:"scale,omitempty"`
	Doc                   Document           `json:"doc,omitempty"`
	LikeID                string             `json:"like_id,omitempty"`
	MaxTerms              int                `json:"max_terms,omitempty"`
	// Request-level options (honoured on search endpoints).
	Explain       bool                    `json:"explain,omitempty"`
	Highlight     *HighlightOptions       `json:"highlight,omitempty"`
	Aggregations  []AggRequest            `json:"aggregations,omitempty"`
	FacetOptions  map[string]FacetOptions `json:"facet_options,omitempty"`
	SearchAfter   string                  `json:"search_after,omitempty"`
	CollapseField string                  `json:"collapse_field,omitempty"`
	Rescore       *WireQuery              `json:"rescore,omitempty"`
	RescoreWindow int                     `json:"rescore_window,omitempty"`
	PostFilter    *WireQuery              `json:"post_filter,omitempty"`
	// Params carries type-specific parameters for registered extension
	// query types (see RegisterWireQueryType); built-in types ignore it
	// and validate() rejects it for them.
	Params map[string]any `json:"params,omitempty"`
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
		return Bool{Must: toQueries(w.Must), Should: toQueries(w.Should), Filter: toQueries(w.Filter), MustNot: toQueries(w.MustNot), MinShouldMatch: w.MinShouldMatch, MinShouldMatchPercent: w.MinShouldMatchPercent}
	case "simple":
		return Simple(w.Field, w.Value)
	case "match":
		return Match{Field: w.Field, Text: w.text(), Operator: w.Operator, MinShouldMatch: w.MinShouldMatch, MinShouldMatchPercent: w.MinShouldMatchPercent, Boost: w.Boost}
	case "multi_match":
		return MultiMatch{Fields: w.Fields, FieldBoosts: w.FieldBoosts, Text: w.text(), Type: w.MatchType, Operator: w.Operator, MinShouldMatch: w.MinShouldMatch, Boost: w.Boost}
	case "query_string":
		return QueryString{Fields: w.Fields, DefaultField: w.Field, Query: w.text(), Boost: w.Boost}
	case "match_all", "all", "":
		return MatchAll{}
	case "match_none":
		return MatchNone{}
	case "wildcard":
		return Wildcard{Field: w.Field, Pattern: w.pattern(), Boost: w.Boost}
	case "regexp":
		return Regexp{Field: w.Field, Pattern: w.pattern(), Boost: w.Boost}
	case "fuzzy_match":
		return FuzzyMatch{Field: w.Field, Value: w.Value, Distance: w.Distance, LimitTerms: w.LimitTerms, PrefixLength: w.PrefixLength, Auto: w.Auto, NoTranspositions: w.NoTranspositions, Boost: w.Boost}
	case "geo_distance":
		return GeoDistance{Field: w.Field, Lat: derefFloat(w.Lat), Lon: derefFloat(w.Lon), RadiusKm: w.RadiusKm}
	case "geo_bbox", "geo_bounding_box":
		return GeoBBox{Field: w.Field, MinLat: derefFloat(w.MinLat), MaxLat: derefFloat(w.MaxLat), MinLon: derefFloat(w.MinLon), MaxLon: derefFloat(w.MaxLon)}
	case "constant_score":
		score := 1.0
		if w.Score != nil {
			score = *w.Score
		}
		return ConstantScore{Q: w.innerQuery(), Score: score}
	case "dis_max":
		return DisMax{Queries: toQueries(w.Queries), TieBreaker: w.TieBreaker, Boost: w.Boost}
	case "boosting":
		var pos, neg Query
		if w.Positive != nil {
			pos = w.Positive.ToQuery()
		}
		if w.Negative != nil {
			neg = w.Negative.ToQuery()
		}
		nb := w.NegativeBoost
		if nb == 0 {
			nb = 0.5
		}
		return Boosting{Positive: pos, Negative: neg, NegativeBoost: nb}
	case "function_score":
		return FunctionScore{Q: w.innerQuery(), Field: w.Field, Modifier: w.Modifier, Factor: w.Factor, Origin: w.Origin, Scale: w.Scale, Boost: w.Boost}
	case "more_like_this":
		return MoreLikeThis{Fields: w.Fields, Doc: w.Doc, LikeID: w.LikeID, MaxTerms: w.MaxTerms, Boost: w.Boost}
	case "boost":
		return BoostQuery{Q: w.innerQuery(), Boost: w.Boost}
	default:
		if q, err := buildRegisteredWireQuery(w); err == nil && q != nil {
			return q
		}
		return MatchNone{}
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
	case "", "all", "match_all", "match_none", "term", "terms", "in", "prefix", "suffix", "contains", "fuzzy", "fuzzy_match", "exists", "missing", "range", "phrase", "proximity", "cidr", "domain_wildcard", "compound", "vector", "and", "or", "bool", "simple",
		"match", "multi_match", "query_string", "wildcard", "regexp", "geo_distance", "geo_bbox", "geo_bounding_box",
		"constant_score", "dis_max", "boosting", "function_score", "more_like_this", "boost":
	default:
		if !isRegisteredWireQueryType(w.Type) {
			return fmt.Errorf("unsupported query type %q", w.Type)
		}
	}
	if err := w.validateWireExtras(ix, depth); err != nil {
		return err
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
	if w.TimeoutMS < 0 || w.TimeoutMS > 120000 || w.Distance > 3 || w.LimitTerms > 1000 || len(w.Values) > 10000 || len(w.Must)+len(w.Should)+len(w.Filter)+len(w.MustNot) > 256 {
		return fmt.Errorf("invalid query bounds")
	}
	if ix != nil && len(ix.cfg.Schema.Fields) > 0 {
		known := func(field string) bool {
			if field == "" {
				return true
			}
			if _, ok := ix.cfg.Schema.Fields[field]; ok {
				return true
			}
			for _, opt := range ix.cfg.Schema.Fields {
				if field == opt.IndexAlias || field == opt.StoredAlias {
					return true
				}
			}
			return false
		}
		if !known(w.Field) {
			return fmt.Errorf("unknown field %q", w.Field)
		}
		for _, field := range w.Fields {
			if !known(field) {
				return fmt.Errorf("unknown field %q", field)
			}
		}
		for _, sf := range w.Sort {
			if sf.Field != "_score" && !known(sf.Field) {
				return fmt.Errorf("unknown sort field %q", sf.Field)
			}
		}
		for _, field := range w.Facets {
			if !known(field) {
				return fmt.Errorf("unknown facet field %q", field)
			}
		}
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
	if len(res.Aggregations) > 0 {
		out["aggregations"] = res.Aggregations
	}
	if res.NextSearchAfter != "" {
		out["next_search_after"] = res.NextSearchAfter
	}
	if res.CollapsedTotal > 0 {
		out["collapsed_total"] = res.CollapsedTotal
	}
	return out
}

// ---------------------------------------------------------------------------
// Shared HTTP hardening helpers (error model, strict JSON, egress guard,
// path confinement, identifier quoting, redaction, cursor, idempotency).
// ---------------------------------------------------------------------------

var (
	ErrInvalidIndexID    = errors.New("invalid index id")
	ErrIndexExists       = errors.New("index already exists")
	ErrIndexNotFound     = errors.New("index not found")
	ErrEgressDenied      = errors.New("datasource target denied by egress policy")
	ErrPathOutsideData   = errors.New("path is outside the data directory")
	ErrInvalidIdentifier = errors.New("invalid SQL identifier")
)

// ValidIndexID reports whether id is a safe public index identifier:
// ^[a-z0-9][a-z0-9_-]{0,63}$
func ValidIndexID(id string) bool { return validIndexIDRe.MatchString(id) }

var validIndexIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// decodeJSONStrict decodes the request body rejecting unknown fields and
// trailing data. Empty bodies decode as the zero value when allowEmpty.
func decodeJSONStrict(c fh.Ctx, v any, allowEmpty bool) error {
	body := c.Body()
	if len(bytes.TrimSpace(body)) == 0 {
		if allowEmpty {
			return nil
		}
		return errors.New("request body required")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data after JSON body")
	}
	return nil
}

// requestIDOf returns the fh request-id for error bodies / log correlation.
func requestIDOf(c fh.Ctx) string {
	if c == nil {
		return ""
	}
	if v, ok := c.Locals("request_id").(string); ok && v != "" {
		return v
	}
	return c.Get("X-Request-ID")
}

func errorCodeForStatus(status int) string {
	switch status {
	case 400:
		return "bad_request"
	case 401:
		return "unauthorized"
	case 403:
		return "forbidden"
	case 404:
		return "not_found"
	case 409:
		return "conflict"
	case 413:
		return "payload_too_large"
	case 429:
		return "rate_limited"
	case 502:
		return "upstream_error"
	case 503:
		return "unavailable"
	default:
		if status >= 500 {
			return "internal_error"
		}
		return "error"
	}
}

var secretValueRe = regexp.MustCompile(`(?i)(password|passwd|pwd|secret|token|api[_-]?key|authorization)\s*[:=]\s*[^\s,;\"']+`)
var dsnCredRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/@\s:]+:[^/@\s]+@`)
var mysqlCredRe = regexp.MustCompile(`(?i)(^|[\s\"'])[^:\s\"'/@]+:[^@\s\"'/]+@tcp\(`)

// redactSecrets strips credential-shaped substrings from messages/logs.
func redactSecrets(s string) string {
	s = dsnCredRe.ReplaceAllString(s, "$1***:***@")
	s = mysqlCredRe.ReplaceAllString(s, "$1***:***@tcp(")
	s = secretValueRe.ReplaceAllString(s, "$1=***")
	return s
}

// safeErrorMessage returns a client-safe message: internal errors (>=500)
// are generic; client errors are redacted and length-capped so DSNs, file
// paths from drivers, etc. do not leak verbatim.
func safeErrorMessage(status int, message string) string {
	if status >= 500 {
		return "internal error"
	}
	message = redactSecrets(strings.TrimSpace(message))
	// Strip absolute filesystem paths.
	for _, prefix := range []string{"/home/", "/tmp/", "/var/", "/etc/", "/root/"} {
		for {
			i := strings.Index(message, prefix)
			if i < 0 {
				break
			}
			j := i
			for j < len(message) && !strings.ContainsRune(" \t\"'`,;)", rune(message[j])) {
				j++
			}
			message = message[:i] + "<path>" + message[j:]
		}
	}
	if len(message) > 512 {
		message = message[:512]
	}
	if message == "" {
		message = errorCodeForStatus(status)
	}
	return message
}

// escapeMetricLabel escapes a Prometheus label value.
func escapeMetricLabel(v string) string {
	r := strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n")
	return r.Replace(v)
}

// confinePath resolves p inside root (relative p is joined to root) and
// rejects escapes, including via symlinked parents that exist.
func confinePath(root, p string) (string, error) {
	if strings.TrimSpace(root) == "" {
		root = filepath.Join("data", "indexes")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(absRoot, p)
	}
	abs, err := filepath.Abs(filepath.Clean(p))
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", ErrPathOutsideData
	}
	// Symlink check on the deepest existing ancestor.
	ancestor := abs
	for {
		if _, err := os.Lstat(ancestor); err == nil {
			break
		}
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			break
		}
		ancestor = parent
	}
	if resolved, err := filepath.EvalSymlinks(ancestor); err == nil {
		relRoot := absRoot
		if r, err := filepath.EvalSymlinks(absRoot); err == nil {
			relRoot = r
		}
		rel2, err := filepath.Rel(relRoot, resolved)
		if err != nil || rel2 == ".." || strings.HasPrefix(rel2, ".."+string(filepath.Separator)) {
			return "", ErrPathOutsideData
		}
	}
	return abs, nil
}

// quoteSQLIdentifier validates and quotes a (possibly schema-qualified)
// identifier for the given driver family. Raw fragments are rejected.
func quoteSQLIdentifier(driver, ident string) (string, error) {
	parts := strings.Split(strings.TrimSpace(ident), ".")
	if len(parts) == 0 || len(parts) > 3 {
		return "", ErrInvalidIdentifier
	}
	quote := byte('"')
	switch strings.ToLower(driver) {
	case "mysql", "mariadb":
		quote = '`'
	}
	out := make([]string, len(parts))
	for i, part := range parts {
		part = strings.Trim(part, "\"`[]")
		if !validSQLIdentifier(part) {
			return "", fmt.Errorf("%w: %q", ErrInvalidIdentifier, ident)
		}
		out[i] = string(quote) + part + string(quote)
	}
	return strings.Join(out, "."), nil
}

// validateWhereClause rejects obviously dangerous raw WHERE fragments from
// API callers. Structured filters are preferred; this is a guardrail for the
// legacy raw string: no statement separators, comments, subqueries, or DML.
func validateWhereClause(where string) error {
	w := strings.TrimSpace(where)
	if w == "" {
		return nil
	}
	if len(w) > 4096 {
		return errors.New("where clause too long")
	}
	upper := strings.ToUpper(w)
	for _, bad := range []string{";", "--", "/*", "*/", " UNION ", " SELECT ", " INSERT ", " UPDATE ", " DELETE ", " DROP ", " ALTER ", " CREATE ", " TRUNCATE ", " EXEC", " INTO OUTFILE", " LOAD_FILE", " SLEEP(", " BENCHMARK("} {
		if strings.Contains(upper, bad) {
			return fmt.Errorf("where clause contains disallowed fragment %q; use structured filters", strings.TrimSpace(bad))
		}
	}
	if strings.HasPrefix(upper, "SELECT ") {
		return errors.New("where clause must be a predicate, not a statement")
	}
	return nil
}

// AllowPrivateDatasourceTargets reports whether egress to private/loopback
// datasource targets is explicitly allowed (config/env opt-in). Local
// development against localhost MySQL/Postgres must opt in deliberately.
func AllowPrivateDatasourceTargets() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("LOOKUPX_ALLOW_PRIVATE_DATASOURCES")))
	return v == "1" || v == "true" || v == "yes"
}

func isPrivateOrLocalIP(ip net.IP) bool {
	return ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified()
}

// checkEgressHost denies private/loopback/link-local targets (incl. cloud
// metadata 169.254.169.254) unless explicitly allowed. Hostnames are
// resolved and every answer must be public (DNS-rebinding guard at check
// time; dial-time pinning is done for HTTP via guardedDialContext).
func checkEgressHost(host string, allowPrivate bool) error {
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" {
		return fmt.Errorf("%w: empty host", ErrEgressDenied)
	}
	if allowPrivate || AllowPrivateDatasourceTargets() {
		return nil
	}
	if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") || strings.HasSuffix(strings.ToLower(host), ".local") || strings.HasSuffix(strings.ToLower(host), ".internal") {
		return fmt.Errorf("%w: %s", ErrEgressDenied, host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isPrivateOrLocalIP(ip) {
			return fmt.Errorf("%w: %s", ErrEgressDenied, host)
		}
		return nil
	}
	ips, err := net.LookupIP(host)
	if err != nil {
		return fmt.Errorf("%w: cannot resolve %s", ErrEgressDenied, host)
	}
	for _, ip := range ips {
		if isPrivateOrLocalIP(ip) {
			return fmt.Errorf("%w: %s resolves to a non-public address", ErrEgressDenied, host)
		}
	}
	return nil
}

// checkDatasourceEgress extracts the host from a DSN/URL and applies the
// egress policy. SQLite/file DSNs are local by design and handled elsewhere.
func checkDatasourceEgress(driver, dsn string, allowPrivate bool) error {
	d := strings.ToLower(strings.TrimSpace(driver))
	if d == "sqlite" || d == "sqlite3" || d == "" && !strings.Contains(dsn, "://") && !strings.Contains(dsn, "@tcp(") {
		// Still check URL-shaped DSNs below.
		if !strings.Contains(dsn, "://") {
			return nil
		}
	}
	host := dsnHost(dsn)
	if host == "" {
		return nil // unix socket / local file style DSN
	}
	return checkEgressHost(host, allowPrivate)
}

func dsnHost(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	if i := strings.Index(dsn, "@tcp("); i >= 0 {
		rest := dsn[i+5:]
		if j := strings.Index(rest, ")"); j >= 0 {
			hostport := rest[:j]
			if h, _, err := net.SplitHostPort(hostport); err == nil {
				return h
			}
			return hostport
		}
	}
	if strings.Contains(dsn, "://") {
		if u, err := url.Parse(dsn); err == nil && u.Host != "" {
			return u.Hostname()
		}
	}
	// postgres keyword DSN: host=...
	for _, field := range strings.Fields(dsn) {
		if strings.HasPrefix(field, "host=") {
			return strings.Trim(strings.TrimPrefix(field, "host="), "'\"")
		}
	}
	return ""
}

// memoryCursor is an opaque keyset cursor for in-memory indexes.
type memoryCursor struct {
	After DocID `json:"a"`
}

func encodeMemoryCursor(after DocID) string {
	b, _ := json.Marshal(memoryCursor{After: after})
	return "mem1." + base64.RawURLEncoding.EncodeToString(b)
}

func decodeMemoryCursor(s string) (DocID, bool) {
	if !strings.HasPrefix(s, "mem1.") {
		return 0, false
	}
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, "mem1."))
	if err != nil {
		return 0, false
	}
	var cur memoryCursor
	if json.Unmarshal(b, &cur) != nil {
		return 0, false
	}
	return cur.After, true
}

// idempotency store: key -> stored response (bounded, TTL).
type idempotencyEntry struct {
	status  int
	body    []byte
	expires time.Time
}

type idempotencyStore struct {
	mu      sync.Mutex
	entries map[string]idempotencyEntry
}

func (s *idempotencyStore) get(key string) (idempotencyEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key]
	if !ok || time.Now().After(e.expires) {
		delete(s.entries, key)
		return idempotencyEntry{}, false
	}
	return e, true
}

func (s *idempotencyStore) put(key string, status int, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]idempotencyEntry)
	}
	if len(s.entries) >= 10000 {
		now := time.Now()
		for k, e := range s.entries {
			if now.After(e.expires) {
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= 10000 {
			return
		}
	}
	s.entries[key] = idempotencyEntry{status: status, body: append([]byte(nil), body...), expires: time.Now().Add(24 * time.Hour)}
}

// parseTimeoutMS validates a per-request timeout (query param or body).
func parseTimeoutMS(raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 0 || n > 120000 {
		return 0, errors.New("timeout_ms must be between 0 and 120000")
	}
	return time.Duration(n) * time.Millisecond, nil
}

// suggestTerms returns dictionary terms with the given prefix, weighted by
// document frequency, for autocomplete/spellcheck-style endpoints.
func suggestTerms(ix *Index, field, text string, limit int) []map[string]any {
	if limit <= 0 || limit > 100 {
		limit = 10
	}
	prefix := strings.ToLower(strings.TrimSpace(text))
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	type cand struct {
		term string
		df   int
	}
	var cands []cand
	collect := func(fi *fieldIndex) {
		for term, bm := range fi.terms {
			if strings.HasPrefix(term, prefix) {
				cands = append(cands, cand{term, bm.Count()})
			}
		}
		for term := range fi.termOne {
			if strings.HasPrefix(term, prefix) {
				if _, dup := fi.terms[term]; !dup {
					cands = append(cands, cand{term, 1})
				}
			}
		}
	}
	if field != "" {
		if fi := ix.fields[field]; fi != nil {
			collect(fi)
		}
	} else {
		for _, fi := range ix.fields {
			collect(fi)
		}
	}
	// Dedupe keeping max df, sort by df desc then term.
	best := map[string]int{}
	for _, c := range cands {
		if c.df > best[c.term] {
			best[c.term] = c.df
		}
	}
	cands = cands[:0]
	for term, df := range best {
		cands = append(cands, cand{term, df})
	}
	for i := 0; i < len(cands); i++ {
		for j := i + 1; j < len(cands); j++ {
			if cands[j].df > cands[i].df || cands[j].df == cands[i].df && cands[j].term < cands[i].term {
				cands[i], cands[j] = cands[j], cands[i]
			}
		}
	}
	if len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]map[string]any, 0, len(cands))
	for _, c := range cands {
		out = append(out, map[string]any{"text": c.term, "score": c.df})
	}
	return out
}

// applyBulkNDJSON applies NDJSON bulk operations. Supported lines:
//
//	{"_id":"1","doc":{...}}            upsert
//	{"index":{"_id":"1"}} + doc line   ES-style upsert
//	{"delete":{"_id":"1"}}             delete
//	{"update":{"_id":"1"}} + {"doc":{partial}}  partial merge
//
// Returns per-item results; errors are per-item, not whole-request, except
// malformed envelopes / caps.
func applyBulkNDJSON(ctx interface{ Err() error }, ix *Index, body []byte) (map[string]any, int, error) {
	lines := bytes.Split(body, []byte("\n"))
	if len(lines) > 100001 {
		return nil, 413, errors.New("bulk request exceeds 100000 lines")
	}
	type item struct {
		ID     string `json:"id,omitempty"`
		Action string `json:"action"`
		OK     bool   `json:"ok"`
		Error  string `json:"error,omitempty"`
	}
	items := []item{}
	indexed, deleted, failed := 0, 0, 0
	var pendingAction, pendingID string
	for _, raw := range lines {
		if ctx != nil && ctx.Err() != nil {
			return nil, 503, ctx.Err()
		}
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 {
			continue
		}
		if len(raw) > 4<<20 {
			return nil, 413, errors.New("bulk line exceeds 4 MiB")
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			items = append(items, item{Action: "parse", Error: "invalid JSON line"})
			failed++
			continue
		}
		// Action envelope?
		action := ""
		var actionID string
		for _, name := range []string{"index", "create", "update", "delete"} {
			if rawAction, ok := obj[name]; ok && len(obj) == 1 {
				action = name
				var meta struct {
					ID string `json:"_id"`
				}
				_ = json.Unmarshal(rawAction, &meta)
				actionID = meta.ID
			}
		}
		if action == "delete" {
			if actionID == "" {
				items = append(items, item{Action: action, Error: "_id required"})
				failed++
				continue
			}
			if _, ok := ix.Get(actionID); !ok {
				items = append(items, item{ID: actionID, Action: action, Error: "document not found"})
				failed++
				continue
			}
			if err := ix.Delete(actionID); err != nil {
				items = append(items, item{ID: actionID, Action: action, Error: safeErrorMessage(400, err.Error())})
				failed++
			} else {
				items = append(items, item{ID: actionID, Action: action, OK: true})
				deleted++
			}
			continue
		}
		if action != "" {
			pendingAction, pendingID = action, actionID
			continue
		}
		// Document line (pending action or standalone).
		id := pendingID
		docRaw := raw
		var wrapper struct {
			ID  string          `json:"_id"`
			Alt string          `json:"id"`
			Doc json.RawMessage `json:"doc"`
		}
		_ = json.Unmarshal(raw, &wrapper)
		if wrapper.Doc != nil {
			docRaw = wrapper.Doc
			if id == "" {
				id = wrapper.ID
			}
			if id == "" {
				id = wrapper.Alt
			}
		} else if id == "" {
			id = wrapper.ID
			if id == "" {
				id = wrapper.Alt
			}
		}
		var doc Document
		if err := json.Unmarshal(docRaw, &doc); err != nil || doc == nil {
			items = append(items, item{ID: id, Action: "index", Error: "invalid document"})
			failed++
			pendingAction, pendingID = "", ""
			continue
		}
		if id == "" {
			if v, ok := doc["_id"]; ok {
				id = fmt.Sprint(v)
			}
		}
		if id == "" {
			items = append(items, item{Action: "index", Error: "_id required"})
			failed++
			pendingAction, pendingID = "", ""
			continue
		}
		if pendingAction == "update" {
			existing, ok := ix.Get(id)
			if !ok {
				items = append(items, item{ID: id, Action: "update", Error: "document not found"})
				failed++
				pendingAction, pendingID = "", ""
				continue
			}
			for k, v := range doc {
				existing[k] = v
			}
			doc = existing
		}
		if err := ix.Upsert(id, doc); err != nil {
			items = append(items, item{ID: id, Action: "index", Error: safeErrorMessage(400, err.Error())})
			failed++
		} else {
			items = append(items, item{ID: id, Action: "index", OK: true})
			indexed++
		}
		pendingAction, pendingID = "", ""
	}
	return map[string]any{"ok": failed == 0, "indexed": indexed, "deleted": deleted, "failed": failed, "items": items}, 200, nil
}

const openAPISpecJSON = `{
  "openapi": "3.0.3",
  "info": {
    "title": "LookupX API",
    "version": "1.0.0",
    "description": "Scopes: search:read, docs:write, index:admin, datasource:admin. Legacy lookup:read=search:read, lookup:write=all. Errors: {ok:false,status,error:{code,message,request_id}}."
  },
  "servers": [
    {
      "url": "/"
    }
  ],
  "components": {
    "securitySchemes": {
      "apiKey": {
        "type": "apiKey",
        "in": "header",
        "name": "X-API-Key"
      },
      "bearer": {
        "type": "http",
        "scheme": "bearer"
      }
    },
    "schemas": {
      "WireQuery": {
        "type": "object",
        "description": "LookupX query JSON. type selects the query; unknown types/fields/JSON keys are rejected with 400. Request options (limit, offset, sort, facets, aggregations, highlight, explain, collapse_field, rescore, search_after, post_filter) apply on search endpoints.",
        "properties": {
          "type": {
            "type": "string",
            "enum": [
              "match_all",
              "match_none",
              "term",
              "terms",
              "prefix",
              "suffix",
              "contains",
              "fuzzy",
              "fuzzy_match",
              "phrase",
              "proximity",
              "range",
              "exists",
              "missing",
              "cidr",
              "domain_wildcard",
              "compound",
              "vector",
              "and",
              "or",
              "bool",
              "simple",
              "match",
              "multi_match",
              "query_string",
              "wildcard",
              "regexp",
              "geo_distance",
              "geo_bbox",
              "constant_score",
              "dis_max",
              "boosting",
              "function_score",
              "more_like_this",
              "boost",
              "span_term",
              "span_near",
              "span_or",
              "span_not",
              "intervals",
              "terms_set",
              "rank_feature",
              "sparse_vector",
              "nested",
              "has_child",
              "has_parent"
            ],
            "description": "Extended types (span/intervals/terms_set/rank_feature/sparse_vector/nested/has_child/has_parent) take type-specific data in params; see docs/http-api.md."
          },
          "field": {
            "type": "string"
          },
          "fields": {
            "type": "array",
            "items": {
              "type": "string"
            }
          },
          "value": {
            "type": "string"
          },
          "values": {
            "type": "array",
            "items": {
              "type": "string"
            }
          },
          "text": {
            "type": "string"
          },
          "query_text": {
            "type": "string"
          },
          "operator": {
            "type": "string",
            "enum": [
              "or",
              "and"
            ]
          },
          "match_type": {
            "type": "string",
            "enum": [
              "best_fields",
              "most_fields",
              "cross_fields",
              "phrase"
            ]
          },
          "boost": {
            "type": "number"
          },
          "field_boosts": {
            "type": "object",
            "additionalProperties": {
              "type": "number"
            }
          },
          "pattern": {
            "type": "string"
          },
          "distance": {
            "type": "integer"
          },
          "limit_terms": {
            "type": "integer"
          },
          "prefix_length": {
            "type": "integer"
          },
          "auto": {
            "type": "boolean"
          },
          "no_transpositions": {
            "type": "boolean"
          },
          "slop": {
            "type": "integer"
          },
          "ordered": {
            "type": "boolean"
          },
          "gte": {},
          "gt": {},
          "lte": {},
          "lt": {},
          "lat": {
            "type": "number"
          },
          "lon": {
            "type": "number"
          },
          "radius_km": {
            "type": "number"
          },
          "min_lat": {
            "type": "number"
          },
          "max_lat": {
            "type": "number"
          },
          "min_lon": {
            "type": "number"
          },
          "max_lon": {
            "type": "number"
          },
          "must": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/WireQuery"
            }
          },
          "should": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/WireQuery"
            }
          },
          "filter": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/WireQuery"
            }
          },
          "must_not": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/WireQuery"
            }
          },
          "min_should_match": {
            "type": "integer"
          },
          "min_should_match_percent": {
            "type": "integer",
            "minimum": 0,
            "maximum": 100
          },
          "inner": {
            "$ref": "#/components/schemas/WireQuery"
          },
          "queries": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/WireQuery"
            }
          },
          "positive": {
            "$ref": "#/components/schemas/WireQuery"
          },
          "negative": {
            "$ref": "#/components/schemas/WireQuery"
          },
          "negative_boost": {
            "type": "number",
            "minimum": 0,
            "maximum": 1
          },
          "tie_breaker": {
            "type": "number"
          },
          "score": {
            "type": "number"
          },
          "modifier": {
            "type": "string",
            "enum": [
              "field_value_factor",
              "decay"
            ]
          },
          "factor": {
            "type": "number"
          },
          "origin": {
            "type": "number"
          },
          "scale": {
            "type": "number"
          },
          "doc": {
            "type": "object"
          },
          "like_id": {
            "type": "string"
          },
          "max_terms": {
            "type": "integer"
          },
          "vector": {
            "type": "array",
            "items": {
              "type": "number"
            }
          },
          "k": {
            "type": "integer"
          },
          "metric": {
            "type": "string"
          },
          "ef_search": {
            "type": "integer"
          },
          "oversample": {
            "type": "integer"
          },
          "exact": {
            "type": "boolean"
          },
          "params": {
            "type": "object",
            "description": "Extension-type parameters only."
          },
          "limit": {
            "type": "integer"
          },
          "offset": {
            "type": "integer"
          },
          "after_doc_id": {
            "type": "integer"
          },
          "cursor": {
            "type": "string"
          },
          "search_after": {
            "type": "string"
          },
          "skip_total": {
            "type": "boolean"
          },
          "with_docs": {
            "type": "boolean"
          },
          "verbose": {
            "type": "boolean"
          },
          "profile": {
            "type": "boolean"
          },
          "explain": {
            "type": "boolean"
          },
          "timeout_ms": {
            "type": "integer"
          },
          "projection": {
            "type": "array",
            "items": {
              "type": "string"
            }
          },
          "sort": {
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "field": {
                  "type": "string"
                },
                "desc": {
                  "type": "boolean"
                },
                "missing": {
                  "type": "string"
                },
                "mode": {
                  "type": "string"
                },
                "lat": {
                  "type": "number"
                },
                "lon": {
                  "type": "number"
                }
              }
            }
          },
          "facets": {
            "type": "array",
            "items": {
              "type": "string"
            }
          },
          "facet_options": {
            "type": "object",
            "additionalProperties": {
              "type": "object"
            }
          },
          "aggregations": {
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "name": {
                  "type": "string"
                },
                "field": {
                  "type": "string"
                },
                "type": {
                  "type": "string",
                  "enum": [
                    "terms",
                    "range",
                    "histogram",
                    "date_histogram",
                    "stats",
                    "cardinality"
                  ]
                },
                "size": {
                  "type": "integer"
                },
                "min_doc_count": {
                  "type": "integer"
                },
                "order": {
                  "type": "string"
                },
                "interval": {
                  "type": "number"
                },
                "ranges": {
                  "type": "array",
                  "items": {
                    "type": "object"
                  }
                }
              }
            }
          },
          "highlight": {
            "type": "object",
            "properties": {
              "fields": {
                "type": "array",
                "items": {
                  "type": "string"
                }
              },
              "fragment_size": {
                "type": "integer"
              },
              "max_fragments": {
                "type": "integer"
              }
            }
          },
          "collapse_field": {
            "type": "string"
          },
          "rescore": {
            "$ref": "#/components/schemas/WireQuery"
          },
          "rescore_window": {
            "type": "integer"
          },
          "post_filter": {
            "$ref": "#/components/schemas/WireQuery"
          }
        }
      },
      "SearchResponse": {
        "type": "object",
        "properties": {
          "total": {
            "type": "integer"
          },
          "hits": {
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "doc_id": {
                  "type": "integer"
                },
                "score": {
                  "type": "number"
                },
                "doc": {
                  "type": "object"
                },
                "explanation": {
                  "type": "string"
                },
                "highlights": {
                  "type": "array",
                  "items": {
                    "type": "object"
                  }
                }
              }
            }
          },
          "facets": {
            "type": "object"
          },
          "aggregations": {
            "type": "object"
          },
          "next_cursor": {
            "type": "string"
          },
          "next_search_after": {
            "type": "string"
          },
          "collapsed_total": {
            "type": "integer"
          },
          "latency_ns": {
            "type": "integer"
          }
        }
      },
      "Error": {
        "type": "object",
        "properties": {
          "ok": {
            "type": "boolean"
          },
          "status": {
            "type": "integer"
          },
          "error": {
            "type": "object",
            "properties": {
              "code": {
                "type": "string"
              },
              "message": {
                "type": "string"
              },
              "request_id": {
                "type": "string"
              }
            }
          }
        }
      }
    }
  },
  "paths": {
    "/healthz": {
      "get": {
        "summary": "Liveness (unauthenticated)",
        "responses": {
          "200": {
            "description": "ok"
          }
        }
      }
    },
    "/readyz": {
      "get": {
        "summary": "Readiness: indexes loaded (unauthenticated)",
        "responses": {
          "200": {
            "description": "ready"
          },
          "503": {
            "description": "loading"
          }
        }
      }
    },
    "/openapi.json": {
      "get": {
        "summary": "OpenAPI spec",
        "responses": {
          "200": {
            "description": "spec"
          }
        }
      }
    },
    "/v1/health": {
      "get": {
        "summary": "Detailed health",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/metrics": {
      "get": {
        "summary": "Prometheus metrics",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes": {
      "get": {
        "summary": "List indexes",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      },
      "post": {
        "summary": "Create index (201; 409 if exists unless replace)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "201": {
            "description": "201"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          },
          "409": {
            "description": "409"
          }
        }
      },
      "delete": {
        "summary": "Delete index by body/query id (legacy)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/indexes/{id}": {
      "get": {
        "summary": "Get index",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      },
      "delete": {
        "summary": "Delete index or alias",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/indexes/{id}/search": {
      "post": {
        "summary": "Search: full WireQuery surface (match/multi_match/query_string/bool/phrase/fuzzy/wildcard/regexp/geo/constant_score/dis_max/boosting/function_score/more_like_this/vector/...), aggregations, highlight, explain, collapse, rescore, search_after, post_filter",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        },
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "$ref": "#/components/schemas/WireQuery"
              }
            }
          }
        }
      }
    },
    "/v1/indexes/{id}/count": {
      "post": {
        "summary": "Count matches for a WireQuery",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        },
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "$ref": "#/components/schemas/WireQuery"
              }
            }
          }
        }
      }
    },
    "/v1/indexes/{id}/lookup": {
      "get": {
        "summary": "Lookup by query params",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/analyze": {
      "post": {
        "summary": "Analyze text",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/suggest": {
      "post": {
        "summary": "Suggest/autocomplete dictionary terms {field,text,limit}",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/export": {
      "get": {
        "summary": "Export NDJSON stream",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/docs/{docid}": {
      "get": {
        "summary": "Get document",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      },
      "put": {
        "summary": "Upsert document (Idempotency-Key supported)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      },
      "patch": {
        "summary": "Partial update",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      },
      "delete": {
        "summary": "Delete document",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/indexes/{id}/bulk": {
      "post": {
        "summary": "Bulk NDJSON ingest (Idempotency-Key supported)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/delete-by-query": {
      "post": {
        "summary": "Delete documents matching a WireQuery",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        },
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "$ref": "#/components/schemas/WireQuery"
              }
            }
          }
        }
      }
    },
    "/v1/msearch": {
      "post": {
        "summary": "Multi-search",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/aliases": {
      "get": {
        "summary": "List aliases",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/aliases/{alias}": {
      "put": {
        "summary": "Create/swap alias",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      },
      "delete": {
        "summary": "Delete alias",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/indexes/{id}/close": {
      "post": {
        "summary": "Close index",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/open": {
      "post": {
        "summary": "Open index",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/reindex": {
      "post": {
        "summary": "Clone/reindex into target",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "201": {
            "description": "201"
          },
          "404": {
            "description": "404"
          },
          "409": {
            "description": "409"
          }
        }
      }
    },
    "/v1/indexes/{id}/snapshot": {
      "post": {
        "summary": "Snapshot under data dir",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/freeze": {
      "post": {
        "summary": "Freeze",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/persist": {
      "post": {
        "summary": "Persist generation",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/compact": {
      "post": {
        "summary": "Compact",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/repair": {
      "post": {
        "summary": "Repair",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/validate": {
      "get": {
        "summary": "Validate",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      },
      "post": {
        "summary": "Validate",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/generations": {
      "get": {
        "summary": "List generations",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/stats": {
      "get": {
        "summary": "Index stats",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/schema": {
      "get": {
        "summary": "Index schema",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/reload": {
      "post": {
        "summary": "Reload from registered source",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/reload-async": {
      "post": {
        "summary": "Async reload (202 + task_id)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "202": {
            "description": "202"
          }
        }
      }
    },
    "/v1/indexes/{id}/reload-sql": {
      "post": {
        "summary": "Reload from SQL query (SELECT only)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "403": {
            "description": "403"
          },
          "502": {
            "description": "502"
          }
        }
      }
    },
    "/v1/indexes/{id}/reload-table": {
      "post": {
        "summary": "Reload from SQL table",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "403": {
            "description": "403"
          },
          "502": {
            "description": "502"
          }
        }
      }
    },
    "/v1/indexes/{id}/reload-file": {
      "post": {
        "summary": "Reload from uploaded file",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/indexes/{id}/rebuild": {
      "post": {
        "summary": "Rebuild partitioned index (202 + task_id)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "202": {
            "description": "202"
          },
          "409": {
            "description": "409"
          }
        }
      }
    },
    "/v1/infer-columns": {
      "post": {
        "summary": "Infer SQL columns (DSN endpoint)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "403": {
            "description": "403"
          },
          "502": {
            "description": "502"
          }
        }
      }
    },
    "/v1/auto-index": {
      "post": {
        "summary": "Auto-create index from SQL source",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "datasource:admin",
        "responses": {
          "201": {
            "description": "201"
          },
          "403": {
            "description": "403"
          },
          "502": {
            "description": "502"
          }
        }
      }
    },
    "/v1/tasks": {
      "get": {
        "summary": "List tasks",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/tasks/{task}": {
      "get": {
        "summary": "Get task",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/tasks/{task}/cancel": {
      "post": {
        "summary": "Cancel task",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "404": {
            "description": "404"
          }
        }
      }
    },
    "/v1/plan": {
      "get": {
        "summary": "Capacity plan",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/v1/audit": {
      "get": {
        "summary": "Admin/API audit log",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "index:admin",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/auth/setup": {
      "post": {
        "summary": "First-run admin setup (setup_token required)",
        "responses": {
          "200": {
            "description": "session"
          },
          "403": {
            "description": "bad setup token"
          }
        }
      }
    },
    "/auth/login": {
      "post": {
        "summary": "Admin login",
        "responses": {
          "200": {
            "description": "session"
          },
          "401": {
            "description": "invalid"
          },
          "429": {
            "description": "backoff"
          }
        }
      }
    },
    "/auth/logout": {
      "post": {
        "summary": "Logout",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "admin session",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/auth/password": {
      "post": {
        "summary": "Change admin password",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "admin session",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "400"
          },
          "401": {
            "description": "401"
          },
          "403": {
            "description": "403"
          }
        }
      }
    },
    "/auth/session": {
      "get": {
        "summary": "Session status",
        "responses": {
          "200": {
            "description": "status"
          }
        }
      }
    },
    "/v1/indexes/{id}/percolator/queries/{qid}": {
      "put": {
        "summary": "Register/replace a percolator query (process-local)",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "bad request (unknown type/field/option)"
          },
          "401": {
            "description": "unauthorized"
          },
          "403": {
            "description": "forbidden (scope/index)"
          },
          "404": {
            "description": "not found"
          }
        },
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "type": "object",
                "properties": {
                  "query": {
                    "$ref": "#/components/schemas/WireQuery"
                  }
                },
                "required": [
                  "query"
                ]
              }
            }
          }
        }
      },
      "delete": {
        "summary": "Delete a percolator query",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "docs:write",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "bad request (unknown type/field/option)"
          },
          "401": {
            "description": "unauthorized"
          },
          "403": {
            "description": "forbidden (scope/index)"
          },
          "404": {
            "description": "not found"
          }
        }
      }
    },
    "/v1/indexes/{id}/percolator/queries": {
      "get": {
        "summary": "List registered percolator queries",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "bad request (unknown type/field/option)"
          },
          "401": {
            "description": "unauthorized"
          },
          "403": {
            "description": "forbidden (scope/index)"
          },
          "404": {
            "description": "not found"
          }
        }
      }
    },
    "/v1/indexes/{id}/percolator/match": {
      "post": {
        "summary": "Match a document against registered percolator queries",
        "security": [
          {
            "apiKey": []
          },
          {
            "bearer": []
          }
        ],
        "x-required-scope": "search:read",
        "responses": {
          "200": {
            "description": "200"
          },
          "400": {
            "description": "bad request (unknown type/field/option)"
          },
          "401": {
            "description": "unauthorized"
          },
          "403": {
            "description": "forbidden (scope/index)"
          },
          "404": {
            "description": "not found"
          }
        },
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "type": "object",
                "properties": {
                  "doc": {
                    "type": "object"
                  }
                },
                "required": [
                  "doc"
                ]
              }
            }
          }
        }
      }
    }
  }
}`
