// Package lookupx is a typed Go client for the LookupX HTTP API.
// Standard library only. See README.md for a walkthrough and
// docs/http-api.md in the server repository for the full query DSL.
package lookupx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client talks to a LookupX server (default http://127.0.0.1:8089).
type Client struct {
	BaseURL string
	APIKey  string // sent as X-API-Key; scopes: search:read, docs:write, index:admin, datasource:admin
	HTTP    *http.Client
}

// New returns a client for baseURL (trailing slash optional).
func New(baseURL, apiKey string) *Client {
	if baseURL == "" {
		baseURL = "http://127.0.0.1:8089"
	}
	return &Client{
		BaseURL: strings.TrimSuffix(baseURL, "/"),
		APIKey:  apiKey,
		HTTP:    &http.Client{Timeout: 30 * time.Second},
	}
}

// Error is the server error model: {ok:false,status,error:{code,message,request_id}}.
type Error struct {
	Status    int
	Code      string
	Message   string
	RequestID string
}

func (e *Error) Error() string {
	return fmt.Sprintf("lookupx: %d %s: %s (request_id %s)", e.Status, e.Code, e.Message, e.RequestID)
}

// Document is a JSON document.
type Document map[string]any

// Query is the wire query JSON. Type selects the query (match, bool,
// multi_match, query_string, phrase, fuzzy, wildcard, regexp,
// geo_distance, geo_bbox, constant_score, dis_max, boosting,
// function_score, more_like_this, vector, term, range, ...). Request
// options (Limit, Sort, Facets, Aggregations, Highlight, Explain,
// CollapseField, Rescore, SearchAfter, PostFilter) apply on Search.
type Query struct {
	Type                  string             `json:"type"`
	Field                 string             `json:"field,omitempty"`
	Fields                []string           `json:"fields,omitempty"`
	Value                 string             `json:"value,omitempty"`
	Values                []string           `json:"values,omitempty"`
	Text                  string             `json:"text,omitempty"`
	QueryText             string             `json:"query_text,omitempty"`
	Operator              string             `json:"operator,omitempty"`
	MatchType             string             `json:"match_type,omitempty"`
	Boost                 float64            `json:"boost,omitempty"`
	FieldBoosts           map[string]float64 `json:"field_boosts,omitempty"`
	Pattern               string             `json:"pattern,omitempty"`
	Distance              int                `json:"distance,omitempty"`
	LimitTerms            int                `json:"limit_terms,omitempty"`
	PrefixLength          int                `json:"prefix_length,omitempty"`
	Auto                  bool               `json:"auto,omitempty"`
	NoTranspositions      bool               `json:"no_transpositions,omitempty"`
	Slop                  int                `json:"slop,omitempty"`
	Ordered               bool               `json:"ordered,omitempty"`
	GTE                   any                `json:"gte,omitempty"`
	GT                    any                `json:"gt,omitempty"`
	LTE                   any                `json:"lte,omitempty"`
	LT                    any                `json:"lt,omitempty"`
	Lat                   *float64           `json:"lat,omitempty"`
	Lon                   *float64           `json:"lon,omitempty"`
	RadiusKm              float64            `json:"radius_km,omitempty"`
	MinLat                *float64           `json:"min_lat,omitempty"`
	MaxLat                *float64           `json:"max_lat,omitempty"`
	MinLon                *float64           `json:"min_lon,omitempty"`
	MaxLon                *float64           `json:"max_lon,omitempty"`
	Must                  []Query            `json:"must,omitempty"`
	Should                []Query            `json:"should,omitempty"`
	Filter                []Query            `json:"filter,omitempty"`
	MustNot               []Query            `json:"must_not,omitempty"`
	MinShouldMatch        int                `json:"min_should_match,omitempty"`
	MinShouldMatchPercent int                `json:"min_should_match_percent,omitempty"`
	Inner                 *Query             `json:"inner,omitempty"`
	Queries               []Query            `json:"queries,omitempty"`
	Positive              *Query             `json:"positive,omitempty"`
	Negative              *Query             `json:"negative,omitempty"`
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
	Vector                []float64          `json:"vector,omitempty"`
	K                     int                `json:"k,omitempty"`
	Metric                string             `json:"metric,omitempty"`
	Params                map[string]any     `json:"params,omitempty"`

	// Request options (search endpoints).
	Limit         int                     `json:"limit,omitempty"`
	Offset        int                     `json:"offset,omitempty"`
	Verbose       bool                    `json:"verbose,omitempty"`
	WithDocs      bool                    `json:"with_docs,omitempty"`
	SkipTotal     bool                    `json:"skip_total,omitempty"`
	Projection    []string                `json:"projection,omitempty"`
	Sort          []SortField             `json:"sort,omitempty"`
	Facets        []string                `json:"facets,omitempty"`
	FacetOptions  map[string]FacetOptions `json:"facet_options,omitempty"`
	Aggregations  []Aggregation           `json:"aggregations,omitempty"`
	Highlight     *Highlight              `json:"highlight,omitempty"`
	Explain       bool                    `json:"explain,omitempty"`
	CollapseField string                  `json:"collapse_field,omitempty"`
	Rescore       *Query                  `json:"rescore,omitempty"`
	RescoreWindow int                     `json:"rescore_window,omitempty"`
	SearchAfter   string                  `json:"search_after,omitempty"`
	PostFilter    *Query                  `json:"post_filter,omitempty"`
	TimeoutMS     int                     `json:"timeout_ms,omitempty"`
}

// SortField orders results; Field may be "_score" or a geo field with Lat/Lon.
type SortField struct {
	Field   string  `json:"field"`
	Desc    bool    `json:"desc,omitempty"`
	Missing string  `json:"missing,omitempty"`
	Mode    string  `json:"mode,omitempty"`
	Lat     float64 `json:"lat,omitempty"`
	Lon     float64 `json:"lon,omitempty"`
}

// FacetOptions bounds/orders a terms facet.
type FacetOptions struct {
	Size        int    `json:"size,omitempty"`
	MinDocCount int    `json:"min_doc_count,omitempty"`
	Order       string `json:"order,omitempty"`
	Missing     bool   `json:"missing,omitempty"`
}

// Aggregation is one aggregation request (terms, range, histogram,
// date_histogram, stats, cardinality).
type Aggregation struct {
	Name        string     `json:"name,omitempty"`
	Field       string     `json:"field"`
	Type        string     `json:"type"`
	Size        int        `json:"size,omitempty"`
	MinDocCount int        `json:"min_doc_count,omitempty"`
	Order       string     `json:"order,omitempty"`
	Interval    float64    `json:"interval,omitempty"`
	Ranges      []AggRange `json:"ranges,omitempty"`
}

// AggRange is one [From,To) bucket; nil means unbounded.
type AggRange struct {
	From *float64 `json:"from,omitempty"`
	To   *float64 `json:"to,omitempty"`
	Key  string   `json:"key,omitempty"`
}

// Highlight controls hit highlighting.
type Highlight struct {
	Fields       []string `json:"fields,omitempty"`
	FragmentSize int      `json:"fragment_size,omitempty"`
	MaxFragments int      `json:"max_fragments,omitempty"`
}

// Hit is one search result.
type Hit struct {
	DocID       int64            `json:"doc_id"`
	Score       float64          `json:"score"`
	Doc         Document         `json:"doc,omitempty"`
	Explanation string           `json:"explanation,omitempty"`
	Highlights  []map[string]any `json:"highlights,omitempty"`
}

// FacetBucket is one facet/aggregation bucket.
type FacetBucket struct {
	Value   string   `json:"value"`
	Count   int      `json:"count"`
	Numeric *float64 `json:"numeric,omitempty"`
}

// AggResult is one aggregation result.
type AggResult struct {
	Buckets []FacetBucket  `json:"buckets,omitempty"`
	Stats   map[string]any `json:"stats,omitempty"`
	// Cardinality is the distinct-value count for cardinality aggregations.
	Cardinality int `json:"cardinality,omitempty"`
}

// SearchResult is the search response.
type SearchResult struct {
	Total           int                      `json:"total"`
	Hits            []Hit                    `json:"hits"`
	Facets          map[string][]FacetBucket `json:"facets,omitempty"`
	Aggregations    map[string]AggResult     `json:"aggregations,omitempty"`
	NextCursor      string                   `json:"next_cursor,omitempty"`
	NextSearchAfter string                   `json:"next_search_after,omitempty"`
	CollapsedTotal  int                      `json:"collapsed_total,omitempty"`
	LatencyNS       int64                    `json:"latency_ns,omitempty"`
}

// FieldOptions mirrors the server schema field definition (subset).
type FieldOptions struct {
	Kind       string  `json:"kind"`
	Indexed    bool    `json:"indexed,omitempty"`
	Stored     bool    `json:"stored,omitempty"`
	Lowercase  bool    `json:"lowercase,omitempty"`
	Phrase     bool    `json:"phrase,omitempty"`
	Prefix     bool    `json:"prefix,omitempty"`
	Suffix     bool    `json:"suffix,omitempty"`
	Ngram      bool    `json:"ngram,omitempty"`
	Fuzzy      bool    `json:"fuzzy,omitempty"`
	Lookup     bool    `json:"lookup,omitempty"`
	Facetable  bool    `json:"facetable,omitempty"`
	Sortable   bool    `json:"sortable,omitempty"`
	Unique     bool    `json:"unique,omitempty"`
	TermSearch bool    `json:"term_search,omitempty"`
	Boost      float64 `json:"boost,omitempty"`
	Dim        int     `json:"dim,omitempty"`
}

// CreateIndexRequest creates an index. Either Schema ("record") or Fields.
type CreateIndexRequest struct {
	ID      string                  `json:"id"`
	Replace bool                    `json:"replace,omitempty"`
	Schema  string                  `json:"schema,omitempty"`
	Fields  map[string]FieldOptions `json:"-"`
}

// BulkItem is one bulk operation result.
type BulkItem struct {
	ID     string `json:"id,omitempty"`
	Action string `json:"action"`
	OK     bool   `json:"ok"`
	Error  string `json:"error,omitempty"`
}

// BulkResult is the bulk response.
type BulkResult struct {
	OK      bool       `json:"ok"`
	Indexed int        `json:"indexed"`
	Deleted int        `json:"deleted"`
	Failed  int        `json:"failed"`
	Items   []BulkItem `json:"items"`
}

// Suggestion is one suggest/autocomplete entry.
type Suggestion struct {
	Term  string  `json:"term,omitempty"`
	Text  string  `json:"text,omitempty"`
	Score float64 `json:"score,omitempty"`
	Count int     `json:"count,omitempty"`
}

func (c *Client) do(ctx context.Context, method, path string, body any, contentType string, out any) error {
	var reader io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(b)
	case string:
		reader = strings.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
		if contentType == "" {
			contentType = "application/json"
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.APIKey != "" {
		req.Header.Set("X-API-Key", c.APIKey)
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		var env struct {
			Status int `json:"status"`
			Error  struct {
				Code      string `json:"code"`
				Message   string `json:"message"`
				RequestID string `json:"request_id"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &env)
		msg := env.Error.Message
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		return &Error{Status: resp.StatusCode, Code: env.Error.Code, Message: msg, RequestID: env.Error.RequestID}
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func esc(s string) string { return url.PathEscape(s) }

// Health checks GET /healthz (unauthenticated liveness).
func (c *Client) Health(ctx context.Context) error {
	var out map[string]any
	return c.do(ctx, http.MethodGet, "/healthz", nil, "", &out)
}

// CreateIndex creates an index (201; *Error with Status 409 if it exists
// and Replace is false).
func (c *Client) CreateIndex(ctx context.Context, req CreateIndexRequest) error {
	body := map[string]any{"id": req.ID}
	if req.Replace {
		body["replace"] = true
	}
	if len(req.Fields) > 0 {
		body["config"] = map[string]any{"schema": map[string]any{"fields": req.Fields}}
	} else if req.Schema != "" {
		body["schema"] = req.Schema
	}
	return c.do(ctx, http.MethodPost, "/v1/indexes", body, "", nil)
}

// DeleteIndex deletes an index by ID.
func (c *Client) DeleteIndex(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/indexes/"+esc(id), nil, "", nil)
}

// ListIndexes returns the raw index list response.
func (c *Client) ListIndexes(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := c.do(ctx, http.MethodGet, "/v1/indexes", nil, "", &out)
	return out, err
}

// IndexDoc upserts one document.
func (c *Client) IndexDoc(ctx context.Context, index, id string, doc Document) error {
	return c.do(ctx, http.MethodPut, "/v1/indexes/"+esc(index)+"/docs/"+esc(id), doc, "", nil)
}

// GetDoc fetches one document.
func (c *Client) GetDoc(ctx context.Context, index, id string) (Document, error) {
	var out struct {
		ID  string   `json:"id"`
		Doc Document `json:"doc"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/indexes/"+esc(index)+"/docs/"+esc(id), nil, "", &out)
	return out.Doc, err
}

// UpdateDoc merges a partial document (PATCH).
func (c *Client) UpdateDoc(ctx context.Context, index, id string, patch Document) error {
	return c.do(ctx, http.MethodPatch, "/v1/indexes/"+esc(index)+"/docs/"+esc(id), patch, "", nil)
}

// DeleteDoc deletes one document.
func (c *Client) DeleteDoc(ctx context.Context, index, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/indexes/"+esc(index)+"/docs/"+esc(id), nil, "", nil)
}

// Bulk indexes/deletes many documents via NDJSON. Each entry is
// {"_id": id, "doc": {...}} for upsert or {"delete":{"_id":id}}.
func (c *Client) Bulk(ctx context.Context, index string, docs map[string]Document) (*BulkResult, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for id, doc := range docs {
		if err := enc.Encode(map[string]any{"_id": id, "doc": doc}); err != nil {
			return nil, err
		}
	}
	return c.BulkNDJSON(ctx, index, buf.Bytes())
}

// BulkNDJSON sends a raw NDJSON bulk body.
func (c *Client) BulkNDJSON(ctx context.Context, index string, ndjson []byte) (*BulkResult, error) {
	var out BulkResult
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/bulk", ndjson, "application/x-ndjson", &out)
	return &out, err
}

// Search runs a query. Set Verbose on the query for total/facets.
func (c *Client) Search(ctx context.Context, index string, q Query) (*SearchResult, error) {
	var out SearchResult
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/search", q, "", &out)
	return &out, err
}

// Count counts matches for a query.
func (c *Client) Count(ctx context.Context, index string, q Query) (int, error) {
	var out struct {
		Count int `json:"count"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/count", q, "", &out)
	return out.Count, err
}

// DeleteByQuery deletes documents matching a query; returns deleted count.
func (c *Client) DeleteByQuery(ctx context.Context, index string, q Query) (int, error) {
	var out struct {
		Deleted int `json:"deleted"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/delete-by-query", q, "", &out)
	return out.Deleted, err
}

// Suggest returns autocomplete suggestions for a field prefix.
func (c *Client) Suggest(ctx context.Context, index, field, text string, limit int) ([]map[string]any, error) {
	var out struct {
		Suggestions []map[string]any `json:"suggestions"`
	}
	body := map[string]any{"field": field, "text": text, "limit": limit}
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/suggest", body, "", &out)
	return out.Suggestions, err
}

// Analyze tokenizes text with a field's analyzer.
func (c *Client) Analyze(ctx context.Context, index, field, text string) ([]map[string]any, error) {
	var out struct {
		Tokens []map[string]any `json:"tokens"`
	}
	body := map[string]any{"field": field, "text": text}
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/analyze", body, "", &out)
	return out.Tokens, err
}

// RegisterPercolatorQuery registers/replaces a stored query (reverse search).
func (c *Client) RegisterPercolatorQuery(ctx context.Context, index, queryID string, q Query) error {
	body := map[string]any{"query": q}
	return c.do(ctx, http.MethodPut, "/v1/indexes/"+esc(index)+"/percolator/queries/"+esc(queryID), body, "", nil)
}

// DeletePercolatorQuery removes a stored query.
func (c *Client) DeletePercolatorQuery(ctx context.Context, index, queryID string) error {
	return c.do(ctx, http.MethodDelete, "/v1/indexes/"+esc(index)+"/percolator/queries/"+esc(queryID), nil, "", nil)
}

// PercolatorMatch returns IDs of registered queries matching doc.
func (c *Client) PercolatorMatch(ctx context.Context, index string, doc Document) ([]string, error) {
	var out struct {
		Matches []string `json:"matches"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/indexes/"+esc(index)+"/percolator/match", map[string]any{"doc": doc}, "", &out)
	return out.Matches, err
}

// Float64 returns a pointer to v (for Lat/Lon/Score fields).
func Float64(v float64) *float64 { return &v }
