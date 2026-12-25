package lookupx

import (
	"errors"
	"time"
)

type DocID uint64

type FieldKind uint8

const (
	FieldKeyword FieldKind = iota
	FieldText
	FieldInt
	FieldFloat
	FieldBool
	FieldTime
	FieldVector
	FieldGeo
)

// Sentinel errors returned by SearchE, Validate and document validation.
// Callers should match them with errors.Is.
var (
	ErrUnknownField    = errors.New("lookupx: unknown field")
	ErrUnknownAnalyzer = errors.New("lookupx: unknown analyzer")
	ErrInvalidQuery    = errors.New("lookupx: invalid query")
	ErrInvalidDocument = errors.New("lookupx: invalid document")
)

type FieldOptions struct {
	Kind FieldKind `json:"kind"`
	// TimeFormat controls canonical parsing and rendering for FieldTime:
	// date, datetime, time, or datetimez. Empty preserves legacy RFC3339 behavior.
	TimeFormat string `json:"time_format,omitempty"`
	Indexed    bool   `json:"indexed"`
	Stored     bool   `json:"stored"`
	// IndexAlias shares the term/postings index of another field. Use only when
	// both fields have identical indexed values for every document.
	IndexAlias string `json:"index_alias,omitempty"`
	// StoredAlias shares the stored string column of another field. Use only
	// when both fields have identical values for every document.
	StoredAlias string `json:"stored_alias,omitempty"`
	// StoredOnly retains the original value for result documents but does not
	// build term, text, or derived indexes for the field.
	StoredOnly bool `json:"stored_only,omitempty"`
	Sortable   bool `json:"sortable"`
	Facetable  bool `json:"facetable"`
	Lookup     bool `json:"lookup"`
	TermSearch bool `json:"term_search,omitempty"`
	Prefix     bool `json:"prefix"`
	Suffix     bool `json:"suffix"`
	Ngram      bool `json:"ngram"`
	Fuzzy      bool `json:"fuzzy"`
	Phrase     bool `json:"phrase"`
	Lowercase  bool `json:"lowercase"`
	Unique     bool `json:"unique"`
	MinGram    int  `json:"min_gram"`
	MaxGram    int  `json:"max_gram"`
	// MinPrefix/MaxPrefix bound prefix-index expansion. For large keyword
	// fields, use MinPrefix=3 to avoid huge low-selectivity prefixes like
	// "9" and "99". MaxPrefix<=0 means full length.
	MinPrefix int    `json:"min_prefix,omitempty"`
	MaxPrefix int    `json:"max_prefix,omitempty"`
	TTLField  bool   `json:"ttl_field"`
	Analyzer  string `json:"analyzer,omitempty"`
	// SearchAnalyzer overrides Analyzer at query time when set.
	SearchAnalyzer string `json:"search_analyzer,omitempty"`
	// Normalize selects an explicit value normalizer: email, phone, domain,
	// url or ip. Empty means none; field names never imply a normalizer.
	Normalize string `json:"normalize,omitempty"`
	// Synonyms maps a term to same-position expansions applied at query time
	// for this field only.
	Synonyms map[string][]string `json:"synonyms,omitempty"`
	// BM25K1/BM25B override Config BM25 parameters for this field. Nil uses
	// the config value (defaults k1=1.2, b=0.75).
	BM25K1 *float64 `json:"bm25_k1,omitempty"`
	BM25B  *float64 `json:"bm25_b,omitempty"`
	Boost  float64  `json:"boost,omitempty"`
	Dim    int      `json:"dim,omitempty"`
	// Vector index tuning. Zero values use production-safe defaults.
	VectorM              int    `json:"vector_m,omitempty"`
	VectorEFConstruction int    `json:"vector_ef_construction,omitempty"`
	VectorEFSearch       int    `json:"vector_ef_search,omitempty"`
	VectorMetric         string `json:"vector_metric,omitempty"` // cosine, dot, l2
}

type Schema struct {
	Fields map[string]FieldOptions `json:"fields"`
}

type Document map[string]any

type Clock interface {
	Now() time.Time
	Unix() int64
	UnixNano() int64
}

type SystemClock struct{}

func (SystemClock) Now() time.Time  { return time.Now() }
func (SystemClock) Unix() int64     { return time.Now().Unix() }
func (SystemClock) UnixNano() int64 { return time.Now().UnixNano() }

type StaticClock struct{ T time.Time }

func (c StaticClock) Now() time.Time {
	if c.T.IsZero() {
		return time.Unix(0, 0)
	}
	return c.T
}
func (c StaticClock) Unix() int64     { return c.Now().Unix() }
func (c StaticClock) UnixNano() int64 { return c.Now().UnixNano() }

type Config struct {
	Schema       Schema       `json:"schema"`
	LookupRules  []LookupRule `json:"lookup_rules,omitempty"`
	WALPath      string       `json:"wal_path"`
	SnapshotPath string       `json:"snapshot_path"`
	// AutoFlushEvery, when > 0 and a WAL is configured, fsyncs the WAL on
	// this interval from a background goroutine stopped by Close.
	AutoFlushEvery time.Duration `json:"auto_flush_every"`
	EnableWAL      bool          `json:"enable_wal"`
	APIKeys        []string      `json:"api_keys,omitempty"`
	TenantField    string        `json:"tenant_field,omitempty"`
	AuditPath      string        `json:"audit_path,omitempty"`
	SlowQueryNanos int64         `json:"slow_query_nanos,omitempty"`
	RateLimitQPS   int           `json:"rate_limit_qps,omitempty"`
	// WALSyncEveryWrite fsyncs the WAL after every mutation. It is slower but
	// provides the strongest single-node durability guarantee for financial or
	// critical workloads. Leave false for high-throughput ingestion and call Flush
	// or SaveSnapshot at controlled boundaries.
	WALSyncEveryWrite bool `json:"wal_sync_every_write,omitempty"`
	// StrictRecovery makes WAL replay fail on malformed/corrupt records instead
	// of skipping them. Enable it for production recovery validation.
	StrictRecovery bool `json:"strict_recovery,omitempty"`
	// Durability selects off|batch|sync (see DurabilityMode). Empty means:
	// batch (strict recovery) when a WAL is configured, off otherwise.
	// Set DurabilityOff explicitly for rebuildable indexes that want the
	// old non-strict recovery behavior.
	Durability DurabilityMode `json:"durability,omitempty"`
	// AllowLegacySnapshot permits LoadSnapshot to read pre-envelope JSON
	// snapshots without a checksum. Migration only; default false.
	AllowLegacySnapshot bool `json:"allow_legacy_snapshot,omitempty"`
	// MaxRequestBytes limits JSON request bodies served by Server. Zero uses a
	// conservative default.
	MaxRequestBytes int64 `json:"max_request_bytes,omitempty"`
	// MaxSearchLimit caps API search limits. Zero uses a conservative default.
	MaxSearchLimit int `json:"max_search_limit,omitempty"`
	// DisableSource skips storing/cloning original documents. It is the fastest/lowest-memory mode
	// for pure lookup/search indexes where callers only need IDs and indexed columns.
	DisableSource bool `json:"disable_source,omitempty"`
	// AppendOnly skips the external-id-to-doc-id map and duplicate/update checks.
	// Use it for immutable bulk builds where each source row ID is unique. Search
	// results still include IDs through the doc-id-to-external-id column, but Get,
	// Delete, and repeated Upsert-by-ID are not available in this mode.
	AppendOnly      bool  `json:"append_only,omitempty"`
	InitialCapacity int   `json:"initial_capacity,omitempty"`
	Clock           Clock `json:"-"`
	CollectTook     bool  `json:"collect_took,omitempty"`
	// BM25K1/BM25B are the default BM25 parameters. Nil means k1=1.2, b=0.75.
	BM25K1 *float64 `json:"bm25_k1,omitempty"`
	BM25B  *float64 `json:"bm25_b,omitempty"`
	// Compounds registers compound-key field sets indexed on every Upsert,
	// e.g. [][]string{{"tenant","status"}} for Compound queries.
	Compounds [][]string `json:"compounds,omitempty"`
}

// LookupRule maps a request parameter to a normal schema field filter.
// It lets an index expose domain-specific query parameters without embedding
// those rules in application code.
type LookupRule struct {
	Parameter string `json:"parameter"`
	Field     string `json:"field"`
	Operator  string `json:"operator"`
	GroupBy   string `json:"group_by,omitempty"`
}

type Stats struct {
	Docs             int   `json:"docs"`
	LiveDocs         int   `json:"live_docs"`
	DeletedDocs      int   `json:"deleted_docs"`
	Fields           int   `json:"fields"`
	Terms            int   `json:"terms"`
	Prefixes         int   `json:"prefixes"`
	Suffixes         int   `json:"suffixes"`
	Ngrams           int   `json:"ngrams"`
	NumericCols      int   `json:"numeric_cols"`
	StringCols       int   `json:"string_cols"`
	WALBytes         int64 `json:"wal_bytes"`
	Snapshots        int   `json:"snapshots"`
	Vectors          int   `json:"vectors"`
	VectorNodes      int   `json:"vector_nodes"`
	VectorTombstones int   `json:"vector_tombstones"`
	Segments         int   `json:"segments"`
	Shards           int   `json:"shards"`
	Closed           bool  `json:"closed,omitempty"`
	ReadOnly         bool  `json:"read_only,omitempty"`
}

type Hit struct {
	// ID is retained for in-process callers; JSON search and lookup responses
	// use DocID as their result identifier to avoid sending both values.
	ID          string      `json:"-"`
	DocID       DocID       `json:"doc_id"`
	Score       float64     `json:"score"`
	Doc         Document    `json:"doc,omitempty"`
	Fields      []string    `json:"fields,omitempty"`
	Explanation string      `json:"explanation,omitempty"`
	Highlights  []Highlight `json:"highlights,omitempty"`
}

type FacetBucket struct {
	Value string `json:"value"`
	Count int    `json:"count"`
	// Numeric is set for numeric/date aggregation buckets.
	Numeric *float64 `json:"numeric,omitempty"`
}

// FacetOptions bounds and orders a terms facet.
type FacetOptions struct {
	Size        int    `json:"size,omitempty"` // max buckets; 0 = all
	MinDocCount int    `json:"min_doc_count,omitempty"`
	Order       string `json:"order,omitempty"`   // count_desc (default), count_asc, key_asc, key_desc
	Missing     bool   `json:"missing,omitempty"` // include a "_missing" bucket
}

// AggRange is one [From,To) bucket for range aggregations. Nil = unbounded.
type AggRange struct {
	From *float64 `json:"from,omitempty"`
	To   *float64 `json:"to,omitempty"`
	Key  string   `json:"key,omitempty"`
}

// AggRequest is one aggregation over the matching document set.
// Type: terms, range, histogram, date_histogram, stats, cardinality.
type AggRequest struct {
	Name        string     `json:"name,omitempty"` // defaults to Field
	Field       string     `json:"field"`
	Type        string     `json:"type"`
	Size        int        `json:"size,omitempty"`
	MinDocCount int        `json:"min_doc_count,omitempty"`
	Order       string     `json:"order,omitempty"`
	Interval    float64    `json:"interval,omitempty"` // histogram width / date_histogram seconds
	Ranges      []AggRange `json:"ranges,omitempty"`
}

type AggStats struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Sum   float64 `json:"sum"`
	Avg   float64 `json:"avg"`
}

type AggResult struct {
	Buckets     []FacetBucket `json:"buckets,omitempty"`
	Stats       *AggStats     `json:"stats,omitempty"`
	Cardinality int           `json:"cardinality,omitempty"`
}

// HighlightOptions controls SearchRequest highlighting.
type HighlightOptions struct {
	Fields       []string `json:"fields,omitempty"`
	FragmentSize int      `json:"fragment_size,omitempty"`
	MaxFragments int      `json:"max_fragments,omitempty"`
}

type SortField struct {
	Field   string  `json:"field"` // field name, "_score", or a geo field with Lat/Lon set
	Desc    bool    `json:"desc,omitempty"`
	Missing string  `json:"missing,omitempty"` // first or last (independent of Desc)
	Mode    string  `json:"mode,omitempty"`    // multi-value: min (default) or max
	Lat     float64 `json:"lat,omitempty"`     // geo sort origin
	Lon     float64 `json:"lon,omitempty"`
}

type Result struct {
	Total        int                      `json:"total"`
	Hits         []Hit                    `json:"hits"`
	Facets       map[string][]FacetBucket `json:"facets,omitempty"`
	Took         int64                    `json:"took_ns"`
	TraceID      string                   `json:"trace_id,omitempty"`
	Profile      []ProfileEvent           `json:"profile,omitempty"`
	NextCursor   string                   `json:"next_cursor,omitempty"`
	Aggregations map[string]AggResult     `json:"aggregations,omitempty"`
	// Aggregations2 holds structured extended aggregations when requested.
	Aggregations2 map[string]AggResult2 `json:"aggregations2,omitempty"`
	// NextSearchAfter is an opaque cursor for SearchRequest.SearchAfter.
	NextSearchAfter string `json:"next_search_after,omitempty"`
	// CollapsedTotal is the number of collapse groups when collapsing.
	CollapsedTotal int `json:"collapsed_total,omitempty"`
}

type AnalyzeToken struct {
	Term     string `json:"term"`
	Position int    `json:"position"`
	Start    int    `json:"start,omitempty"` // byte offset in the analyzed text
	End      int    `json:"end,omitempty"`
}

type ProfileEvent struct {
	Opens        int    `json:"partition_opens"`
	CacheHits    int    `json:"cache_hits"`
	SummaryReads int    `json:"summary_reads,omitempty"`
	Clause       string `json:"clause"`
	Field        string `json:"field,omitempty"`
	Estimated    int    `json:"estimated,omitempty"`
	Partitions   int    `json:"partitions,omitempty"`
	Pruned       int    `json:"pruned,omitempty"`
	TookNS       int64  `json:"took_ns"`
	Hits         int    `json:"hits"`
}

type Highlight struct {
	Field     string   `json:"field"`
	Fragments []string `json:"fragments"`
}
