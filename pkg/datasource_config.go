package lookupx

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// BCL Configuration Types
// ---------------------------------------------------------------------------
//
// These structs define the shape of a lookupx BCL configuration file.
// BCL's native Unmarshal maps blocks to struct fields automatically.
//
// Example BCL:
//
//   datasource "products" {
//     type "sql_table"
//     driver "postgres"
//     dsn env("DATABASE_URL")
//     table "products"
//     columns {
//       column "sku"  field "sku"  kind "keyword"
//     }
//   }
//
//   index "products" {
//     schema "record"
//     datasource "products"
//     bulk {
//       batch_size 65536
//     }
//   }

// LookupXConfig is the root configuration parsed from a BCL file.
type LookupXConfig struct {
	Addr        string          `bcl:"addr"        json:"addr,omitempty"`
	DataDir     string          `bcl:"data_dir"    json:"data_dir,omitempty"`
	BaseDir     string          `bcl:"-"            json:"-"`
	APIKeys     []string        `bcl:"api_keys"    json:"api_keys,omitempty"`
	Datasources []DatasourceDef `bcl:"datasource,block" json:"datasources"`
	Indexes     []IndexDef      `bcl:"index,block"      json:"indexes"`
}

// DatasourceDef represents a single datasource block in the BCL config.
// The block ID is captured from the BCL block syntax: datasource "products" { ... }
type DatasourceDef struct {
	ID             string            `bcl:",id"       json:"id"`
	Kind           string            `bcl:"kind"     json:"kind"`
	Driver         string            `bcl:"driver"   json:"driver,omitempty"`
	DSN            string            `bcl:"dsn"      json:"dsn,omitempty"`
	Table          string            `bcl:"table"    json:"table,omitempty"`
	View           string            `bcl:"view"     json:"view,omitempty"`
	Query          string            `bcl:"query"    json:"query,omitempty"`
	QueryFile      string            `bcl:"query_file" json:"query_file,omitempty"`
	QuerySpec      *SQLQuerySpec     `bcl:"-" json:"query_spec,omitempty"`
	File           string            `bcl:"file"     json:"file,omitempty"`
	URL            string            `bcl:"url"      json:"url,omitempty"`
	Method         string            `bcl:"method"   json:"method,omitempty"`
	Auth           string            `bcl:"auth"     json:"auth,omitempty"`
	IDColumn       string            `bcl:"id_column"  json:"id_column,omitempty"`
	IDField        string            `bcl:"id_field"   json:"id_field,omitempty"`
	SeqColumn      string            `bcl:"seq_column" json:"seq_column,omitempty"`
	OrderColumn    string            `bcl:"order_column" json:"order_column,omitempty"`
	Where          string            `bcl:"where"    json:"where,omitempty"`
	PageSize       int               `bcl:"page_size" json:"page_size,omitempty"`
	PageParam      string            `bcl:"page_param" json:"page_param,omitempty"`
	SizeParam      string            `bcl:"size_param" json:"size_param,omitempty"`
	OffsetParam    string            `bcl:"offset_param" json:"offset_param,omitempty"`
	OffsetBase     int               `bcl:"offset_base" json:"offset_base,omitempty"`
	LimitParam     int               `bcl:"limit_param" json:"limit_param,omitempty"`
	TimeoutSeconds int               `bcl:"timeout_seconds" json:"timeout_seconds,omitempty"`
	Headers        map[string]string `bcl:"headers"  json:"headers,omitempty"`
	Params         map[string]any    `bcl:"params"   json:"params,omitempty"`
	Columns        []ColumnDef       `bcl:"column,block" json:"columns"`
}

// SQLQuerySpec is the explicit source form for a sql_query datasource. Set
// exactly one of String or File; File is relative to the containing BCL file.
type SQLQuerySpec struct {
	File   string `json:"file,omitempty"`
	String string `json:"string,omitempty"`
}

// IndexDef represents an index block in the BCL config.
type IndexDef struct {
	ID              string           `bcl:",id"        json:"id"`
	Schema          string           `bcl:"schema"    json:"schema,omitempty"`
	InitialCapacity int              `bcl:"initial_capacity" json:"initial_capacity,omitempty"`
	Persistent      bool             `bcl:"persistent" json:"persistent,omitempty"`
	StoreSource     bool             `bcl:"store_source" json:"store_source,omitempty"`
	DatasourceID    string           `bcl:"datasource" json:"datasource,omitempty"`
	Bulk            BulkDef          `bcl:"bulk"      json:"bulk"`
	Fields          []SchemaFieldDef `bcl:"schema_field,block" json:"fields,omitempty"`
	LookupRules     []LookupRuleDef  `bcl:"lookup_rule,block" json:"lookup_rules,omitempty"`
}

// LookupRuleDef declares a generic request-parameter-to-filter mapping.
type LookupRuleDef struct {
	Parameter   string `bcl:",id" json:"parameter"`
	TargetField string `bcl:"target_field" json:"field"`
	Operator    string `bcl:"operator" json:"operator"`
	GroupBy     string `bcl:"group_by" json:"group_by,omitempty"`
}

// SchemaFieldDef configures one field in an index schema.
type SchemaFieldDef struct {
	MinPrefix   int    `bcl:"min_prefix" json:"min_prefix,omitempty"`
	MaxPrefix   int    `bcl:"max_prefix" json:"max_prefix,omitempty"`
	Suffix      bool   `bcl:"suffix" json:"suffix,omitempty"`
	Ngram       bool   `bcl:"ngram" json:"ngram,omitempty"`
	MinGram     int    `bcl:"min_gram" json:"min_gram,omitempty"`
	MaxGram     int    `bcl:"max_gram" json:"max_gram,omitempty"`
	Fuzzy       bool   `bcl:"fuzzy" json:"fuzzy,omitempty"`
	Phrase      bool   `bcl:"phrase" json:"phrase,omitempty"`
	Analyzer    string `bcl:"analyzer" json:"analyzer,omitempty"`
	Unique      bool   `bcl:"unique" json:"unique,omitempty"`
	ID          string `bcl:",id" json:"id"`
	Kind        string `bcl:"kind" json:"kind,omitempty"`
	Indexed     bool   `bcl:"indexed" json:"indexed,omitempty"`
	Stored      bool   `bcl:"stored" json:"stored,omitempty"`
	StoredOnly  bool   `bcl:"stored_only" json:"stored_only,omitempty"`
	IndexAlias  string `bcl:"index_alias" json:"index_alias,omitempty"`
	StoredAlias string `bcl:"stored_alias" json:"stored_alias,omitempty"`
	Lookup      bool   `bcl:"lookup" json:"lookup,omitempty"`
	TermSearch  bool   `bcl:"term_search" json:"term_search,omitempty"`
	Lowercase   bool   `bcl:"lowercase" json:"lowercase,omitempty"`
	Prefix      bool   `bcl:"prefix" json:"prefix,omitempty"`
	Sortable    bool   `bcl:"sortable" json:"sortable,omitempty"`
	Facetable   bool   `bcl:"facetable" json:"facetable,omitempty"`
}

// BulkDef holds bulk ingestion parameters for an index.
type BulkDef struct {
	BatchSize         int    `bcl:"batch_size"        json:"batch_size,omitempty"`
	MaxBatchBytes     int64  `bcl:"max_batch_bytes"   json:"max_batch_bytes,omitempty"`
	MaxPartitionBytes int64  `bcl:"max_partition_bytes" json:"max_partition_bytes,omitempty"`
	CheckpointEvery   int    `bcl:"checkpoint_every"  json:"checkpoint_every,omitempty"`
	CheckpointPath    string `bcl:"checkpoint_path"   json:"checkpoint_path,omitempty"`
	Resume            bool   `bcl:"resume"            json:"resume,omitempty"`
	SkipBadRecords    bool   `bcl:"skip_bad_records"  json:"skip_bad_records,omitempty"`
}

// ColumnDef maps a source column/field to an index field.
type ColumnDef struct {
	ID          string `bcl:",id"       json:"id,omitempty"`
	Column      string `bcl:"column"     json:"column,omitempty"`
	TargetField string `bcl:"target_field" json:"target_field,omitempty"`
	Field       string `bcl:"field"      json:"field,omitempty"`
	Kind        string `bcl:"kind"       json:"kind,omitempty"`
	Normalized  bool   `bcl:"normalized" json:"normalized,omitempty"`
	Layout      string `bcl:"layout"     json:"layout,omitempty"`
}

// ToBulkOptions converts BulkDef to the internal BulkOptions.
func (b BulkDef) ToBulkOptions() BulkOptions {
	opt := BulkOptions{
		BatchSize:         b.BatchSize,
		MaxBatchBytes:     b.MaxBatchBytes,
		MaxPartitionBytes: b.MaxPartitionBytes,
		CheckpointEvery:   b.CheckpointEvery,
		Resume:            b.Resume,
		SkipBadRecords:    b.SkipBadRecords,
	}
	if opt.BatchSize <= 0 {
		opt.BatchSize = 65536
	}
	if opt.CheckpointEvery <= 0 {
		opt.CheckpointEvery = opt.BatchSize
	}
	if b.CheckpointPath != "" {
		opt.Checkpoint = FileCheckpoint{Path: b.CheckpointPath}
	}
	return opt
}

// ToConfig converts IndexDef to the internal Config.
func (idx IndexDef) ToConfig() Config {
	schema := resolveSchema(idx.Schema)
	if len(idx.Fields) > 0 {
		schema = Schema{Fields: make(map[string]FieldOptions, len(idx.Fields))}
		for _, field := range idx.Fields {
			kind := FieldKeyword
			if strings.EqualFold(field.Kind, "text") {
				kind = FieldText
			} else if strings.EqualFold(field.Kind, "number") || strings.EqualFold(field.Kind, "numeric") || strings.EqualFold(field.Kind, "float") {
				kind = FieldFloat
			} else if strings.EqualFold(field.Kind, "int") || strings.EqualFold(field.Kind, "integer") {
				kind = FieldInt
			} else if strings.EqualFold(field.Kind, "time") || strings.EqualFold(field.Kind, "date") || strings.EqualFold(field.Kind, "datetime") || strings.EqualFold(field.Kind, "datetimez") {
				kind = FieldTime
			} else if strings.EqualFold(field.Kind, "bool") || strings.EqualFold(field.Kind, "boolean") {
				kind = FieldBool
			} else if strings.EqualFold(field.Kind, "vector") {
				kind = FieldVector
			}
			timeFormat := ""
			if kind == FieldTime {
				switch strings.ToLower(field.Kind) {
				case "date", "datetime", "time", "datetimez":
					timeFormat = strings.ToLower(field.Kind)
				}
			}
			schema.Fields[field.ID] = FieldOptions{Kind: kind, TimeFormat: timeFormat, Indexed: field.Indexed, Stored: field.Stored, StoredOnly: field.StoredOnly, IndexAlias: field.IndexAlias, StoredAlias: field.StoredAlias, Lookup: field.Lookup, TermSearch: field.TermSearch, Lowercase: field.Lowercase, Prefix: field.Prefix, MinPrefix: field.MinPrefix, MaxPrefix: field.MaxPrefix, Suffix: field.Suffix, Ngram: field.Ngram, MinGram: field.MinGram, MaxGram: field.MaxGram, Fuzzy: field.Fuzzy, Phrase: field.Phrase, Analyzer: field.Analyzer, Unique: field.Unique, Sortable: field.Sortable, Facetable: field.Facetable}
		}
	}
	rules := make([]LookupRule, 0, len(idx.LookupRules))
	for _, rule := range idx.LookupRules {
		rules = append(rules, LookupRule{Parameter: rule.Parameter, Field: rule.TargetField, Operator: rule.Operator, GroupBy: rule.GroupBy})
	}
	return Config{
		Schema:          schema,
		LookupRules:     rules,
		DisableSource:   !idx.StoreSource,
		InitialCapacity: idx.InitialCapacity,
	}
}

func resolveSchema(name string) Schema {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "record", "tuple", "lookup", "":
		return TupleLookupSchema()
	default:
		return TupleLookupSchema()
	}
}

// ResolveColumns converts ColumnDef list into SQLColumn list with field name strings.
// The actual FieldID resolution happens later when the index schema is compiled.
func (d *DatasourceDef) ResolveColumns() []SQLColumn {
	out := make([]SQLColumn, 0, len(d.Columns))
	for _, c := range d.Columns {
		col := c.Column
		if col == "" {
			col = c.ID
		}
		if col == "" {
			col = c.Field
		}
		field := c.TargetField
		if field == "" {
			field = c.Field
		}
		if field == "" {
			field = col
		}
		out = append(out, SQLColumn{
			Column:     col,
			FieldName:  field,
			Field:      FieldID(0), // resolved later
			Kind:       parseValueKind(c.Kind),
			Normalized: c.Normalized,
			Layout:     c.Layout,
		})
	}
	return out
}

// ToMap converts a DatasourceDef to a config map suitable for the registry factory.
func (d *DatasourceDef) ToMap() map[string]any {
	m := map[string]any{
		"id":   d.ID,
		"kind": d.Kind,
	}
	if d.Driver != "" {
		m["driver"] = d.Driver
	}
	if d.DSN != "" {
		m["dsn"] = d.DSN
	}
	if d.Table != "" {
		m["table"] = d.Table
	}
	if d.View != "" {
		m["view"] = d.View
	}
	query, queryFile := d.Query, d.QueryFile
	if d.QuerySpec != nil {
		query, queryFile = d.QuerySpec.String, d.QuerySpec.File
	}
	if query != "" {
		m["query"] = query
	}
	if queryFile != "" {
		m["query_file"] = queryFile
	}
	if d.File != "" {
		m["file"] = d.File
	}
	if d.URL != "" {
		m["url"] = d.URL
	}
	if d.Method != "" {
		m["method"] = d.Method
	}
	if d.Auth != "" {
		m["auth"] = d.Auth
	}
	if d.IDColumn != "" {
		m["id_column"] = d.IDColumn
	}
	if d.IDField != "" {
		m["id_field"] = d.IDField
	}
	if d.SeqColumn != "" {
		m["seq_column"] = d.SeqColumn
	}
	if d.OrderColumn != "" {
		m["order_column"] = d.OrderColumn
	}
	if d.Where != "" {
		m["where"] = d.Where
	}
	if d.PageSize > 0 {
		m["page_size"] = d.PageSize
	}
	if d.PageParam != "" {
		m["page_param"] = d.PageParam
	}
	if d.SizeParam != "" {
		m["size_param"] = d.SizeParam
	}
	if d.OffsetParam != "" {
		m["offset_param"] = d.OffsetParam
	}
	if d.OffsetBase != 0 {
		m["offset_base"] = d.OffsetBase
	}
	if len(d.Params) > 0 {
		m["params"] = d.Params
	}
	if d.LimitParam > 0 {
		m["limit_param"] = d.LimitParam
	}
	if d.TimeoutSeconds > 0 {
		m["timeout_seconds"] = d.TimeoutSeconds
	}
	if len(d.Headers) > 0 {
		headers := make(map[string]any, len(d.Headers))
		for k, v := range d.Headers {
			headers[k] = v
		}
		m["headers"] = headers
	}
	if len(d.Columns) > 0 {
		cols := make([]any, 0, len(d.Columns))
		for _, c := range d.Columns {
			cm := map[string]any{}
			column := c.Column
			if column == "" {
				column = c.ID
			}
			if column != "" {
				cm["column"] = column
			}
			field := c.TargetField
			if field == "" {
				field = c.Field
			}
			if field != "" {
				cm["field"] = field
			}
			if c.Kind != "" {
				cm["kind"] = c.Kind
			}
			if c.Normalized {
				cm["normalized"] = true
			}
			if c.Layout != "" {
				cm["layout"] = c.Layout
			}
			cols = append(cols, cm)
		}
		m["columns"] = cols
	}
	return m
}

var knownFieldKinds = map[string]bool{
	"": true, "keyword": true, "string": true, "text": true,
	"number": true, "numeric": true, "float": true, "double": true,
	"int": true, "integer": true, "long": true,
	"time": true, "date": true, "datetime": true, "datetimez": true, "timestamp": true,
	"bool": true, "boolean": true, "vector": true,
}

var knownLookupOperators = map[string]bool{
	"": true, "eq": true, "equal": true, "equals": true, "ne": true, "neq": true, "not_equal": true,
	"exists": true, "missing": true, "not_exists": true, "not_null": true, "is_not_null": true,
	"null": true, "is_null": true, "not_zero": true, "gt": true, "gte": true, "lt": true, "lte": true,
	"between": true, "contains": true, "not_contains": true, "starts_with": true, "ends_with": true,
	"fuzzy": true, "in": true, "not_in": true, "latest_gte": true,
}

// validateLookupXConfig is side-effect free: unknown kinds/schemas, duplicate
// IDs, and out-of-range values are errors instead of silent defaults.
func validateLookupXConfig(cfg *LookupXConfig, registry *DatasourceRegistry) error {
	if cfg == nil {
		return fmt.Errorf("config is nil")
	}
	if registry == nil {
		registry = GlobalRegistry
	}
	if cfg.Addr != "" {
		host, port, err := net.SplitHostPort(cfg.Addr)
		_ = host
		if err != nil {
			return fmt.Errorf("addr %q: %w", cfg.Addr, err)
		}
		if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
			return fmt.Errorf("addr %q: invalid port", cfg.Addr)
		}
	}
	for _, key := range cfg.APIKeys {
		if key != "" && len(key) < 16 {
			return fmt.Errorf("api_keys entries must be at least 16 characters")
		}
	}
	dsIDs := map[string]bool{}
	for _, ds := range cfg.Datasources {
		if ds.ID == "" {
			return fmt.Errorf("datasource id is required")
		}
		if dsIDs[ds.ID] {
			return fmt.Errorf("duplicate datasource id %q", ds.ID)
		}
		dsIDs[ds.ID] = true
		if !registry.Has(ds.Kind) {
			return fmt.Errorf("datasource %q: unknown kind %q (available: %v)", ds.ID, ds.Kind, registry.Types())
		}
		if ds.PageSize < 0 || ds.PageSize > 100000 {
			return fmt.Errorf("datasource %q: page_size out of range", ds.ID)
		}
		if ds.TimeoutSeconds < 0 || ds.TimeoutSeconds > 3600 {
			return fmt.Errorf("datasource %q: timeout_seconds out of range", ds.ID)
		}
		if ds.LimitParam < 0 || ds.LimitParam > 100000 {
			return fmt.Errorf("datasource %q: limit_param out of range", ds.ID)
		}
		if ds.URL != "" {
			u, err := url.Parse(ds.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return fmt.Errorf("datasource %q: url must be http(s) with a host", ds.ID)
			}
		}
		if ds.Method != "" {
			switch strings.ToUpper(ds.Method) {
			case "GET", "POST", "HEAD":
			default:
				return fmt.Errorf("datasource %q: unsupported method %q", ds.ID, ds.Method)
			}
		}
		if ds.Query != "" {
			if err := validateSelectSQL(ds.Query); err != nil {
				return fmt.Errorf("datasource %q: %w", ds.ID, err)
			}
		}
		if err := validateWhereClause(ds.Where); err != nil {
			return fmt.Errorf("datasource %q: %w", ds.ID, err)
		}
		for _, ident := range []string{ds.Table, ds.View, ds.IDColumn, ds.SeqColumn, ds.OrderColumn} {
			if ident != "" {
				if _, err := quoteSQLIdentifier(ds.Driver, ident); err != nil {
					return fmt.Errorf("datasource %q: %w", ds.ID, err)
				}
			}
		}
		for _, col := range ds.Columns {
			if err := validateValueKind(col.Kind); err != nil {
				return fmt.Errorf("datasource %q column %q: %w", ds.ID, col.Column, err)
			}
		}
	}
	idxIDs := map[string]bool{}
	for _, idx := range cfg.Indexes {
		if !ValidIndexID(idx.ID) {
			return fmt.Errorf("invalid index id %q", idx.ID)
		}
		if idxIDs[idx.ID] {
			return fmt.Errorf("duplicate index id %q", idx.ID)
		}
		idxIDs[idx.ID] = true
		switch strings.ToLower(strings.TrimSpace(idx.Schema)) {
		case "", "record", "tuple", "lookup":
		default:
			if len(idx.Fields) == 0 {
				return fmt.Errorf("index %q: unknown schema %q", idx.ID, idx.Schema)
			}
		}
		if idx.InitialCapacity < 0 {
			return fmt.Errorf("index %q: initial_capacity must be >= 0", idx.ID)
		}
		if idx.DatasourceID != "" && !dsIDs[idx.DatasourceID] {
			return fmt.Errorf("index %q references unknown datasource %q", idx.ID, idx.DatasourceID)
		}
		if idx.Bulk.BatchSize < 0 || idx.Bulk.BatchSize > 1000000 || idx.Bulk.CheckpointEvery < 0 {
			return fmt.Errorf("index %q: bulk sizes out of range", idx.ID)
		}
		fieldIDs := map[string]bool{}
		for _, field := range idx.Fields {
			if field.ID == "" {
				return fmt.Errorf("index %q: schema field id is required", idx.ID)
			}
			if fieldIDs[field.ID] {
				return fmt.Errorf("index %q: duplicate schema field %q", idx.ID, field.ID)
			}
			fieldIDs[field.ID] = true
			if !knownFieldKinds[strings.ToLower(strings.TrimSpace(field.Kind))] {
				return fmt.Errorf("index %q field %q: unknown kind %q", idx.ID, field.ID, field.Kind)
			}
		}
		for _, rule := range idx.LookupRules {
			if !knownLookupOperators[strings.ToLower(strings.TrimSpace(rule.Operator))] {
				return fmt.Errorf("index %q lookup rule %q: unknown operator %q", idx.ID, rule.Parameter, rule.Operator)
			}
		}
	}
	return nil
}
