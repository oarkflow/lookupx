package lookupx

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/oarkflow/squealx"
)

// sqlSampleRequest is the shared shape for "connect to a SQL source and
// sample its columns" used by both InferColumns (read-only preview) and
// AutoIndex (preview + immediately create the index from it).
type sqlSampleRequest struct {
	Driver       string        `json:"driver"`
	DSN          string        `json:"dsn"`
	Source       string        `json:"source"` // "sql_query" or "sql_table"
	Query        string        `json:"query,omitempty"`
	Table        string        `json:"table,omitempty"`
	Where        string        `json:"where,omitempty"`
	OrderColumn  string        `json:"order_column,omitempty"`
	IDColumn     string        `json:"id_column"`
	SeqColumn    string        `json:"seq_column,omitempty"`
	SampleSize   int           `json:"sample_size,omitempty"`
	DataDir      string        `json:"-"`
	AllowPrivate bool          `json:"-"`
	WhereFilters []WhereFilter `json:"where_filters,omitempty"`
}

// AutoIndexColumn mirrors one detected column, using the same string kind
// names accepted by reload-sql/reload-table's "columns" list (see
// parseValueKind), so the response can be fed straight back into those
// endpoints to load the full dataset.
type AutoIndexColumn struct {
	Column    string `json:"column"`
	Field     string `json:"field"`
	Kind      string `json:"kind"`
	Layout    string `json:"layout,omitempty"`
	FieldKind string `json:"field_kind"`
}

// connectAndSample opens req's SQL source and infers one AutoColumn per
// result column (excluding IDColumn/SeqColumn). It is the shared plumbing
// behind /v1/infer-columns and /v1/auto-index.
func connectAndSample(ctx context.Context, req sqlSampleRequest) (*squealx.DB, []AutoColumn, error) {
	if req.Driver == "" || req.DSN == "" {
		return nil, nil, errors.New("driver and dsn required")
	}
	sampleSize := req.SampleSize
	if sampleSize <= 0 {
		sampleSize = 200
	}
	if sampleSize > 10000 {
		sampleSize = 10000
	}
	if err := checkDatasourceEgress(req.Driver, req.DSN, req.AllowPrivate); err != nil {
		return nil, nil, err
	}
	if err := validateWhereClause(req.Where); err != nil {
		return nil, nil, err
	}

	dsn, err := secureSQLiteDSN(req.Driver, req.DSN, req.DataDir)
	if err != nil {
		return nil, nil, err
	}
	db, err := squealx.Connect(squealxDriver(req.Driver), dsn, "")
	if err != nil {
		return nil, nil, err
	}

	var sampleQuery string
	var sampleArgs []any
	switch req.Source {
	case "sql_table":
		if strings.TrimSpace(req.Table) == "" {
			db.Close()
			return nil, nil, errors.New("table required")
		}
		order := strings.TrimSpace(req.OrderColumn)
		table, err := quoteSQLIdentifier(req.Driver, req.Table)
		if err != nil {
			db.Close()
			return nil, nil, err
		}
		var b strings.Builder
		b.WriteString("SELECT * FROM ")
		b.WriteString(table)
		whereSQL, whereArgs, err := buildWhereFilters(req.Driver, req.WhereFilters)
		if err != nil {
			db.Close()
			return nil, nil, err
		}
		_ = whereArgs // sample query inlines validated filters via args below
		clauses := []string{}
		if strings.TrimSpace(req.Where) != "" {
			clauses = append(clauses, "("+req.Where+")")
		}
		if whereSQL != "" {
			clauses = append(clauses, whereSQL)
		}
		if len(clauses) > 0 {
			b.WriteString(" WHERE ")
			b.WriteString(strings.Join(clauses, " AND "))
		}
		if order != "" {
			quotedOrder, err := quoteSQLIdentifier(req.Driver, order)
			if err != nil {
				db.Close()
				return nil, nil, err
			}
			b.WriteString(" ORDER BY ")
			b.WriteString(quotedOrder)
			b.WriteString(" ASC")
		}
		b.WriteString(" LIMIT ")
		b.WriteString(strconv.Itoa(sampleSize))
		sampleQuery = b.String()
		sampleArgs = whereArgs
	default:
		if strings.TrimSpace(req.Query) == "" {
			db.Close()
			return nil, nil, errors.New("query required")
		}
		if err := validateSelectSQL(req.Query); err != nil {
			db.Close()
			return nil, nil, err
		}
		sampleQuery = req.Query
	}

	cols, err := InferSQLColumns(ctx, db.DB(), sampleQuery, sampleArgs, req.IDColumn, req.SeqColumn, sampleSize)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return db, cols, nil
}

func autoColumnsWire(cols []AutoColumn) []AutoIndexColumn {
	out := make([]AutoIndexColumn, 0, len(cols))
	for _, c := range cols {
		out = append(out, AutoIndexColumn{
			Column: c.Column, Field: c.Field, Kind: valueKindName(c.Kind),
			Layout: c.Layout, FieldKind: fieldKindName(c.Options),
		})
	}
	return out
}

// InferColumnsResponse is the read-only column-detection preview: it neither
// creates nor mutates any index. The web UI uses this to populate the
// "column mappings" list for reload-sql/reload-table before the user commits
// to loading data, so those requests can never silently ship with an empty
// columns list.
type InferColumnsResponse struct {
	Columns []AutoIndexColumn `json:"columns"`
}

// AutoIndexRequest drives the combined "detect schema from a live SQL source,
// then create the index" flow used by the web UI's index-creation wizard. It
// samples SampleSize rows to infer field kinds via InferSQLColumns, so the
// caller never has to hand-write a Schema or column/kind mappings.
type AutoIndexRequest struct {
	ID string `json:"id"`
	sqlSampleRequest
}

type AutoIndexResponse struct {
	ID      string            `json:"id"`
	Columns []AutoIndexColumn `json:"columns"`
	Fields  map[string]any    `json:"fields"`
}

// schemaFieldsWire renders a compiled schema for the web UI: each field's
// numeric Kind (the wire format Config.Schema itself uses) plus a human
// -readable kind_name so the frontend doesn't need to hardcode the enum.
func schemaFieldsWire(fields map[string]FieldOptions) map[string]any {
	out := make(map[string]any, len(fields))
	for name, o := range fields {
		out[name] = map[string]any{
			"kind": int(o.Kind), "kind_name": fieldKindName(o),
			"indexed": o.Indexed, "lookup": o.Lookup, "term_search": o.TermSearch, "prefix": o.Prefix,
			"sortable": o.Sortable, "facetable": o.Facetable, "lowercase": o.Lowercase,
			"suffix": o.Suffix, "ngram": o.Ngram, "min_gram": o.MinGram, "max_gram": o.MaxGram, "fuzzy": o.Fuzzy, "phrase": o.Phrase, "analyzer": o.Analyzer, "unique": o.Unique, "min_prefix": o.MinPrefix, "max_prefix": o.MaxPrefix,
		}
		if o.TimeFormat != "" {
			out[name].(map[string]any)["time_format"] = o.TimeFormat
		}
	}
	return out
}

func fieldKindName(o FieldOptions) string {
	k := o.Kind
	switch k {
	case FieldText:
		return "text"
	case FieldInt:
		return "int"
	case FieldFloat:
		return "float"
	case FieldBool:
		return "bool"
	case FieldTime:
		if o.TimeFormat != "" {
			return o.TimeFormat
		}
		return "datetimez"
	case FieldVector:
		return "vector"
	default:
		return "keyword"
	}
}

// valueKindName is the reverse of parseValueKind: it picks the canonical
// string for each ValueKind so responses can be fed straight back into
// reload-sql/reload-table's "columns" list.
func valueKindName(k ValueKind) string {
	switch k {
	case ValueText:
		return "text"
	case ValueNumber:
		return "number"
	case ValueTimeUnix:
		return "time"
	case ValueVector:
		return "vector"
	default:
		return "keyword"
	}
}

// buildWhereFilters renders structured filters with quoted identifiers and
// bound parameters. This is the preferred alternative to raw WHERE strings.
func buildWhereFilters(driver string, filters []WhereFilter) (string, []any, error) {
	if len(filters) == 0 {
		return "", nil, nil
	}
	if len(filters) > 64 {
		return "", nil, errors.New("too many where filters")
	}
	placeholder := func(n int) string {
		if strings.EqualFold(driver, "postgres") || strings.EqualFold(driver, "postgresql") || strings.EqualFold(driver, "pgx") {
			return "$" + strconv.Itoa(n)
		}
		return "?"
	}
	clauses := make([]string, 0, len(filters))
	args := []any{}
	for _, filter := range filters {
		col, err := quoteSQLIdentifier(driver, filter.Column)
		if err != nil {
			return "", nil, err
		}
		op := strings.ToLower(strings.TrimSpace(filter.Op))
		if op == "" {
			op = "="
		}
		switch op {
		case "=", "!=", "<>", "<", "<=", ">", ">=", "like":
			args = append(args, filter.Value)
			clauses = append(clauses, col+" "+strings.ToUpper(op)+" "+placeholder(len(args)))
		case "in":
			values, ok := filter.Value.([]any)
			if !ok || len(values) == 0 || len(values) > 1000 {
				return "", nil, errors.New("in filter requires a non-empty array value (max 1000)")
			}
			holders := make([]string, len(values))
			for i, v := range values {
				args = append(args, v)
				holders[i] = placeholder(len(args))
			}
			clauses = append(clauses, col+" IN ("+strings.Join(holders, ",")+")")
		case "is_null":
			clauses = append(clauses, col+" IS NULL")
		case "is_not_null":
			clauses = append(clauses, col+" IS NOT NULL")
		default:
			return "", nil, errors.New("unsupported where filter operator")
		}
	}
	return strings.Join(clauses, " AND "), args, nil
}
