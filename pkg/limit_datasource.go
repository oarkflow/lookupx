package lookupx

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

// BCL datasource kinds for the extended ingestion sources:
//   cdc_sql    SQL change polling (updated_at/id watermark, tombstones)
//   file_drop  directory of JSONL change files
//   s3|gcs|azure  object-storage JSONL/JSON/CSV ingest
//   queue_http NDJSON long-poll queue
//   queue_file append-only file queue
//
// Through the BCL reload path these emit upsert records (deletes are
// skipped: SourceRecord cannot express them). Continuous sync with
// deletes uses ChangeFeed / QueueConsumer directly, or
// `lookupx replicate` for WAL shipping. DSNs/credentials come from the
// environment only (dsn_env / token_env / access_key_env /
// secret_key_env), never inline config values.

type changeDatasource struct {
	id       string
	kind     string
	poller   ChangePoller
	bindings []CSVBinding
	targets  []string
}

func (d *changeDatasource) ID() string   { return d.id }
func (d *changeDatasource) Type() string { return d.kind }
func (d *changeDatasource) Validate() error {
	if d.poller == nil {
		return fmt.Errorf("%s %s: source not configured", d.kind, d.id)
	}
	return nil
}

type extChangeCursor struct {
	changes []Change
	idx     int
	bind    []CSVBinding
	targets []string
	err     error
}

func (c *extChangeCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	for c.idx < len(c.changes) {
		ch := c.changes[c.idx]
		c.idx++
		if ch.Op == ChangeDelete {
			continue // reload path cannot express deletes; see file doc
		}
		dst.Reset()
		dst.ID = ch.ID
		for i, b := range c.bind {
			v, ok := ch.Doc[b.Column]
			if !ok || v == nil {
				continue
			}
			_ = c.targets
			switch val := v.(type) {
			case string:
				if b.Kind == ValueText {
					dst.AddText(b.Field, val, false)
				} else {
					dst.AddKeyword(b.Field, val, false)
				}
			case float64:
				dst.AddNumber(b.Field, val)
			case bool:
				dst.AddKeyword(b.Field, fmt.Sprint(val), false)
			default:
				dst.AddKeyword(b.Field, fmt.Sprint(val), false)
			}
			_ = i
		}
		return true
	}
	return false
}
func (c *extChangeCursor) Err() error   { return c.err }
func (c *extChangeCursor) Close() error { return nil }

func (d *changeDatasource) Open(ctx context.Context) (Cursor, error) {
	changes, _, err := d.poller.Poll(ctx, "", 100000)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", d.kind, d.id, err)
	}
	return &extChangeCursor{changes: changes, bind: d.bindings, targets: d.targets}, nil
}

func envOrConfig(config map[string]any, envKey, plainKey string) string {
	if name := ConfigStringOr(config, envKey, ""); name != "" {
		return os.Getenv(name)
	}
	return ConfigStringOr(config, plainKey, "")
}

func newChangeDatasource(kind string) DatasourceFactory {
	return func(config map[string]any, params map[string]any) (Datasource, error) {
		config = ApplyParams(config, params)
		id, err := ConfigString(config, "id")
		if err != nil {
			return nil, err
		}
		bindings, targets, err := parseCSVBindings(config)
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", kind, id, err)
		}
		allowPrivate := ConfigStringOr(config, "allow_private", "") == "true" ||
			os.Getenv("LOOKUPX_ALLOW_PRIVATE_DATASOURCES") == "1"
		var poller ChangePoller
		switch kind {
		case "cdc_sql":
			dsn := envOrConfig(config, "dsn_env", "")
			if dsn == "" {
				return nil, fmt.Errorf("cdc_sql %s: dsn_env required (DSNs are environment-only)", id)
			}
			poller = &SQLChangeSource{
				Driver:          ConfigStringOr(config, "driver", "postgres"),
				DSN:             dsn,
				Table:           ConfigStringOr(config, "table", ""),
				IDColumn:        ConfigStringOr(config, "id_column", "id"),
				UpdatedAtColumn: ConfigStringOr(config, "updated_at_column", "updated_at"),
				DeletedColumn:   ConfigStringOr(config, "deleted_column", ""),
				AllowPrivate:    allowPrivate,
			}
		case "file_drop":
			dir := ConfigStringOr(config, "dir", "")
			if dir == "" {
				return nil, fmt.Errorf("file_drop %s: dir required", id)
			}
			poller = FileDropSource{Dir: dir}
		case "queue_file":
			path := ConfigStringOr(config, "file", "")
			if path == "" {
				return nil, fmt.Errorf("queue_file %s: file required", id)
			}
			poller = &fileQueuePoller{consumer: &FileQueueConsumer{Path: path, OffsetPath: ConfigStringOr(config, "state_file", path+".offset")}}
		case "queue_http":
			url := ConfigStringOr(config, "url", "")
			if url == "" {
				return nil, fmt.Errorf("queue_http %s: url required", id)
			}
			poller = &httpQueuePoller{consumer: &HTTPQueueConsumer{
				URL: url, Token: envOrConfig(config, "token_env", ""),
				AllowPrivate: allowPrivate,
			}}
		case "s3", "gcs", "azure":
			poller = &objectPoller{kind: kind, config: config, allowPrivate: allowPrivate}
		default:
			return nil, fmt.Errorf("unknown extended datasource kind %q", kind)
		}
		return &changeDatasource{id: id, kind: kind, poller: poller, bindings: bindings, targets: targets}, nil
	}
}

// Queue consumers adapt to ChangePoller: one Consume batch per Poll.
type fileQueuePoller struct{ consumer *FileQueueConsumer }

func (p *fileQueuePoller) Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error) {
	var out []Change
	err := p.consumer.Consume(ctx, func(ch Change) error {
		out = append(out, ch)
		if len(out) >= limit {
			return errStopConsume
		}
		return nil
	})
	if err == errStopConsume {
		err = nil
	}
	return out, watermark, err
}

type httpQueuePoller struct{ consumer *HTTPQueueConsumer }

func (p *httpQueuePoller) Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error) {
	var out []Change
	err := p.consumer.Consume(ctx, func(ch Change) error {
		out = append(out, ch)
		if len(out) >= limit {
			return errStopConsume
		}
		return nil
	})
	if err == errStopConsume {
		err = nil
	}
	return out, watermark, err
}

var errStopConsume = fmt.Errorf("stop consume")

// objectPoller lists + downloads objects once per Poll via IngestObjects
// machinery into an in-memory change list.
type objectPoller struct {
	kind         string
	config       map[string]any
	allowPrivate bool
}

func (p *objectPoller) Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error) {
	cfg := p.config
	bucket := ConfigStringOr(cfg, "bucket", "")
	prefix := ConfigStringOr(cfg, "prefix", "")
	idField := ConfigStringOr(cfg, "id_column", "id")
	var store ObjectStore
	switch p.kind {
	case "s3":
		ak := envOrConfig(cfg, "access_key_env", "")
		sk := envOrConfig(cfg, "secret_key_env", "")
		if ak == "" || sk == "" || bucket == "" {
			return nil, watermark, fmt.Errorf("s3: bucket + access_key_env + secret_key_env required")
		}
		store = &S3Store{
			Endpoint: ConfigStringOr(cfg, "endpoint", ""), Region: ConfigStringOr(cfg, "region", "us-east-1"),
			Bucket: bucket, AccessKey: ak, SecretKey: sk,
			SessionToken: envOrConfig(cfg, "session_token_env", ""), AllowPrivate: p.allowPrivate,
		}
	case "gcs":
		if bucket == "" {
			return nil, watermark, fmt.Errorf("gcs: bucket required")
		}
		store = &GCSStore{Bucket: bucket, Token: envOrConfig(cfg, "token_env", ""), AllowPrivate: p.allowPrivate}
	case "azure":
		sasURL := envOrConfig(cfg, "container_sas_url_env", "")
		if sasURL == "" {
			return nil, watermark, fmt.Errorf("azure: container_sas_url_env required (full container SAS URL, environment-only)")
		}
		store = &AzureBlobStore{ContainerSASURL: sasURL, AllowPrivate: p.allowPrivate}
	}
	// Collect via a throwaway in-memory index is wasteful; instead list
	// and decode objects directly to changes.
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return nil, watermark, err
	}
	var out []Change
	for _, key := range keys {
		if len(out) >= limit {
			break
		}
		body, err := store.Get(ctx, key)
		if err != nil {
			return nil, watermark, err
		}
		data, err := io.ReadAll(io.LimitReader(body, 256<<20))
		body.Close()
		if err != nil {
			return nil, watermark, err
		}
		docs, err := decodeObjectDocs(key, data)
		if err != nil {
			return nil, watermark, err
		}
		for _, doc := range docs {
			id := fmt.Sprint(doc[idField])
			out = append(out, Change{Op: ChangeUpsert, ID: id, Doc: doc})
		}
	}
	return out, watermark, nil
}

func init() {
	for _, kind := range []string{"cdc_sql", "file_drop", "queue_file", "queue_http", "s3", "gcs", "azure"} {
		GlobalRegistry.MustRegister(kind, newChangeDatasource(kind))
	}
}

// decodeObjectDocs decodes JSONL / JSON array / CSV object bodies.
func decodeObjectDocs(key string, data []byte) ([]Document, error) {
	switch {
	case strings.HasSuffix(key, ".csv"):
		r := csv.NewReader(strings.NewReader(string(data)))
		rows, err := r.ReadAll()
		if err != nil || len(rows) == 0 {
			return nil, err
		}
		var out []Document
		for _, row := range rows[1:] {
			doc := Document{}
			for i, h := range rows[0] {
				if i < len(row) {
					doc[h] = row[i]
				}
			}
			out = append(out, doc)
		}
		return out, nil
	case strings.HasSuffix(key, ".json"):
		var arr []Document
		if err := json.Unmarshal(data, &arr); err == nil {
			return arr, nil
		}
		var one Document
		if err := json.Unmarshal(data, &one); err != nil {
			return nil, err
		}
		return []Document{one}, nil
	default: // jsonl / ndjson
		var out []Document
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var doc Document
			if err := json.Unmarshal([]byte(line), &doc); err != nil {
				return nil, err
			}
			out = append(out, doc)
		}
		return out, nil
	}
}
