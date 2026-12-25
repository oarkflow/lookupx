package lookupx

// Ingestion beyond reload-oriented datasources: CDC polling, file-drop
// change files, queue consumers, and object-storage ingest.
//
// Delivery semantics (exactly-once statement): every source here is
// at-least-once. Exactly-once *effect* is achieved by (a) idempotent
// apply — upsert/delete by document ID, replaying a change is a no-op
// on final state — and (b) persisting the watermark/offset/processed
// set only after the batch has been applied to the index. A crash
// between apply and watermark save replays the batch; it never loses
// it and never double-applies observably. There is no distributed
// transaction with the source; sources that mutate rows in place
// without bumping updated_at, or hard-delete without a tombstone
// column, cannot be captured by polling — use file-drop/queue CDC
// from the source system for those.

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ChangeOp is the kind of a Change.
type ChangeOp string

const (
	ChangeUpsert ChangeOp = "upsert"
	ChangeDelete ChangeOp = "delete"
)

// Change is one CDC/queue mutation. Doc is required for upserts.
type Change struct {
	Op  ChangeOp `json:"op"`
	ID  string   `json:"id"`
	Doc Document `json:"doc,omitempty"`
}

// ApplyChanges applies changes idempotently by document ID.
func ApplyChanges(ix *Index, changes []Change) (int, error) {
	applied := 0
	for _, ch := range changes {
		if ch.ID == "" {
			return applied, errors.New("change with empty id")
		}
		var err error
		switch ch.Op {
		case ChangeUpsert, "":
			if ch.Doc == nil {
				return applied, fmt.Errorf("upsert %q without doc", ch.ID)
			}
			err = ix.Upsert(ch.ID, ch.Doc)
		case ChangeDelete:
			err = ix.Delete(ch.ID)
		default:
			return applied, fmt.Errorf("unknown change op %q", ch.Op)
		}
		if err != nil {
			return applied, err
		}
		applied++
	}
	return applied, nil
}

// WatermarkStore persists a source position. Save must be durable
// enough for the caller's crash model; the file implementation fsyncs.
type WatermarkStore interface {
	Load() (string, error)
	Save(string) error
}

// FileWatermarkStore stores the watermark in a 0600 file via
// write-temp-then-rename.
type FileWatermarkStore struct{ Path string }

func (s FileWatermarkStore) Load() (string, error) {
	b, err := os.ReadFile(s.Path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	return strings.TrimSpace(string(b)), err
}

func (s FileWatermarkStore) Save(wm string) error {
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o700); err != nil {
		return err
	}
	tmp := s.Path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(wm); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, s.Path)
}

// ChangeSource polls changes after a watermark. It returns the batch
// and the watermark to persist *after* the batch is applied.
type ChangePoller interface {
	Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error)
}

// ChangeFeed drives a ChangePoller into an Index.
type ChangeFeed struct {
	Index     *Index
	Source    ChangePoller
	Store     WatermarkStore
	BatchSize int
	Interval  time.Duration
}

// PollOnce polls one batch, applies it, then persists the watermark.
// On apply error the watermark is not advanced (batch replays).
func (f *ChangeFeed) PollOnce(ctx context.Context) (int, error) {
	limit := f.BatchSize
	if limit <= 0 {
		limit = 500
	}
	wm, err := f.Store.Load()
	if err != nil {
		return 0, err
	}
	changes, next, err := f.Source.Poll(ctx, wm, limit)
	if err != nil {
		return 0, err
	}
	applied, err := ApplyChanges(f.Index, changes)
	if err != nil {
		return applied, err
	}
	if next != wm {
		if err := f.Store.Save(next); err != nil {
			return applied, err
		}
	}
	return applied, nil
}

// Run polls until ctx is cancelled. Empty polls wait Interval;
// full batches poll again immediately.
func (f *ChangeFeed) Run(ctx context.Context) error {
	interval := f.Interval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	for {
		n, err := f.PollOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if n == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
		}
	}
}

// --- SQL polling CDC -------------------------------------------------

// SQLChangeSource polls a table ordered by (updated_at, id). Rows with
// a truthy DeletedColumn become tombstone deletes. The watermark is
// "updated_at\x1fid" so rows sharing a timestamp are not skipped.
// Requires the source to bump UpdatedAtColumn on every mutation and
// to soft-delete (or write tombstone rows) for deletes to be seen.
type SQLChangeSource struct {
	Driver          string // postgres|mysql|sqlite (squealx drivers)
	DSN             string
	Table           string
	IDColumn        string
	UpdatedAtColumn string
	DeletedColumn   string // optional
	Columns         []string
	AllowPrivate    bool

	mu sync.Mutex
	db *sql.DB
}

func (s *SQLChangeSource) placeholder(n int) string {
	switch strings.ToLower(s.Driver) {
	case "postgres", "postgresql", "pgx":
		return "$" + strconv.Itoa(n)
	default:
		return "?"
	}
}

func (s *SQLChangeSource) connect(ctx context.Context) (*sql.DB, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		return s.db, nil
	}
	if s.AllowPrivate {
		// connectSQLDatasource applies the egress guard from env only;
		// an explicit per-source allow is honored by checking here and
		// is the caller's responsibility to scope.
	} else if err := checkDatasourceEgress(s.Driver, s.DSN, false); err != nil {
		return nil, err
	}
	db, err := connectSQLDatasource(ctx, s.Driver, s.DSN)
	if err != nil {
		return nil, err
	}
	s.db = db.DB()
	return s.db, nil
}

// Close releases the pooled connection.
func (s *SQLChangeSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

func (s *SQLChangeSource) Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error) {
	if limit <= 0 {
		limit = 500
	}
	cols := s.Columns
	if len(cols) == 0 {
		cols = []string{s.IDColumn, s.UpdatedAtColumn}
		if s.DeletedColumn != "" {
			cols = append(cols, s.DeletedColumn)
		}
	}
	quoted := make([]string, len(cols))
	for i, c := range cols {
		q, err := quoteSQLIdentifier(s.Driver, c)
		if err != nil {
			return nil, watermark, err
		}
		quoted[i] = q
	}
	table, err := quoteSQLIdentifier(s.Driver, s.Table)
	if err != nil {
		return nil, watermark, err
	}
	idCol, err := quoteSQLIdentifier(s.Driver, s.IDColumn)
	if err != nil {
		return nil, watermark, err
	}
	updCol, err := quoteSQLIdentifier(s.Driver, s.UpdatedAtColumn)
	if err != nil {
		return nil, watermark, err
	}
	lastUpd, lastID := "", ""
	if watermark != "" {
		parts := strings.SplitN(watermark, "\x1f", 2)
		lastUpd = parts[0]
		if len(parts) == 2 {
			lastID = parts[1]
		}
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE (%s > %s OR (%s = %s AND %s > %s)) ORDER BY %s, %s LIMIT %s",
		strings.Join(quoted, ", "), table,
		updCol, s.placeholder(1), updCol, s.placeholder(2), idCol, s.placeholder(3),
		updCol, idCol, s.placeholder(4))
	db, err := s.connect(ctx)
	if err != nil {
		return nil, watermark, err
	}
	rows, err := db.QueryContext(ctx, query, lastUpd, lastUpd, lastID, limit)
	if err != nil {
		return nil, watermark, err
	}
	defer rows.Close()
	var changes []Change
	next := watermark
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, watermark, err
		}
		doc := Document{}
		var id, upd string
		deleted := false
		for i, c := range cols {
			v := normalizeSQLValue(vals[i])
			doc[c] = v
			switch c {
			case s.IDColumn:
				id = fmt.Sprint(v)
			case s.UpdatedAtColumn:
				upd = fmt.Sprint(v)
			case s.DeletedColumn:
				deleted = truthyValue(v)
			}
		}
		if id == "" {
			return nil, watermark, errors.New("cdc row with empty id")
		}
		if deleted {
			changes = append(changes, Change{Op: ChangeDelete, ID: id})
		} else {
			changes = append(changes, Change{Op: ChangeUpsert, ID: id, Doc: doc})
		}
		next = upd + "\x1f" + id
	}
	return changes, next, rows.Err()
}

func normalizeSQLValue(v any) any {
	switch t := v.(type) {
	case []byte:
		return string(t)
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano)
	default:
		return v
	}
}

func truthyValue(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case int64:
		return t != 0
	case float64:
		return t != 0
	case string:
		return t == "1" || strings.EqualFold(t, "true") || strings.EqualFold(t, "t")
	default:
		return v != nil
	}
}

// --- File-drop CDC ---------------------------------------------------

// FileDropSource watches a directory for *.jsonl change files. Each
// line is {"op":"upsert","id":"1","doc":{...}}, {"op":"delete","id":"1"},
// or a bare document with an "id" field ("_deleted":true deletes).
// Processed files are tracked by name+SHA-256 inside the watermark, so
// a re-dropped identical file is skipped and a changed file replays
// (idempotent apply makes replay safe).
type FileDropSource struct{ Dir string }

func (s FileDropSource) Poll(ctx context.Context, watermark string, limit int) ([]Change, string, error) {
	processed := map[string]string{}
	if watermark != "" {
		_ = json.Unmarshal([]byte(watermark), &processed)
	}
	entries, err := os.ReadDir(s.Dir)
	if err != nil {
		return nil, watermark, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".jsonl") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	var changes []Change
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, watermark, err
		}
		data, err := os.ReadFile(filepath.Join(s.Dir, name))
		if err != nil {
			return nil, watermark, err
		}
		sum := sha256.Sum256(data)
		digest := hex.EncodeToString(sum[:])
		if processed[name] == digest {
			continue
		}
		fileChanges, err := parseChangeLines(data)
		if err != nil {
			return nil, watermark, fmt.Errorf("%s: %w", name, err)
		}
		changes = append(changes, fileChanges...)
		processed[name] = digest
		if limit > 0 && len(changes) >= limit {
			break
		}
	}
	next, _ := json.Marshal(processed)
	return changes, string(next), nil
}

func parseChangeLines(data []byte) ([]Change, error) {
	var out []Change
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		ch, err := parseChangeLine([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		out = append(out, ch)
	}
	return out, sc.Err()
}

func parseChangeLine(line []byte) (Change, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(line, &raw); err != nil {
		return Change{}, err
	}
	if _, hasOp := raw["op"]; hasOp {
		var ch Change
		if err := json.Unmarshal(line, &ch); err != nil {
			return Change{}, err
		}
		return ch, nil
	}
	var doc Document
	if err := json.Unmarshal(line, &doc); err != nil {
		return Change{}, err
	}
	idRaw, ok := doc["id"]
	if !ok {
		return Change{}, errors.New("document without id field")
	}
	id := fmt.Sprint(idRaw)
	if truthyValue(doc["_deleted"]) {
		return Change{Op: ChangeDelete, ID: id}, nil
	}
	return Change{Op: ChangeUpsert, ID: id, Doc: doc}, nil
}

// --- Queue ingestion -------------------------------------------------

// QueueConsumer delivers changes to a handler. Implementations are
// at-least-once; the handler must apply idempotently (ApplyChanges
// does). No Kafka/NATS client is bundled (zero new dependencies):
// bridge brokers to the HTTP NDJSON endpoint or the file queue, or
// implement this interface with your broker client.
type QueueConsumer interface {
	Consume(ctx context.Context, handler func(Change) error) error
}

// HTTPQueueConsumer reads an NDJSON change stream (long-poll: the
// server may hold the response open and flush lines as they arrive).
type HTTPQueueConsumer struct {
	URL          string
	Token        string
	AllowPrivate bool
	Client       *http.Client
}

func (c HTTPQueueConsumer) Consume(ctx context.Context, handler func(Change) error) error {
	u, err := url.Parse(c.URL)
	if err != nil {
		return err
	}
	if err := checkEgressHost(u.Hostname(), c.AllowPrivate); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/x-ndjson")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	client := c.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("queue stream: %s", resp.Status)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		ch, err := parseChangeLine([]byte(line))
		if err != nil {
			return err
		}
		if err := handler(ch); err != nil {
			return err
		}
	}
	return sc.Err()
}

// FileQueueConsumer tails an append-only NDJSON log, checkpointing
// the byte offset after each successfully handled change.
type FileQueueConsumer struct {
	Path       string
	OffsetPath string
}

// AppendFileQueue appends changes to a file queue (producer helper).
func AppendFileQueue(path string, changes []Change) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, ch := range changes {
		if err := enc.Encode(ch); err != nil {
			return err
		}
	}
	return f.Sync()
}

func (c FileQueueConsumer) Consume(ctx context.Context, handler func(Change) error) error {
	store := FileWatermarkStore{Path: c.OffsetPath}
	wm, err := store.Load()
	if err != nil {
		return err
	}
	var offset int64
	if wm != "" {
		offset, _ = strconv.ParseInt(wm, 10, 64)
	}
	f, err := os.Open(c.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	rd := bufio.NewReader(f)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, err := rd.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				ch, perr := parseChangeLine([]byte(trimmed))
				if perr != nil {
					return perr
				}
				if herr := handler(ch); herr != nil {
					return herr
				}
			}
			offset += int64(len(line))
			if serr := store.Save(strconv.FormatInt(offset, 10)); serr != nil {
				return serr
			}
		}
		if err == io.EOF {
			return nil // partial final line: producer hasn't finished; retry next Consume
		}
		if err != nil {
			return err
		}
	}
}

// --- Object storage --------------------------------------------------

// ObjectStore lists and reads objects (S3/GCS/Azure implementations
// below, stdlib HTTP only).
type ObjectStore interface {
	List(ctx context.Context, prefix string) ([]string, error)
	Get(ctx context.Context, key string) (io.ReadCloser, error)
}

func egressCheckedClient(allowPrivate bool, client *http.Client, rawURL string) (*http.Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if err := checkEgressHost(u.Hostname(), allowPrivate); err != nil {
		return nil, err
	}
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return client, nil
}

// S3Store is an S3-compatible store (AWS S3, MinIO, R2, ...) using
// SigV4 signing. PathStyle selects endpoint/bucket/key addressing.
type S3Store struct {
	Endpoint     string // e.g. https://s3.us-east-1.amazonaws.com
	Region       string
	Bucket       string
	AccessKey    string
	SecretKey    string
	SessionToken string
	PathStyle    bool
	AllowPrivate bool
	Client       *http.Client
}

func (s S3Store) objectURL(key string) string {
	ep := strings.TrimSuffix(s.Endpoint, "/")
	if s.PathStyle {
		return ep + "/" + s.Bucket + "/" + escapeKey(key)
	}
	u, _ := url.Parse(ep)
	return u.Scheme + "://" + s.Bucket + "." + u.Host + "/" + escapeKey(key)
}

func escapeKey(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// SignS3Request applies AWS Signature Version 4 to req. payloadHash
// is the hex SHA-256 of the body (empty-body hash for GET).
func SignS3Request(req *http.Request, accessKey, secretKey, sessionToken, region, service, payloadHash string, now time.Time) {
	now = now.UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", sessionToken)
	}
	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	if sessionToken != "" {
		signedHeaders = append(signedHeaders, "x-amz-security-token")
	}
	sort.Strings(signedHeaders)
	var canonHeaders strings.Builder
	for _, h := range signedHeaders {
		v := req.Host
		if h != "host" {
			v = req.Header.Get(h)
		}
		canonHeaders.WriteString(h + ":" + strings.TrimSpace(v) + "\n")
	}
	canonURI := req.URL.EscapedPath()
	if canonURI == "" {
		canonURI = "/"
	}
	canonQuery := req.URL.Query().Encode()
	canonical := strings.Join([]string{
		req.Method, canonURI, canonQuery, canonHeaders.String(),
		strings.Join(signedHeaders, ";"), payloadHash,
	}, "\n")
	scope := fmt.Sprintf("%s/%s/%s/aws4_request", date, region, service)
	canonHash := sha256.Sum256([]byte(canonical))
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(canonHash[:])
	kDate := hmacSHA256([]byte("AWS4"+secretKey), date)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, strings.Join(signedHeaders, ";"), signature))
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func (s S3Store) do(ctx context.Context, rawURL string) (*http.Response, error) {
	client, err := egressCheckedClient(s.AllowPrivate, s.Client, rawURL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	SignS3Request(req, s.AccessKey, s.SecretKey, s.SessionToken, s.Region, "s3", emptyPayloadHash, time.Now())
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, fmt.Errorf("s3 GET %s: %s: %s", rawURL, resp.Status, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

func (s S3Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	token := ""
	for {
		ep := strings.TrimSuffix(s.Endpoint, "/")
		base := ep + "/" + s.Bucket
		if !s.PathStyle {
			u, _ := url.Parse(ep)
			base = u.Scheme + "://" + s.Bucket + "." + u.Host
		}
		q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
		if token != "" {
			q.Set("continuation-token", token)
		}
		resp, err := s.do(ctx, base+"?"+q.Encode())
		if err != nil {
			return nil, err
		}
		var result struct {
			Contents []struct {
				Key string `xml:"Key"`
			} `xml:"Contents"`
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
		}
		err = xml.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		for _, c := range result.Contents {
			keys = append(keys, c.Key)
		}
		if !result.IsTruncated || result.NextContinuationToken == "" {
			return keys, nil
		}
		token = result.NextContinuationToken
	}
}

func (s S3Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	resp, err := s.do(ctx, s.objectURL(key))
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// GCSStore reads Google Cloud Storage via the JSON API. Token is an
// OAuth2 access token (obtain via your service-account flow); public
// buckets need none. BaseURL is overridable for tests/emulators.
type GCSStore struct {
	Bucket       string
	Token        string
	BaseURL      string // default https://storage.googleapis.com/storage/v1
	AllowPrivate bool
	Client       *http.Client
}

func (s GCSStore) base() string {
	if s.BaseURL != "" {
		return strings.TrimSuffix(s.BaseURL, "/")
	}
	return "https://storage.googleapis.com/storage/v1"
}

func (s GCSStore) do(ctx context.Context, rawURL string) (*http.Response, error) {
	client, err := egressCheckedClient(s.AllowPrivate, s.Client, rawURL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if s.Token != "" {
		req.Header.Set("Authorization", "Bearer "+s.Token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, fmt.Errorf("gcs GET: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

func (s GCSStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	pageToken := ""
	for {
		q := url.Values{"prefix": {prefix}}
		if pageToken != "" {
			q.Set("pageToken", pageToken)
		}
		resp, err := s.do(ctx, s.base()+"/b/"+url.PathEscape(s.Bucket)+"/o?"+q.Encode())
		if err != nil {
			return nil, err
		}
		var result struct {
			Items []struct {
				Name string `json:"name"`
			} `json:"items"`
			NextPageToken string `json:"nextPageToken"`
		}
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		for _, it := range result.Items {
			keys = append(keys, it.Name)
		}
		if result.NextPageToken == "" {
			return keys, nil
		}
		pageToken = result.NextPageToken
	}
}

func (s GCSStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	resp, err := s.do(ctx, s.base()+"/b/"+url.PathEscape(s.Bucket)+"/o/"+url.PathEscape(key)+"?alt=media")
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// AzureBlobStore reads a container via a SAS URL:
// https://account.blob.core.windows.net/container?sv=...&sig=...
type AzureBlobStore struct {
	ContainerSASURL string
	AllowPrivate    bool
	Client          *http.Client
}

func (s AzureBlobStore) do(ctx context.Context, rawURL string) (*http.Response, error) {
	client, err := egressCheckedClient(s.AllowPrivate, s.Client, rawURL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("x-ms-version", "2021-06-08")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, fmt.Errorf("azure GET: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

func (s AzureBlobStore) withSAS(extra url.Values) (string, error) {
	u, err := url.Parse(s.ContainerSASURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for k, vs := range extra {
		for _, v := range vs {
			q.Set(k, v)
		}
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (s AzureBlobStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	marker := ""
	for {
		extra := url.Values{"resttype": {"container"}, "comp": {"list"}, "prefix": {prefix}}
		if marker != "" {
			extra.Set("marker", marker)
		}
		rawURL, err := s.withSAS(extra)
		if err != nil {
			return nil, err
		}
		resp, err := s.do(ctx, rawURL)
		if err != nil {
			return nil, err
		}
		var result struct {
			Blobs struct {
				Blob []struct {
					Name string `xml:"Name"`
				} `xml:"Blob"`
			} `xml:"Blobs"`
			NextMarker string `xml:"NextMarker"`
		}
		err = xml.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		for _, b := range result.Blobs.Blob {
			keys = append(keys, b.Name)
		}
		if result.NextMarker == "" {
			return keys, nil
		}
		marker = result.NextMarker
	}
}

func (s AzureBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	u, err := url.Parse(s.ContainerSASURL)
	if err != nil {
		return nil, err
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/" + escapeKey(key)
	resp, err := s.do(ctx, u.String())
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// IngestObjects lists objects under prefix and upserts JSONL/CSV
// rows. Format "auto" picks by extension (.jsonl/.ndjson/.json/.csv);
// idField names the document ID field (default "id").
func IngestObjects(ctx context.Context, ix *Index, store ObjectStore, prefix, format, idField string) (int, error) {
	if idField == "" {
		idField = "id"
	}
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, key := range keys {
		f := format
		if f == "" || f == "auto" {
			switch {
			case strings.HasSuffix(key, ".csv"):
				f = "csv"
			case strings.HasSuffix(key, ".jsonl"), strings.HasSuffix(key, ".ndjson"), strings.HasSuffix(key, ".json"):
				f = "jsonl"
			default:
				continue
			}
		}
		body, err := store.Get(ctx, key)
		if err != nil {
			return total, err
		}
		n, err := ingestObjectBody(ix, body, f, idField)
		body.Close()
		if err != nil {
			return total, fmt.Errorf("%s: %w", key, err)
		}
		total += n
	}
	return total, nil
}

func ingestObjectBody(ix *Index, body io.Reader, format, idField string) (int, error) {
	switch format {
	case "jsonl":
		data, err := io.ReadAll(io.LimitReader(body, 256<<20))
		if err != nil {
			return 0, err
		}
		// Accept a JSON array as well as JSONL.
		trimmed := strings.TrimSpace(string(data))
		var docs []Document
		if strings.HasPrefix(trimmed, "[") {
			if err := json.Unmarshal(data, &docs); err != nil {
				return 0, err
			}
		} else {
			for _, line := range strings.Split(trimmed, "\n") {
				if strings.TrimSpace(line) == "" {
					continue
				}
				var doc Document
				if err := json.Unmarshal([]byte(line), &doc); err != nil {
					return 0, err
				}
				docs = append(docs, doc)
			}
		}
		n := 0
		for _, doc := range docs {
			id, ok := doc[idField]
			if !ok {
				return n, fmt.Errorf("row without %q field", idField)
			}
			if err := ix.Upsert(fmt.Sprint(id), doc); err != nil {
				return n, err
			}
			n++
		}
		return n, nil
	case "csv":
		rd := csv.NewReader(body)
		header, err := rd.Read()
		if err != nil {
			return 0, err
		}
		n := 0
		for {
			row, err := rd.Read()
			if err == io.EOF {
				return n, nil
			}
			if err != nil {
				return n, err
			}
			doc := Document{}
			for i, h := range header {
				if i < len(row) {
					doc[h] = row[i]
				}
			}
			id, ok := doc[idField]
			if !ok {
				return n, fmt.Errorf("row without %q field", idField)
			}
			if err := ix.Upsert(fmt.Sprint(id), doc); err != nil {
				return n, err
			}
			n++
		}
	default:
		return 0, fmt.Errorf("unsupported object format %q", format)
	}
}
