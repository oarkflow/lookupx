package lookupx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// http — REST/HTTP API integration datasource.
// ---------------------------------------------------------------------------

// HTTPDatasource fetches records from an HTTP/JSON API endpoint. It supports
// paginated APIs, custom headers, bearer token auth, and field mapping from
// JSON response objects.
type HTTPDatasource struct {
	id           string
	url          string
	method       string
	headers      map[string]any
	auth         string
	idField      string
	bindings     []HTTPBinding
	pageParam    string
	sizeParam    string
	offsetParam  string
	pageSize     int
	limitParam   int
	offsetBase   int
	allowPrivate bool
	client       *http.Client
	params       map[string]any
}

// HTTPBinding maps a JSON field from the HTTP response to an index field.
type HTTPBinding struct {
	JSONField   string
	TargetField string
	Field       FieldID
	Kind        ValueKind
	Normalized  bool
}

func init() {
	GlobalRegistry.MustRegister("http", newHTTPDatasource)
}

func newHTTPDatasource(config map[string]any, params map[string]any) (Datasource, error) {
	config = ApplyParams(config, params)
	id, err := ConfigString(config, "id")
	if err != nil {
		return nil, err
	}
	url, err := ConfigString(config, "url")
	if err != nil {
		return nil, fmt.Errorf("http %s: %w", id, err)
	}
	method := ConfigStringOr(config, "method", "GET")
	method = strings.ToUpper(method)
	switch method {
	case "GET", "POST", "HEAD":
	default:
		return nil, fmt.Errorf("http %s: unsupported method %q", id, method)
	}
	if u, err := parseHTTPURL(url); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("http %s: url must be http(s) with a host", id)
	}
	idField := ConfigStringOr(config, "id_field", "id")
	auth := ConfigStringOr(config, "auth", "")
	timeoutSec := ConfigIntOr(config, "timeout_seconds", 30)
	if timeoutSec <= 0 {
		timeoutSec = 30
	}
	if timeoutSec > 600 {
		timeoutSec = 600
	}

	bindings, err := parseHTTPBindings(config)
	if err != nil {
		return nil, fmt.Errorf("http %s: %w", id, err)
	}

	headers, _ := ConfigMap(config, "headers")
	for name := range headers {
		if name == "" || strings.ContainsAny(name, "\r\n: \t") {
			return nil, fmt.Errorf("http %s: invalid header name", id)
		}
	}
	pageParam := ConfigStringOr(config, "page_param", "")
	sizeParam := ConfigStringOr(config, "size_param", "")
	offsetParam := ConfigStringOr(config, "offset_param", "")
	pageSize := ConfigIntOr(config, "page_size", 0)
	limitParam := ConfigIntOr(config, "limit_param", 0)
	offsetBase := ConfigIntOr(config, "offset_base", 0)
	allowPrivate, _ := ConfigBool(config, "allow_private")

	return &HTTPDatasource{
		id:        id,
		url:       url,
		method:    method,
		headers:   headers,
		auth:      auth,
		idField:   idField,
		bindings:  bindings,
		pageParam: pageParam, sizeParam: sizeParam, offsetParam: offsetParam,
		pageSize: pageSize, limitParam: limitParam, offsetBase: offsetBase,
		allowPrivate: allowPrivate,
		client: &http.Client{
			Timeout: time.Duration(timeoutSec) * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return errors.New("too many redirects")
				}
				if err := checkEgressHost(req.URL.Hostname(), allowPrivate || AllowPrivateDatasourceTargets()); err != nil {
					return err
				}
				if len(via) > 0 && !strings.EqualFold(req.URL.Host, via[0].URL.Host) {
					// Never leak credentials to a different host.
					req.Header.Del("Authorization")
					req.Header.Del("Cookie")
					for name := range req.Header {
						lower := strings.ToLower(name)
						if strings.Contains(lower, "api-key") || strings.Contains(lower, "token") || strings.Contains(lower, "secret") {
							req.Header.Del(name)
						}
					}
				}
				return nil
			},
		},
		params: params,
	}, nil
}

func (d *HTTPDatasource) ID() string   { return d.id }
func (d *HTTPDatasource) Type() string { return "http" }

func (d *HTTPDatasource) Validate() error {
	if d.url == "" {
		return errors.New("http: url required")
	}
	if u, err := parseHTTPURL(d.url); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("http: url must be http(s) with a host")
	}
	if d.idField == "" {
		return errors.New("http: id_field required")
	}
	return nil
}

func (d *HTTPDatasource) Open(ctx context.Context) (Cursor, error) {
	return &httpCursor{
		datasource: d,
		ctx:        ctx,
		offset:     d.offsetBase,
		seq:        0,
		done:       false,
	}, nil
}

// httpCursor iterates over paginated HTTP responses, decoding JSON objects.
type httpCursor struct {
	seenPages  map[string]bool
	datasource *HTTPDatasource
	ctx        context.Context
	offset     int
	page       int
	current    []map[string]any
	idx        int
	seq        uint64
	err        error
	done       bool
}

func (c *httpCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	for {
		if c.idx < len(c.current) {
			obj := c.current[c.idx]
			c.idx++
			c.seq++
			dst.Reset()
			dst.Seq = c.seq
			if v, ok := obj[c.datasource.idField]; ok {
				dst.ID = fmt.Sprint(v)
			}
			for _, b := range c.datasource.bindings {
				v, ok := obj[b.JSONField]
				if !ok || v == nil {
					continue
				}
				switch b.Kind {
				case ValueKeyword:
					dst.AddKeyword(b.Field, fmt.Sprint(v), b.Normalized)
				case ValueText:
					dst.AddText(b.Field, fmt.Sprint(v), b.Normalized)
				case ValueNumber:
					switch x := v.(type) {
					case float64:
						dst.AddNumber(b.Field, x)
					case json.Number:
						if f, err := x.Float64(); err == nil {
							dst.AddNumber(b.Field, f)
						}
					case int:
						dst.AddNumber(b.Field, float64(x))
					case string:
						if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
							dst.AddNumber(b.Field, f)
						}
					}
				case ValueTimeUnix:
					switch x := v.(type) {
					case float64:
						dst.AddUnixTime(b.Field, int64(x))
					case string:
						if t, err := time.Parse(time.RFC3339, x); err == nil {
							dst.AddUnixTime(b.Field, t.Unix())
						} else if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
							dst.AddUnixTime(b.Field, n)
						}
					}
				}
			}
			return true
		}

		if c.done {
			return false
		}

		records, err := c.fetchPage()
		if err != nil {
			c.err = err
			return false
		}
		if len(records) == 0 {
			c.done = true
			return false
		}
		if c.page > 10000 {
			c.err = errors.New("http: pagination exceeds 10000 pages")
			return false
		}
		// Loop detection: identical page signature twice means the API is
		// ignoring pagination parameters.
		sigBytes, _ := json.Marshal(records)
		sum := sha256.Sum256(sigBytes)
		sig := hex.EncodeToString(sum[:])
		if c.seenPages == nil {
			c.seenPages = map[string]bool{}
		}
		if c.seenPages[sig] {
			c.done = true
			return false
		}
		c.seenPages[sig] = true
		c.current = records
		c.idx = 0
		c.page++
	}
}

func (c *httpCursor) fetchPage() ([]map[string]any, error) {
	ds := c.datasource
	u, err := url.Parse(ds.url)
	if err != nil {
		return nil, fmt.Errorf("http %s: invalid url", ds.id)
	}
	if err := checkEgressHost(u.Hostname(), ds.allowPrivate || AllowPrivateDatasourceTargets()); err != nil {
		return nil, err
	}
	q := u.Query()
	if ds.pageParam != "" {
		q.Set(ds.pageParam, strconv.Itoa(c.page+ds.offsetBase))
	}
	if ds.offsetParam != "" {
		size := ds.pageSize
		if size <= 0 {
			size = ds.limitParam
		}
		if size <= 0 {
			size = 100
		}
		q.Set(ds.offsetParam, strconv.Itoa(ds.offsetBase+c.page*size))
	}
	if ds.sizeParam != "" && ds.pageSize > 0 {
		q.Set(ds.sizeParam, strconv.Itoa(ds.pageSize))
	} else if ds.limitParam > 0 {
		q.Set("limit", strconv.Itoa(ds.limitParam))
	}
	u.RawQuery = q.Encode()

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(200<<uint(attempt-1)) * time.Millisecond
			select {
			case <-c.ctx.Done():
				return nil, c.ctx.Err()
			case <-time.After(backoff):
			}
		}
		req, err := http.NewRequestWithContext(c.ctx, ds.method, u.String(), nil)
		if err != nil {
			return nil, fmt.Errorf("http %s: build request: %w", ds.id, err)
		}
		for k, v := range ds.headers {
			value := fmt.Sprint(v)
			if strings.ContainsAny(value, "\r\n") {
				return nil, fmt.Errorf("http %s: invalid header value", ds.id)
			}
			req.Header.Set(k, value)
		}
		if ds.auth != "" {
			if !strings.HasPrefix(strings.ToLower(ds.auth), "bearer ") {
				req.Header.Set("Authorization", "Bearer "+ds.auth)
			} else {
				req.Header.Set("Authorization", ds.auth)
			}
		}
		resp, err := ds.client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("http %s: request: %w", ds.id, err)
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, (32<<20)+1))
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("http %s: read body: %w", ds.id, err)
			continue
		}
		if len(body) > 32<<20 {
			return nil, fmt.Errorf("http %s: response exceeds 32 MiB limit", ds.id)
		}
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("http %s: status %d", ds.id, resp.StatusCode)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("http %s: status %d: %s", ds.id, resp.StatusCode, redactSecrets(string(body[:min(len(body), 2048)])))
		}
		var raw any
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.UseNumber()
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("http %s: decode: %w", ds.id, err)
		}
		switch v := raw.(type) {
		case []any:
			return coerceMapList(v)
		case map[string]any:
			for _, key := range []string{"data", "results", "items", "records"} {
				if inner, ok := v[key]; ok {
					if list, ok := inner.([]any); ok {
						return coerceMapList(list)
					}
				}
			}
			return nil, fmt.Errorf("http %s: response is not an array or wrapped array", ds.id)
		default:
			return nil, fmt.Errorf("http %s: unexpected response type %T", ds.id, raw)
		}
	}
	return nil, lastErr
}

func (c *httpCursor) Err() error   { return c.err }
func (c *httpCursor) Close() error { return nil }

func coerceMapList(list []any) ([]map[string]any, error) {
	out := make([]map[string]any, 0, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("response[%d] is not an object, got %T", i, item)
		}
		out = append(out, m)
	}
	return out, nil
}

// parseHTTPBindings parses the "columns" list from BCL config into HTTPBinding values.
func parseHTTPBindings(config map[string]any) ([]HTTPBinding, error) {
	list, err := ConfigList(config, "columns")
	if err != nil {
		return nil, err
	}
	if list == nil {
		return nil, nil
	}
	out := make([]HTTPBinding, 0, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("columns[%d] must be an object, got %T", i, item)
		}
		jsonField := ConfigStringOr(m, "column", "")
		target := ConfigStringOr(m, "target_field", ConfigStringOr(m, "field", ""))
		if jsonField == "" {
			jsonField = target
		}
		if target == "" {
			target = jsonField
		}
		if jsonField == "" {
			return nil, fmt.Errorf("columns[%d]: column or field required", i)
		}
		kind := ConfigStringOr(m, "kind", "keyword")
		normalized, _ := ConfigBool(m, "normalized")
		if err := validateValueKind(kind); err != nil {
			return nil, fmt.Errorf("columns[%d]: %w", i, err)
		}
		out = append(out, HTTPBinding{
			JSONField: jsonField, TargetField: target,
			Field:      InvalidFieldID,
			Kind:       parseValueKind(kind),
			Normalized: normalized,
		})
	}
	return out, nil
}

func parseHTTPURL(raw string) (*url.URL, error) { return url.Parse(raw) }
