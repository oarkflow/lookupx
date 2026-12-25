package lookupx

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/oarkflow/fh/mw/apikey"
)

func fixTestIndex(t *testing.T, mgr *MultiIndexManager, id string) {
	t.Helper()
	_, err := mgr.Register(IndexDefinition{ID: id, Config: Config{Schema: Schema{Fields: map[string]FieldOptions{
		"name":  {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true, Lookup: true},
		"title": {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
}

// fixDo serves the MultiServer on a real loopback listener so peer-IP
// transport checks see 127.0.0.1.
func fixDo(t *testing.T, server *MultiServer, method, path, body string, headers map[string]string) (int, string, http.Header) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = NewFHApp(server).Serve(ln) }()
	baseAny := "http://" + ln.Addr().String()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, baseAny+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw), resp.Header
}

func TestHTTPFixIndexIDRegex(t *testing.T) {
	for _, id := range []string{"a", "products", "a-b_c9", strings.Repeat("a", 64)} {
		if !ValidIndexID(id) {
			t.Fatalf("valid id rejected: %q", id)
		}
	}
	for _, id := range []string{"", "../foo", "a/b", "a.b", "-abc", "_abc", "Abc", strings.Repeat("a", 65), "a b"} {
		if ValidIndexID(id) {
			t.Fatalf("invalid id accepted: %q", id)
		}
	}
	mgr := NewMultiIndexManager()
	if _, err := mgr.Register(IndexDefinition{ID: "../escape", Config: Config{Schema: TupleLookupSchema()}}); err == nil {
		t.Fatal("Register accepted path traversal id")
	}
}

func TestHTTPFixSSRFGuard(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "10.0.0.5", "192.168.1.1", "172.16.0.1", "169.254.169.254", "localhost", "foo.local", "svc.internal", "::1"} {
		if err := checkEgressHost(host, false); err == nil {
			t.Fatalf("private host allowed: %s", host)
		}
		if err := checkEgressHost(host, true); err != nil {
			t.Fatalf("allow-private rejected %s: %v", host, err)
		}
	}
	if err := checkEgressHost("8.8.8.8", false); err != nil {
		t.Fatalf("public IP rejected: %v", err)
	}
	if err := checkDatasourceEgress("postgres", "postgres://u:p@127.0.0.1:5432/db", false); err == nil {
		t.Fatal("loopback DSN allowed")
	}
	if err := checkDatasourceEgress("mysql", "u:p@tcp(10.1.2.3:3306)/db", false); err == nil {
		t.Fatal("private mysql DSN allowed")
	}
	if err := checkDatasourceEgress("sqlite", "file:/tmp/x.db", false); err != nil {
		t.Fatalf("sqlite DSN rejected: %v", err)
	}
}

func TestHTTPFixDocCRUDAndBulk(t *testing.T) {
	mgr := NewMultiIndexManager()
	fixTestIndex(t, mgr, "items")
	app := &MultiServer{Manager: mgr, DataDir: t.TempDir()}

	status, body, _ := fixDo(t, app, http.MethodPut, "/v1/indexes/items/docs/1", `{"name":"alpha","title":"First doc"}`, nil)
	if status != 200 {
		t.Fatalf("put doc %d %s", status, body)
	}
	status, body, _ = fixDo(t, app, http.MethodGet, "/v1/indexes/items/docs/1", "", nil)
	if status != 200 || !strings.Contains(body, "alpha") {
		t.Fatalf("get doc %d %s", status, body)
	}
	status, body, _ = fixDo(t, app, http.MethodPatch, "/v1/indexes/items/docs/1", `{"title":"Updated"}`, nil)
	if status != 200 || !strings.Contains(body, "alpha") || !strings.Contains(body, "Updated") {
		t.Fatalf("patch doc %d %s", status, body)
	}
	status, _, _ = fixDo(t, app, http.MethodGet, "/v1/indexes/items/docs/missing", "", nil)
	if status != 404 {
		t.Fatalf("missing doc status %d", status)
	}

	bulk := "{\"_id\":\"2\",\"doc\":{\"name\":\"beta\",\"title\":\"Second\"}}\n" +
		"{\"index\":{\"_id\":\"3\"}}\n{\"name\":\"gamma\",\"title\":\"Third\"}\n" +
		"{\"update\":{\"_id\":\"2\"}}\n{\"doc\":{\"title\":\"Second v2\"}}\n" +
		"{\"delete\":{\"_id\":\"1\"}}\n"
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/bulk", bulk, map[string]string{"Content-Type": "application/x-ndjson"})
	if status != 200 || !strings.Contains(body, `"indexed":3`) || !strings.Contains(body, `"deleted":1`) {
		t.Fatalf("bulk %d %s", status, body)
	}
	status, body, _ = fixDo(t, app, http.MethodGet, "/v1/indexes/items/docs/2", "", nil)
	if status != 200 || !strings.Contains(body, "Second v2") {
		t.Fatalf("bulk update %d %s", status, body)
	}
	status, _, _ = fixDo(t, app, http.MethodDelete, "/v1/indexes/items/docs/1", "", nil)
	if status != 404 {
		t.Fatalf("delete missing doc status %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodDelete, "/v1/indexes/items/docs/3", "", nil)
	if status != 200 {
		t.Fatalf("delete doc status %d", status)
	}
}

func TestHTTPFixCreateConflictAndErrorModel(t *testing.T) {
	mgr := NewMultiIndexManager()
	app := &MultiServer{Manager: mgr, DataDir: t.TempDir()}
	status, body, _ := fixDo(t, app, http.MethodPost, "/v1/indexes", `{"id":"products","schema":"record"}`, nil)
	if status != 201 {
		t.Fatalf("create %d %s", status, body)
	}
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes", `{"id":"products","schema":"record"}`, nil)
	if status != 409 {
		t.Fatalf("create duplicate %d %s", status, body)
	}
	var decoded struct {
		Error struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error.Code != "conflict" {
		t.Fatalf("error model %s err=%v", body, err)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes", `{"id":"../bad","schema":"record"}`, nil)
	if status != 400 {
		t.Fatalf("invalid id status %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes", `{"id":"other","unknown_field":1}`, nil)
	if status != 400 {
		t.Fatalf("unknown JSON field status %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodDelete, "/v1/indexes/nope", "", nil)
	if status != 404 {
		t.Fatalf("delete missing index status %d", status)
	}
	// Unknown search field = 400.
	fixTestIndex(t, mgr, "items")
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"term","field":"nope","value":"x"}`, nil)
	if status != 400 {
		t.Fatalf("unknown search field %d %s", status, body)
	}
	// Health split + OpenAPI.
	for _, path := range []string{"/healthz", "/readyz", "/openapi.json"} {
		status, _, _ = fixDo(t, app, http.MethodGet, path, "", nil)
		if status != 200 {
			t.Fatalf("%s status %d", path, status)
		}
	}
	// Alias + close/open + clone.
	status, body, _ = fixDo(t, app, http.MethodPut, "/v1/aliases/items_alias", `{"index":"items"}`, nil)
	if status != 200 {
		t.Fatalf("alias %d %s", status, body)
	}
	status, _, _ = fixDo(t, app, http.MethodGet, "/v1/indexes/items_alias", "", nil)
	if status != 200 {
		t.Fatalf("get via alias %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/clone", `{"target":"items_copy"}`, nil)
	if status != 201 {
		t.Fatalf("clone %d", status)
	}
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/close", "", nil)
	if status != 200 || !strings.Contains(body, `"closed":true`) {
		t.Fatalf("close %d %s", status, body)
	}
	if !mgr.IsClosed("items") {
		t.Fatal("manager does not report items closed")
	}
	status, body, _ = fixDo(t, app, http.MethodGet, "/v1/indexes/items", "", nil)
	if status != 200 || !strings.Contains(body, `"closed":true`) {
		t.Fatalf("closed index get %d %s", status, body)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"match_all"}`, nil)
	if status != 404 {
		t.Fatalf("closed index search %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/open", "", nil)
	if status != 200 {
		t.Fatalf("open %d", status)
	}
}

func TestHTTPFixScopeEnforcement(t *testing.T) {
	mgr := NewMultiIndexManager()
	fixTestIndex(t, mgr, "items")
	fixTestIndex(t, mgr, "secret_items")
	server := &MultiServer{Manager: mgr, DataDir: t.TempDir(), SessionSecret: strings.Repeat("s", 40)}
	app := server
	_ = NewFHApp(server) // initialize auth/registry
	if server.auth == nil {
		t.Fatal("auth not initialized")
	}
	key, id, hash, err := generateManagedAPIKey(server.auth.keys)
	if err != nil {
		t.Fatal(err)
	}
	server.auth.mu.Lock()
	server.auth.users["reader"] = APIUser{ID: "reader", Enabled: true, Scopes: []string{ScopeSearchRead}, Indexes: []string{"items"}}
	server.auth.keys[id] = apikey.KeyRecord{ID: id, Hash: hash, Prefix: id, SubjectID: "reader", Scopes: []string{ScopeSearchRead}}
	if err := server.auth.saveUsersLocked(); err != nil {
		t.Fatal(err)
	}
	if err := server.auth.saveKeysLocked(); err != nil {
		t.Fatal(err)
	}
	server.auth.mu.Unlock()
	headers := map[string]string{"X-API-Key": key}

	status, body, _ := fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"match_all"}`, headers)
	if status != 200 {
		t.Fatalf("search with read key %d %s", status, body)
	}
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPut, "/v1/indexes/items/docs/1", `{"name":"x"}`},
		{http.MethodPost, "/v1/indexes", `{"id":"newidx","schema":"record"}`},
		{http.MethodPost, "/v1/infer-columns", `{"driver":"postgres","dsn":"postgres://u:p@8.8.8.8/db","table":"t"}`},
		{http.MethodPost, "/v1/indexes/items/reload-sql", `{"driver":"postgres","dsn":"postgres://u:p@8.8.8.8/db","query":"SELECT 1"}`},
		{http.MethodPost, "/v1/indexes/secret_items/search", `{"type":"match_all"}`},
	} {
		status, body, _ = fixDo(t, app, tc.method, tc.path, tc.body, headers)
		if status != 403 {
			t.Fatalf("%s %s with search-only key: %d %s", tc.method, tc.path, status, body)
		}
	}
	// No key = 401; wrong key = 401.
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"match_all"}`, nil)
	if status != 401 {
		t.Fatalf("no key status %d", status)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"match_all"}`, map[string]string{"X-API-Key": id + ".wrongsecret"})
	if status != 401 {
		t.Fatalf("wrong key status %d", status)
	}
	// Legacy scope mapping.
	if got := requiredScopeFor("POST", "/v1/infer-columns"); got != ScopeDatasourceAdmin {
		t.Fatalf("infer scope %s", got)
	}
	if !expandScopes([]string{"lookup:write"})[ScopeDatasourceAdmin] {
		t.Fatal("legacy write should expand to all scopes")
	}
	if expandScopes([]string{"lookup:read"})[ScopeDocsWrite] {
		t.Fatal("legacy read must not grant docs:write")
	}
}

func TestHTTPFixSetupToken(t *testing.T) {
	mgr := NewMultiIndexManager()
	server := &MultiServer{Manager: mgr, DataDir: t.TempDir(), SessionSecret: strings.Repeat("s", 40), SetupToken: "test-setup-token"}
	app := server
	status, body, _ := fixDo(t, app, http.MethodPost, "/auth/setup", `{"username":"admin","password":"correct horse battery"}`, nil)
	if status != 403 {
		t.Fatalf("setup without token %d %s", status, body)
	}
	status, body, _ = fixDo(t, app, http.MethodPost, "/auth/setup", `{"username":"admin","password":"correct horse battery","setup_token":"test-setup-token"}`, nil)
	if status != 200 {
		t.Fatalf("setup with token %d %s", status, body)
	}
	status, _, _ = fixDo(t, app, http.MethodPost, "/auth/setup", `{"username":"admin2","password":"correct horse battery","setup_token":"test-setup-token"}`, nil)
	if status == 200 {
		t.Fatal("setup token reused")
	}
}

func TestHTTPFixXSSEscaping(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "web", "app.js"))
	if err != nil {
		t.Skip("web/app.js not present")
	}
	src := string(raw)
	if !strings.Contains(src, "&quot;") || !strings.Contains(src, "&#39;") {
		t.Fatal("escHtml does not escape quotes")
	}
	if strings.Contains(src, "onclick=\"App.deleteIndex('") {
		t.Fatal("index id still interpolated into inline JS")
	}
}

func fixBindingConfig(ds DatasourceDef) *LookupXConfig {
	return &LookupXConfig{
		Datasources: []DatasourceDef{ds},
		Indexes: []IndexDef{{
			ID: "items", Schema: "record", DatasourceID: ds.ID,
			Fields: []SchemaFieldDef{
				{ID: "name", Kind: "keyword", Indexed: true, Stored: true, Lowercase: true, Lookup: true},
				{ID: "title", Kind: "text", Indexed: true, Stored: true, Lowercase: true},
			},
		}},
	}
}

func fixAssertBindingSearch(t *testing.T, cfg *LookupXConfig) {
	t.Helper()
	mgr, err := BuildFromBCLConfig(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Reload(context.Background(), "items"); err != nil {
		t.Fatal(err)
	}
	ix, ok := mgr.Get("items")
	if !ok {
		t.Fatal("index missing")
	}
	res, hits := ix.SearchInto(SearchRequest{Query: Term{Field: "name", Value: "alpha"}, Limit: 10, WithDocs: true}, nil)
	if res.Total != 1 || len(hits) != 1 {
		t.Fatalf("binding search total=%d hits=%v", res.Total, hits)
	}
}

func TestHTTPFixDatasourceBindings(t *testing.T) {
	dir := t.TempDir()
	cols := []ColumnDef{
		{Column: "src_name", Field: "name", Kind: "keyword"},
		{Column: "src_title", Field: "title", Kind: "text"},
	}
	// CSV: source column != target field.
	csvPath := filepath.Join(dir, "data.csv")
	if err := os.WriteFile(csvPath, []byte("id,src_name,src_title\n1,alpha,First\n"), 0600); err != nil {
		t.Fatal(err)
	}
	fixAssertBindingSearch(t, fixBindingConfig(DatasourceDef{
		ID: "csv_ds", Kind: "csv", File: csvPath, IDColumn: "id", Columns: cols,
	}))
	// JSONL.
	jsonlPath := filepath.Join(dir, "data.jsonl")
	if err := os.WriteFile(jsonlPath, []byte("{\"id\":\"1\",\"src_name\":\"alpha\",\"src_title\":\"First\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	fixAssertBindingSearch(t, fixBindingConfig(DatasourceDef{
		ID: "jsonl_ds", Kind: "jsonl", File: jsonlPath, IDField: "id", Columns: cols,
	}))
	// HTTP (loopback explicitly allowed).
	t.Setenv("LOOKUPX_ALLOW_PRIVATE_DATASOURCES", "1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"1","src_name":"alpha","src_title":"First"}]`))
	}))
	defer srv.Close()
	fixAssertBindingSearch(t, fixBindingConfig(DatasourceDef{
		ID: "http_ds", Kind: "http", URL: srv.URL, IDField: "id", Columns: cols,
	}))
	// Unknown target field fails startup.
	bad := fixBindingConfig(DatasourceDef{
		ID: "csv_ds", Kind: "csv", File: csvPath, IDColumn: "id",
		Columns: []ColumnDef{{Column: "src_name", Field: "nope", Kind: "keyword"}},
	})
	if _, err := BuildFromBCLConfig(context.Background(), bad, nil); err == nil {
		t.Fatal("unknown target field accepted")
	}
}

func TestHTTPFixConfigValidation(t *testing.T) {
	cases := map[string]*LookupXConfig{
		"duplicate index":      {Indexes: []IndexDef{{ID: "a"}, {ID: "a"}}},
		"duplicate datasource": {Datasources: []DatasourceDef{{ID: "d", Kind: "csv"}, {ID: "d", Kind: "csv"}}},
		"unknown kind":         {Datasources: []DatasourceDef{{ID: "d", Kind: "nope"}}},
		"unknown schema":       {Indexes: []IndexDef{{ID: "a", Schema: "nope"}}},
		"unknown field kind":   {Indexes: []IndexDef{{ID: "a", Fields: []SchemaFieldDef{{ID: "f", Kind: "nope"}}}}},
		"invalid index id":     {Indexes: []IndexDef{{ID: "../a"}}},
		"invalid addr":         {Addr: "not-an-addr"},
		"page size":            {Datasources: []DatasourceDef{{ID: "d", Kind: "csv", PageSize: -1}}},
		"timeout":              {Datasources: []DatasourceDef{{ID: "d", Kind: "http", URL: "https://example.com", TimeoutSeconds: -5}}},
		"url scheme":           {Datasources: []DatasourceDef{{ID: "d", Kind: "http", URL: "file:///etc/passwd"}}},
		"unknown datasource":   {Indexes: []IndexDef{{ID: "a", DatasourceID: "nope"}}},
		"non-select query":     {Datasources: []DatasourceDef{{ID: "d", Kind: "sql_query", Query: "DELETE FROM t"}}},
	}
	for name, cfg := range cases {
		if err := validateLookupXConfig(cfg, nil); err == nil {
			t.Fatalf("%s: expected validation error", name)
		}
	}
	// Validation has no side effects.
	dir := t.TempDir()
	cfg := fixBindingConfig(DatasourceDef{ID: "csv_ds", Kind: "csv", File: filepath.Join(dir, "x.csv"), IDColumn: "id"})
	cfg.DataDir = dir
	if err := validateLookupXConfig(cfg, nil); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("validation created files: %v", entries)
	}
	if err := validateBCLContent("index \"a\" {\n schema \"nope\"\n}\n"); err == nil {
		t.Fatal("BCL unknown schema accepted")
	}
}

func TestHTTPFixSQLFileBoundParams(t *testing.T) {
	query, args, err := bindSQLFileParams("SELECT * FROM t WHERE a = ${name} AND b = ${n}", map[string]any{"name": "x'; DROP TABLE t; --", "n": 3}, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(query, "DROP") || len(args) != 2 || !strings.Contains(query, "$1") {
		t.Fatalf("bound query %q args %v", query, args)
	}
	if err := validateSelectSQL("DELETE FROM t"); err == nil {
		t.Fatal("non-SELECT accepted")
	}
	if _, err := quoteSQLIdentifier("postgres", "t; DROP TABLE x"); err == nil {
		t.Fatal("bad identifier accepted")
	}
	where, wargs, err := buildWhereFilters("postgres", []WhereFilter{{Column: "age", Op: ">=", Value: 18}, {Column: "tag", Op: "in", Value: []any{"a", "b"}}})
	if err != nil || len(wargs) != 3 || strings.Contains(where, "18") {
		t.Fatalf("where %q args %v err %v", where, wargs, err)
	}
}

func TestHTTPFixSnapshotConfinementAndCursor(t *testing.T) {
	mgr := NewMultiIndexManager()
	fixTestIndex(t, mgr, "items")
	dataDir := t.TempDir()
	app := &MultiServer{Manager: mgr, DataDir: dataDir}
	status, body, _ := fixDo(t, app, http.MethodPost, "/v1/indexes/items/snapshot", `{"path":"../../escape.json"}`, nil)
	if status != 403 {
		t.Fatalf("snapshot escape %d %s", status, body)
	}
	for i := 1; i <= 3; i++ {
		status, _, _ = fixDo(t, app, http.MethodPut, "/v1/indexes/items/docs/"+string(rune('0'+i)), `{"name":"alpha"}`, nil)
		if status != 200 {
			t.Fatalf("put %d", status)
		}
	}
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"term","field":"name","value":"alpha","limit":2}`, nil)
	if status != 200 || !strings.Contains(body, "next_cursor") {
		t.Fatalf("cursor page1 %d %s", status, body)
	}
	var page struct {
		NextCursor string `json:"next_cursor"`
	}
	_ = json.Unmarshal([]byte(body), &page)
	if page.NextCursor == "" {
		// next_cursor may be nested; extract loosely
		if idx := strings.Index(body, "mem1."); idx >= 0 {
			end := strings.IndexAny(body[idx:], `",}`)
			page.NextCursor = body[idx : idx+end]
		}
	}
	if page.NextCursor == "" {
		t.Fatalf("no cursor in %s", body)
	}
	status, body, _ = fixDo(t, app, http.MethodPost, "/v1/indexes/items/search", `{"type":"term","field":"name","value":"alpha","limit":2,"cursor":"`+page.NextCursor+`"}`, nil)
	if status != 200 {
		t.Fatalf("cursor page2 %d %s", status, body)
	}
}
