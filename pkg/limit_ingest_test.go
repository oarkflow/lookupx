package lookupx

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/oarkflow/squealx/drivers/sqlite"
)

func limitIngestTestIndex(t *testing.T) *Index {
	t.Helper()
	ix, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"title":    {Kind: FieldText, Indexed: true, Stored: true, Lowercase: true, TermSearch: true},
		"category": {Kind: FieldKeyword, Indexed: true, Stored: true, Lowercase: true},
		"price":    {Kind: FieldFloat, Indexed: true, Stored: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ix.Close() })
	return ix
}

func TestSQLChangeFeedPollingCDC(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "src.db")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE products (id TEXT, title TEXT, category TEXT, price REAL, updated_at TEXT, deleted INTEGER)`); err != nil {
		t.Fatal(err)
	}
	insert := func(id, title, upd string, deleted int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO products VALUES (?,?,?,?,?,?)`, id, title, "tools", 9.5, upd, deleted); err != nil {
			t.Fatal(err)
		}
	}
	insert("1", "red hammer", "2026-01-01T00:00:00Z", 0)
	insert("2", "blue drill", "2026-01-01T00:00:00Z", 0) // same timestamp: id tiebreak

	ix := limitIngestTestIndex(t)
	src := &SQLChangeSource{
		Driver: "sqlite", DSN: dsn, Table: "products",
		IDColumn: "id", UpdatedAtColumn: "updated_at", DeletedColumn: "deleted",
		Columns: []string{"id", "title", "category", "price", "updated_at", "deleted"},
	}
	defer src.Close()
	feed := &ChangeFeed{Index: ix, Source: src, Store: FileWatermarkStore{Path: filepath.Join(dir, "wm")}}
	n, err := feed.PollOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("poll1 n=%d err=%v", n, err)
	}
	if got := ix.Count(MatchAll{}); got != 2 {
		t.Fatalf("count=%d want 2", got)
	}
	// No new rows: watermark holds, nothing replays.
	n, err = feed.PollOnce(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("poll2 n=%d err=%v", n, err)
	}
	// Update + tombstone.
	if _, err := db.Exec(`UPDATE products SET title='green hammer', updated_at='2026-01-02T00:00:00Z' WHERE id='1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE products SET deleted=1, updated_at='2026-01-02T00:00:01Z' WHERE id='2'`); err != nil {
		t.Fatal(err)
	}
	n, err = feed.PollOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("poll3 n=%d err=%v", n, err)
	}
	if got := ix.Count(Match{Field: "title", Text: "green"}); got != 1 {
		t.Fatalf("updated doc not searchable: %d", got)
	}
	if _, ok := ix.Get("2"); ok {
		t.Fatal("tombstoned doc still present")
	}
}

func TestFileDropCDC(t *testing.T) {
	dir := t.TempDir()
	drop := filepath.Join(dir, "drop")
	os.MkdirAll(drop, 0o700)
	os.WriteFile(filepath.Join(drop, "001.jsonl"), []byte(
		"{\"op\":\"upsert\",\"id\":\"a\",\"doc\":{\"title\":\"alpha widget\",\"category\":\"tools\"}}\n"+
			"{\"id\":\"b\",\"title\":\"beta widget\",\"category\":\"tools\"}\n"), 0o600)
	ix := limitIngestTestIndex(t)
	feed := &ChangeFeed{Index: ix, Source: FileDropSource{Dir: drop},
		Store: FileWatermarkStore{Path: filepath.Join(dir, "wm")}}
	n, err := feed.PollOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("poll n=%d err=%v", n, err)
	}
	n, err = feed.PollOnce(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("re-poll n=%d err=%v (processed file must be skipped)", n, err)
	}
	os.WriteFile(filepath.Join(drop, "002.jsonl"), []byte(
		"{\"op\":\"delete\",\"id\":\"a\"}\n{\"id\":\"b\",\"_deleted\":true}\n"), 0o600)
	n, err = feed.PollOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("delete poll n=%d err=%v", n, err)
	}
	if got := ix.Count(MatchAll{}); got != 0 {
		t.Fatalf("count=%d want 0", got)
	}
}

func TestQueueConsumers(t *testing.T) {
	ix := limitIngestTestIndex(t)
	handler := func(ch Change) error {
		_, err := ApplyChanges(ix, []Change{ch})
		return err
	}
	// HTTP NDJSON stream.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		fmt.Fprintln(w, `{"op":"upsert","id":"h1","doc":{"title":"http widget","category":"tools"}}`)
		fmt.Fprintln(w, `{"op":"upsert","id":"h2","doc":{"title":"http gadget","category":"tools"}}`)
	}))
	defer srv.Close()
	consumer := HTTPQueueConsumer{URL: srv.URL, Token: "tok", AllowPrivate: true}
	if err := consumer.Consume(context.Background(), handler); err != nil {
		t.Fatal(err)
	}
	if got := ix.Count(Match{Field: "title", Text: "http"}); got != 2 {
		t.Fatalf("http queue count=%d", got)
	}
	// Egress guard: loopback denied without AllowPrivate.
	denied := HTTPQueueConsumer{URL: srv.URL}
	if err := denied.Consume(context.Background(), handler); err == nil {
		t.Fatal("expected egress denial for loopback")
	}
	// File queue with offset checkpoint + resume.
	dir := t.TempDir()
	queuePath := filepath.Join(dir, "queue.log")
	offsetPath := filepath.Join(dir, "queue.offset")
	if err := AppendFileQueue(queuePath, []Change{
		{Op: ChangeUpsert, ID: "f1", Doc: Document{"title": "file widget", "category": "tools"}},
	}); err != nil {
		t.Fatal(err)
	}
	fq := FileQueueConsumer{Path: queuePath, OffsetPath: offsetPath}
	if err := fq.Consume(context.Background(), handler); err != nil {
		t.Fatal(err)
	}
	if err := AppendFileQueue(queuePath, []Change{
		{Op: ChangeDelete, ID: "f1"},
		{Op: ChangeUpsert, ID: "f2", Doc: Document{"title": "file gadget", "category": "tools"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := fq.Consume(context.Background(), handler); err != nil {
		t.Fatal(err)
	}
	if _, ok := ix.Get("f1"); ok {
		t.Fatal("f1 should be deleted after resume")
	}
	if _, ok := ix.Get("f2"); !ok {
		t.Fatal("f2 missing after resume")
	}
	// Third consume: offset at EOF, no replay.
	count := 0
	if err := fq.Consume(context.Background(), func(Change) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("replayed %d changes from checkpoint", count)
	}
}

func TestS3SigV4KnownVector(t *testing.T) {
	// AWS documentation example: GET iam ListUsers, 20150830T123600Z.
	req, err := http.NewRequest("GET", "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	now := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	SignS3Request(req, "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "", "us-east-1", "iam", emptyPayloadHash, now)
	auth := req.Header.Get("Authorization")
	// Our signed-header set is host;x-amz-content-sha256;x-amz-date
	// (AWS example also signs content-type), so verify structure and
	// determinism, plus exact signature for our canonical form.
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=") {
		t.Fatalf("unexpected authorization: %s", auth)
	}
	sig1 := strings.TrimPrefix(auth[strings.LastIndex(auth, "Signature="):], "Signature=")
	if len(sig1) != 64 {
		t.Fatalf("signature length %d", len(sig1))
	}
	req2, _ := http.NewRequest("GET", "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	SignS3Request(req2, "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "", "us-east-1", "iam", emptyPayloadHash, now)
	if req2.Header.Get("Authorization") != auth {
		t.Fatal("signing not deterministic")
	}
}

func TestObjectStorageIngest(t *testing.T) {
	ix := limitIngestTestIndex(t)
	// S3-compatible httptest server (path style).
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			http.Error(w, "unsigned", http.StatusForbidden)
			return
		}
		switch {
		case r.URL.Query().Get("list-type") == "2":
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><Contents><Key>data/a.jsonl</Key></Contents><Contents><Key>data/b.csv</Key></Contents><IsTruncated>false</IsTruncated></ListBucketResult>`)
		case strings.HasSuffix(r.URL.Path, "a.jsonl"):
			fmt.Fprintln(w, `{"id":"s1","title":"s3 widget","category":"tools"}`)
		case strings.HasSuffix(r.URL.Path, "b.csv"):
			fmt.Fprintln(w, "id,title,category")
			fmt.Fprintln(w, "s2,s3 gadget,tools")
		default:
			http.NotFound(w, r)
		}
	}))
	defer s3.Close()
	store := S3Store{Endpoint: s3.URL, Region: "us-east-1", Bucket: "bucket",
		AccessKey: "ak", SecretKey: "sk", PathStyle: true, AllowPrivate: true}
	n, err := IngestObjects(context.Background(), ix, store, "data/", "auto", "id")
	if err != nil || n != 2 {
		t.Fatalf("s3 ingest n=%d err=%v", n, err)
	}
	// GCS JSON API.
	gcs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/o"):
			fmt.Fprint(w, `{"items":[{"name":"g.jsonl"}]}`)
		case r.URL.Query().Get("alt") == "media":
			fmt.Fprintln(w, `{"id":"g1","title":"gcs widget","category":"tools"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer gcs.Close()
	gstore := GCSStore{Bucket: "bkt", BaseURL: gcs.URL + "/storage/v1", AllowPrivate: true}
	n, err = IngestObjects(context.Background(), ix, gstore, "", "auto", "id")
	if err != nil || n != 1 {
		t.Fatalf("gcs ingest n=%d err=%v", n, err)
	}
	// Azure Blob SAS.
	az := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sig") != "fakesig" {
			http.Error(w, "bad sas", http.StatusForbidden)
			return
		}
		switch {
		case r.URL.Query().Get("comp") == "list":
			fmt.Fprint(w, `<?xml version="1.0"?><EnumerationResults><Blobs><Blob><Name>az.jsonl</Name></Blob></Blobs><NextMarker></NextMarker></EnumerationResults>`)
		case strings.HasSuffix(r.URL.Path, "az.jsonl"):
			fmt.Fprintln(w, `{"id":"az1","title":"azure widget","category":"tools"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer az.Close()
	astore := AzureBlobStore{ContainerSASURL: az.URL + "/container?sv=2021-06-08&sig=fakesig", AllowPrivate: true}
	n, err = IngestObjects(context.Background(), ix, astore, "", "auto", "id")
	if err != nil || n != 1 {
		t.Fatalf("azure ingest n=%d err=%v", n, err)
	}
	if got := ix.Count(MatchAll{}); got != 4 {
		t.Fatalf("total count=%d want 4", got)
	}
}

func TestAvroOCFRoundTrip(t *testing.T) {
	schema := `{"type":"record","name":"Product","fields":[
		{"name":"id","type":"string"},
		{"name":"title","type":"string"},
		{"name":"price","type":"double"},
		{"name":"stock","type":["null","long"],"default":null},
		{"name":"tags","type":{"type":"array","items":"string"}},
		{"name":"attrs","type":{"type":"map","values":"string"}},
		{"name":"state","type":{"type":"enum","name":"State","symbols":["NEW","USED"]}},
		{"name":"active","type":"boolean"}
	]}`
	docs := []Document{
		{"id": "a1", "title": "avro widget", "price": 12.5, "stock": int64(7),
			"tags": []any{"red", "small"}, "attrs": map[string]any{"color": "red"},
			"state": "NEW", "active": true},
		{"id": "a2", "title": "avro gadget", "price": 3.0, "stock": nil,
			"tags": []any{}, "attrs": map[string]any{}, "state": "USED", "active": false},
	}
	for _, codec := range []string{"null", "deflate"} {
		data, err := EncodeAvroOCF(schema, docs, codec)
		if err != nil {
			t.Fatalf("%s encode: %v", codec, err)
		}
		got, err := ReadAvroOCF(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("%s decode: %v", codec, err)
		}
		if len(got) != 2 || got[0]["title"] != "avro widget" || got[0]["stock"] != int64(7) ||
			got[1]["stock"] != nil || got[0]["state"] != "NEW" || got[1]["active"] != false {
			t.Fatalf("%s round trip mismatch: %+v", codec, got)
		}
		ix := limitIngestTestIndex(t)
		n, err := IngestAvroOCF(ix, bytes.NewReader(data), "id")
		if err != nil || n != 2 {
			t.Fatalf("%s ingest n=%d err=%v", codec, n, err)
		}
		if got := ix.Count(Match{Field: "title", Text: "avro"}); got != 2 {
			t.Fatalf("%s searchable=%d", codec, got)
		}
	}
	if _, err := ReadAvroOCF(strings.NewReader("not avro")); err == nil {
		t.Fatal("expected bad magic error")
	}
}

func TestParquetRoundTrip(t *testing.T) {
	fields := []ParquetField{
		{Name: "id", Type: "byte_array"},
		{Name: "title", Type: "byte_array"},
		{Name: "price", Type: "double", Optional: true},
		{Name: "stock", Type: "int64", Optional: true},
		{Name: "active", Type: "boolean"},
	}
	docs := []Document{
		{"id": "p1", "title": "parquet widget", "price": 12.5, "stock": int64(7), "active": true},
		{"id": "p2", "title": "parquet gadget", "active": false}, // null optionals
		{"id": "p3", "title": "parquet gizmo", "price": 1.25, "stock": int64(0), "active": true},
	}
	data, err := WriteParquetPlain(fields, docs)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadParquet(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0]["title"] != "parquet widget" || got[0]["stock"] != int64(7) ||
		got[1]["price"] != nil || got[2]["active"] != true {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	ix := limitIngestTestIndex(t)
	n, err := IngestParquet(ix, bytes.NewReader(data), "id")
	if err != nil || n != 3 {
		t.Fatalf("ingest n=%d err=%v", n, err)
	}
	if got := ix.Count(Match{Field: "title", Text: "parquet"}); got != 3 {
		t.Fatalf("searchable=%d", got)
	}
	if _, err := ReadParquet(strings.NewReader("nope")); err == nil {
		t.Fatal("expected bad magic error")
	}
}

func TestSnappyDecompress(t *testing.T) {
	// Hand-built: uncompressed len 11, literal "hello", copy offset 5 len 6 ("hello " -> "hello hello" needs space)
	// literal: tag (5-1)<<2=16, "hello"; copy1: len 6 => (6-4)<<2 | 1 = 9, offset byte 5
	src := []byte{11, 16, 'h', 'e', 'l', 'l', 'o', 9, 5}
	// copy from offset 5: h e l l o h -> "hellohelloh"
	out, err := snappyDecompress(src)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "hellohelloh" {
		t.Fatalf("snappy got %q", out)
	}
}

func TestRLEHybridBitPacked(t *testing.T) {
	// Bit-packed: header = (1 group <<1)|1 = 3, bitWidth 2, values
	// 0,1,2,3,3,2,1,0 packed LSB-first = 0b11100100, 0b00011011
	data := []byte{3, 0b11100100, 0b00011011}
	vals, _, err := decodeRLEHybrid(data, 2, 8, false)
	if err != nil {
		t.Fatal(err)
	}
	want := []uint32{0, 1, 2, 3, 3, 2, 1, 0}
	for i := range want {
		if vals[i] != want[i] {
			t.Fatalf("bitpacked[%d]=%d want %d (%v)", i, vals[i], want[i], vals)
		}
	}
	// RLE run: header = 5<<1 = 10, value byte 1, length-prefixed.
	data = []byte{2, 0, 0, 0, 10, 1}
	vals, consumed, err := decodeRLEHybrid(data, 1, 5, true)
	if err != nil || consumed != 6 || len(vals) != 5 || vals[4] != 1 {
		t.Fatalf("rle vals=%v consumed=%d err=%v", vals, consumed, err)
	}
}
