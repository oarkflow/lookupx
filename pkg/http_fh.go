package lookupx

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/oarkflow/fh"
)

// registerServerRoutes binds each single-index operation to its own fh route.
func registerServerRoutes(app *fh.App, s *Server) {
	app.Get("/health", s.healthFH)
	app.Get("/stats", s.statsFH)
	app.Get("/metrics", s.metricsFH)
	app.Get("/health/index", s.indexHealthFH)
	app.Post("/analyze", s.analyzeFH)
	app.Put("/docs/*id", s.upsertFH)
	app.Post("/docs/batch", s.batchUpsertFH)
	app.Get("/docs/*id", s.getDocumentFH)
	app.Delete("/docs/*id", s.deleteDocumentFH)
	app.Get("/healthz", func(c fh.Ctx) error { return c.JSON(map[string]any{"ok": true}) })
	app.Get("/readyz", s.readyzFH)
	app.Post("/suggest", s.suggestFH)
	app.Post("/bulk", s.bulkFH)
	app.Post("/search", s.searchFH)
	app.Post("/count", s.countFH)
	app.Post("/truncate-wal", s.truncateWALFH)
	app.Post("/snapshot", s.snapshotFH)
	app.Post("/compact", s.compactFH)
}

func (s *Server) requestGateFH(c fh.Ctx) error {
	atomic.AddUint64(&s.Requests, 1)
	started := time.Now()
	defer func() {
		dur := time.Since(started)
		s.observeLatency(dur)
		if s.Index != nil && s.Index.cfg.SlowQueryNanos > 0 && dur.Nanoseconds() > s.Index.cfg.SlowQueryNanos {
			atomic.AddUint64(&s.SlowQueries, 1)
		}
		s.auditFH(c, strconv.Itoa(c.StatusCode()))
	}()
	if s.Index != nil && s.Index.cfg.RateLimitQPS > 0 {
		now := time.Now().Unix()
		if atomic.LoadInt64(&s.lastSecond) != now {
			atomic.StoreInt64(&s.lastSecond, now)
			atomic.StoreInt64(&s.secondCount, 0)
		}
		if atomic.AddInt64(&s.secondCount, 1) > int64(s.Index.cfg.RateLimitQPS) {
			return fhError(c, 429, "rate limit exceeded")
		}
	}
	return c.Next()
}

func (s *Server) healthFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	return c.JSON(map[string]any{"ok": true})
}

func (s *Server) statsFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	return c.JSON(s.Index.Stats())
}

func (s *Server) metricsFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	c.Type("text/plain; version=0.0.4")
	stats := s.Index.Stats()
	var b strings.Builder
	b.WriteString("# HELP lookupx_requests_total Total requests.\n# TYPE lookupx_requests_total counter\n# HELP lookupx_errors_total Total errors.\n# TYPE lookupx_errors_total counter\n# HELP lookupx_slow_queries_total Slow queries.\n# TYPE lookupx_slow_queries_total counter\n# HELP lookupx_live_docs Live documents.\n# TYPE lookupx_live_docs gauge\n# HELP lookupx_request_duration_ns_bucket Request duration buckets.\n# TYPE lookupx_request_duration_ns_bucket histogram\n")
	fmt.Fprintf(&b, "lookupx_requests_total %d\nlookupx_errors_total %d\nlookupx_slow_queries_total %d\nlookupx_live_docs %d\nlookupx_vector_nodes %d\nlookupx_vector_tombstones %d\n", atomic.LoadUint64(&s.Requests), atomic.LoadUint64(&s.Errors), atomic.LoadUint64(&s.SlowQueries), stats.LiveDocs, stats.VectorNodes, stats.VectorTombstones)
	for i, le := range []string{"1000000", "5000000", "10000000", "50000000", "100000000", "+Inf"} {
		fmt.Fprintf(&b, "lookupx_request_duration_ns_bucket{le=\"%s\"} %d\n", le, atomic.LoadUint64(&s.LatencyBuckets[i]))
	}
	return c.SendString(b.String())
}

func (s *Server) indexHealthFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	return c.JSON(map[string]any{"ok": true, "stats": s.Index.Stats()})
}

func (s *Server) analyzeFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var body struct{ Field, Text string }
	if err := decodeJSONStrict(c, &body, false); err != nil {
		return s.badRequestFH(c, err)
	}
	return c.JSON(map[string]any{"tokens": s.Index.Analyze(body.Field, body.Text)})
}

func (s *Server) upsertFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	id := strings.Clone(c.Param("id"))
	var doc Document
	if err := decodeJSONStrict(c, &doc, false); err != nil {
		return s.badRequestFH(c, err)
	}
	if err := s.Index.Upsert(id, doc); err != nil {
		return s.badRequestFH(c, err)
	}
	return c.JSON(map[string]any{"ok": true, "id": id})
}

func (s *Server) batchUpsertFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var docs map[string]Document
	if err := decodeJSONStrict(c, &docs, false); err != nil {
		return s.badRequestFH(c, err)
	}
	if err := s.Index.BatchUpsert(docs); err != nil {
		return s.badRequestFH(c, err)
	}
	return c.JSON(map[string]any{"ok": true, "count": len(docs)})
}

func (s *Server) getDocumentFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	doc, ok := s.Index.Get(strings.Clone(c.Param("id")))
	if !ok {
		return fhError(c, 404, "document not found")
	}
	return c.JSON(doc)
}

func (s *Server) deleteDocumentFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	if _, ok := s.Index.Get(strings.Clone(c.Param("id"))); !ok {
		return fhError(c, 404, "document not found")
	}
	if err := s.Index.Delete(strings.Clone(c.Param("id"))); err != nil {
		return fhError(c, 500, err.Error())
	}
	return c.JSON(map[string]any{"ok": true})
}

func (s *Server) searchFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var q WireQuery
	if err := decodeJSONStrict(c, &q, false); err != nil {
		return s.badRequestFH(c, err)
	}
	if err := q.validate(s.Index, 0); err != nil {
		return s.badRequestFH(c, err)
	}
	if q.Cursor != "" {
		after, ok := decodeMemoryCursor(q.Cursor)
		if !ok {
			return fhError(c, 400, "invalid cursor")
		}
		q.AfterDocID = after
	}
	verbose := q.Verbose
	if raw := c.Query("verbose"); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			verbose = verbose || parsed
		}
	}
	started := time.Now()
	sreq := q.toSearchRequest(s.sanitizeLimit(q.Limit), true, verbose)
	var aggRes *Result
	if q.PostFilter != nil && q.wantsAggregates() {
		aggReq := sreq
		aggReq.Limit = 1
		aggReq.Offset = 0
		r2, _ := s.Index.SearchInto(aggReq, nil)
		aggRes = &r2
		sreq = q.postFilterRequest(sreq)
	} else if q.PostFilter != nil {
		sreq = q.postFilterRequest(sreq)
	}
	res, _ := s.Index.SearchInto(sreq, nil)
	if aggRes != nil {
		res.Facets = aggRes.Facets
		res.Aggregations = aggRes.Aggregations
	}
	if len(res.Hits) == s.sanitizeLimit(q.Limit) && len(res.Hits) > 0 {
		res.NextCursor = encodeMemoryCursor(res.Hits[len(res.Hits)-1].DocID)
	}
	response := resultResponse(res, time.Since(started), verbose)
	return c.JSON(response)
}

func (s *Server) countFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var q WireQuery
	if err := decodeJSONStrict(c, &q, false); err != nil {
		return s.badRequestFH(c, err)
	}
	if err := q.validate(s.Index, 0); err != nil {
		return s.badRequestFH(c, err)
	}
	return c.JSON(map[string]any{"count": s.Index.Count(q.ToQuery())})
}

func (s *Server) truncateWALFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	if err := s.Index.TruncateWAL(); err != nil {
		atomic.AddUint64(&s.Errors, 1)
		return fhError(c, 500, err.Error())
	}
	return c.JSON(map[string]any{"ok": true})
}

func (s *Server) snapshotFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var body struct {
		Path string `json:"path"`
	}
	if err := decodeJSONStrict(c, &body, true); err != nil {
		return s.badRequestFH(c, err)
	}
	root := os.Getenv("LOOKUPX_DATA_DIR")
	if root == "" && s.Index.cfg.SnapshotPath != "" {
		root = filepath.Dir(s.Index.cfg.SnapshotPath)
	}
	if body.Path == "" {
		body.Path = s.Index.cfg.SnapshotPath
	}
	if body.Path == "" || root == "" {
		return fhError(c, 400, "snapshot path not configured")
	}
	confined, err := confinePath(root, body.Path)
	if err != nil {
		return fhError(c, 403, "snapshot path is outside the data directory")
	}
	if err := s.Index.SaveSnapshot(confined); err != nil {
		atomic.AddUint64(&s.Errors, 1)
		return fhError(c, 500, err.Error())
	}
	return c.JSON(map[string]any{"ok": true, "path": filepath.Base(confined)})
}

func (s *Server) compactFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	if err := s.Index.Compact(); err != nil {
		atomic.AddUint64(&s.Errors, 1)
		return fhError(c, 500, err.Error())
	}
	return c.JSON(map[string]any{"ok": true, "stats": s.Index.Stats()})
}

func (s *Server) requireIndexFH(c fh.Ctx) error {
	if s == nil || s.Index == nil {
		return fhError(c, 503, "index not configured")
	}
	return nil
}

func (s *Server) auditFH(c fh.Ctx, status string) {
	if s.Index != nil && s.Index.cfg.AuditPath != "" {
		_ = appendAudit(s.Index.cfg.AuditPath, map[string]any{"ts": time.Now().Format(time.RFC3339Nano), "method": c.Method(), "path": c.Path(), "status": status, "trace_id": c.Get("X-Trace-ID")})
	}
}

func (s *Server) badRequestFH(c fh.Ctx, err error) error {
	atomic.AddUint64(&s.Errors, 1)
	return fhError(c, 400, err.Error())
}

// fhError emits the public error model:
// {"ok":false,"status":N,"error":{"code":"...","message":"...","request_id":"..."}}
// Internal (>=500) messages are generic; client messages are redacted.
func fhError(c fh.Ctx, status int, message string) error {
	if status == 429 {
		retry := 1
		if v, ok := c.Locals("retry_after").(int); ok && v > 0 {
			retry = v
		}
		c.Set("Retry-After", strconv.Itoa(retry))
	}
	return c.Status(status).JSON(map[string]any{
		"ok": false, "status": status,
		"error": map[string]any{
			"code": errorCodeForStatus(status), "message": safeErrorMessage(status, message),
			"request_id": requestIDOf(c),
		},
	})
}

func (s *Server) readyzFH(c fh.Ctx) error {
	if s == nil || s.Index == nil {
		return fhError(c, 503, "index not configured")
	}
	return c.JSON(map[string]any{"ok": true, "ready": true})
}

func (s *Server) suggestFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	var body struct {
		Field string `json:"field"`
		Text  string `json:"text"`
		Limit int    `json:"limit,omitempty"`
	}
	if err := decodeJSONStrict(c, &body, false); err != nil {
		return s.badRequestFH(c, err)
	}
	return c.JSON(map[string]any{"suggestions": suggestTerms(s.Index, body.Field, body.Text, body.Limit)})
}

func (s *Server) bulkFH(c fh.Ctx) error {
	if err := s.requireIndexFH(c); err != nil {
		return err
	}
	result, status, err := applyBulkNDJSON(c.Context(), s.Index, c.Body())
	if err != nil {
		return fhError(c, status, err.Error())
	}
	return c.JSON(result)
}
