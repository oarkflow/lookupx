package lookupx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/fh"
)

// registerMultiServerRoutes binds each API operation directly to an fh route.
func registerMultiServerRoutes(app *fh.App, s *MultiServer) {
	app.Use(s.requireManagerFH)
	app.Get("/healthz", func(c fh.Ctx) error { return c.JSON(map[string]any{"ok": true}) })
	app.Get("/readyz", s.readyzFH)
	app.Get("/openapi.json", s.openAPIFH)
	app.Get("/health", s.healthFH)
	app.Get("/metrics", s.metricsFH)
	api := app.Group("/v1")
	api.Get("/health", s.healthFH)
	api.Get("/metrics", s.metricsFH)
	api.Get("/indexes", s.listIndexesFH)
	api.Post("/indexes", s.createIndexFH)
	api.Delete("/indexes", s.deleteIndexFH)
	api.Post("/auto-index", s.autoIndexFH)
	api.Post("/infer-columns", s.inferColumnsRouteFH)
	api.Get("/tasks", s.listTasksFH)
	api.Get("/tasks/:task", s.getTaskFH)
	api.Post("/tasks/:task/cancel", s.cancelTaskFH)
	api.Get("/plan", s.planFH)
	api.Get("/openapi.json", s.openAPIFH)
	api.Post("/msearch", s.msearchFH)
	api.Get("/aliases", s.listAliasesFH)
	api.Put("/aliases/:alias", s.putAliasFH)
	api.Delete("/aliases/:alias", s.deleteAliasFH)
	api.Get("/audit", s.auditLogFH)

	indexes := api.Group("/indexes")
	indexes.Get("/:id", s.getIndexFH)
	indexes.Delete("/:id", s.deleteIndexByIDFH)
	indexes.Post("/:id/close", s.closeIndexFH)
	indexes.Post("/:id/open", s.openIndexFH)
	indexes.Post("/:id/reindex", s.reindexFH)
	indexes.Post("/:id/clone", s.reindexFH)
	indexes.Post("/:id/analyze", s.analyzeIndexFH)
	indexes.Post("/:id/suggest", s.suggestIndexFH)
	indexes.Put("/:id/percolator/queries/:qid", s.percolatorRegisterFH)
	indexes.Delete("/:id/percolator/queries/:qid", s.percolatorDeleteFH)
	indexes.Get("/:id/percolator/queries", s.percolatorListFH)
	indexes.Post("/:id/percolator/match", s.percolatorMatchFH)
	indexes.Get("/:id/replication/entries", s.replicationEntriesFH)
	indexes.Post("/:id/replication/ack", s.replicationAckFH)
	indexes.Get("/:id/replication/status", s.replicationStatusFH)
	indexes.Post("/:id/bulk", s.bulkIndexFH)
	indexes.Post("/:id/delete-by-query", s.deleteByQueryFH)
	indexes.Get("/:id/export", s.exportIndexFH)
	indexes.Get("/:id/docs/:docid", s.getDocumentFH)
	indexes.Patch("/:id/docs/:docid", s.patchDocumentFH)
	indexes.Get("/:id/stats", s.indexStatsFH)
	indexes.Get("/:id/plan", s.indexPlanFH)
	indexes.Get("/:id/schema", s.indexSchemaFH)
	indexes.Post("/:id/search", s.indexSearchFH)
	indexes.Post("/:id/count", s.indexCountFH)
	indexes.Get("/:id/lookup", s.indexLookupFH)
	indexes.Post("/:id/reload", s.indexReloadFH)
	indexes.Post("/:id/reload-async", s.indexReloadAsyncFH)
	indexes.Post("/:id/reload-file", s.reloadFileRouteFH)
	indexes.Post("/:id/reload-sql", s.indexReloadSQLFH)
	indexes.Post("/:id/reload-table", s.indexReloadTableFH)
	indexes.Post("/:id/snapshot", s.indexSnapshotFH)
	indexes.Put("/:id/docs/:docid", s.indexUpsertDocumentFH)
	indexes.Delete("/:id/docs/:docid", s.indexDeleteDocumentFH)
	indexes.Post("/:id/freeze", s.indexFreezeFH)
	indexes.Post("/:id/persist", s.indexPersistFH)
	indexes.Get("/:id/lookup-composite", s.indexCompositeLookupFH)
	indexes.Get("/:id/generations", s.indexGenerationsFH)
	indexes.Get("/:id/validate", s.indexValidateFH)
	indexes.Post("/:id/validate", s.indexValidateFH)
	indexes.Post("/:id/repair", s.indexRepairFH)
	indexes.Post("/:id/compact", s.indexCompactFH)
	indexes.Post("/:id/rebuild", s.indexRebuildFH)
}

// indexRebuildFH triggers a full partitioned rebuild of a disk-storage index
// from its configured datasource, in the background. Disk-storage indexes
// are served from partition catalogs rather than a live in-memory Index, so
// the older Reload/Freeze/Persist endpoints (which operate on mi.Index) do
// not apply to them; this is their equivalent. Progress is reported through
// the same Reloading/Progress fields GET /v1/indexes already exposes.
func (s *MultiServer) indexRebuildFH(c fh.Ctx) error {
	if !s.diskStorageEnabled() {
		return fhError(c, 400, errRebuildRequiresDiskStorage.Error())
	}
	id := strings.Clone(c.Param("id"))
	managed, ok := s.Manager.Managed(id)
	if !ok {
		return fhError(c, 404, "index not found")
	}
	if managed.Reloading {
		return fhError(c, 409, fmt.Sprintf("index %q is already rebuilding", id))
	}
	taskID := s.startTrackedTask(id, func(ctx context.Context) error {
		_, err := RebuildPartitionedIndex(ctx, s.Manager, s.DataDir, id)
		return err
	})
	s.recordAudit("index.rebuild", actorOf(c), id, "accepted")
	return c.Status(202).JSON(map[string]any{"ok": true, "index": id, "state": "rebuilding", "task_id": taskID})
}

// requireMemoryStorageFH rejects operations that act on a managed index's
// in-memory shadow Index. Every registered index gets one (Manager.Register
// always calls New()), but an index built through the partitioned disk-mode
// path (cmd/lookupx's BCL loader, via RebuildPartitionedIndex) never adds a
// single document to it — the real served data lives only in its partition
// catalog on disk. Letting reload/freeze/persist/etc. through for such an
// index would silently act on zero documents while reporting success.
// Storage=="disk" alone isn't a reliable signal: it is also used by plain
// in-memory indexes that persist a generation for restart recovery (see
// TestHTTPReloadPersistsForServerRestart), where mi.Index is the real,
// populated, served index and these operations are exactly correct. The
// precise signal is whether a partition catalog actually exists for this
// specific index; Rebuild is the equivalent action when it does.
func (s *MultiServer) requireMemoryStorageFH(c fh.Ctx, action string) error {
	if !s.diskStorageEnabled() {
		return nil
	}
	id := strings.Clone(c.Param("id"))
	if _, _, ok := s.partitionCatalogStats(id, Config{}); ok {
		return fhError(c, 400, fmt.Sprintf("%s applies only to memory-resident indexes; %q is served from a partition catalog, use rebuild instead", action, id))
	}
	return nil
}

func (s *MultiServer) requireManagerFH(c fh.Ctx) error {
	if s.Manager == nil {
		return fhError(c, 500, "manager required")
	}
	return c.Next()
}

func (s *MultiServer) healthFH(c fh.Ctx) error {
	if s.Manager == nil {
		return fhError(c, 500, "manager required")
	}
	return c.JSON(map[string]any{"ok": true, "indexes": len(s.Manager.List()), "storage": s.Storage})
}

func (s *MultiServer) metricsFH(c fh.Ctx) error {
	if s.Manager == nil {
		return fhError(c, 500, "manager required")
	}
	c.Type("text/plain; version=0.0.4")
	var b strings.Builder
	b.WriteString("# HELP lookupx_heap_bytes Heap bytes.\n# TYPE lookupx_heap_bytes gauge\n# HELP lookupx_goroutines Goroutines.\n# TYPE lookupx_goroutines gauge\n# HELP lookupx_partition_cache_bytes Partition cache bytes.\n# TYPE lookupx_partition_cache_bytes gauge\n# HELP lookupx_partition_cache_hits_total Cache hits.\n# TYPE lookupx_partition_cache_hits_total counter\n# HELP lookupx_partition_cache_misses_total Cache misses.\n# TYPE lookupx_partition_cache_misses_total counter\n# HELP lookupx_index_live_docs Live docs per index.\n# TYPE lookupx_index_live_docs gauge\n# HELP lookupx_index_terms Terms per index.\n# TYPE lookupx_index_terms gauge\n# HELP lookupx_index_last_indexed Last indexed rows.\n# TYPE lookupx_index_last_indexed gauge\n# HELP lookupx_auth_failures_total Auth failures.\n# TYPE lookupx_auth_failures_total counter\n# HELP lookupx_tasks_total Background tasks by status.\n# TYPE lookupx_tasks_total gauge\n# HELP lookupx_disk_bytes Data directory bytes (sampled).\n# TYPE lookupx_disk_bytes gauge\n")
	usage := readResourceUsage()
	fmt.Fprintf(&b, "lookupx_heap_bytes %d\nlookupx_heap_in_use_bytes %d\nlookupx_runtime_system_bytes %d\nlookupx_goroutines %d\n", usage.HeapBytes, usage.HeapInUseBytes, usage.SystemBytes, usage.Goroutines)
	cache := &servingPartitions
	cache.mu.Lock()
	fmt.Fprintf(&b, "lookupx_partition_cache_bytes %d\nlookupx_partition_cache_budget_bytes %d\nlookupx_partition_cache_entries %d\n", cache.bytes, cache.maxBytes, len(cache.entries))
	cache.mu.Unlock()
	fmt.Fprintf(&b, "lookupx_partition_cache_hits_total %d\nlookupx_partition_cache_misses_total %d\n", cache.hits.Load(), cache.misses.Load())
	for _, info := range s.indexListWithCatalogStats() {
		if ix, ok := s.Manager.Get(info.ID); ok {
			ix.writeMetrics(&b, info)
		}
		fmt.Fprintf(&b, "lookupx_index_live_docs{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), info.Stats.LiveDocs)
		fmt.Fprintf(&b, "lookupx_index_terms{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), info.Stats.Terms)
		fmt.Fprintf(&b, "lookupx_index_last_reload_ns{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), info.Latency.LastReloadNS)
		fmt.Fprintf(&b, "lookupx_index_last_indexed{index=\"%s\"} %d\n", escapeMetricLabel(info.ID), info.Latency.LastIndexed)
	}
	// Request-rate/error/duration metrics come from fh's own RED middleware
	// (wired in NewFHApp), which already tracks per-route histograms; this
	// handler only adds lookupx-specific index/cache gauges above.
	taskCounts := map[string]int{}
	for _, task := range s.Manager.Tasks().List() {
		taskCounts[string(task.Status)]++
	}
	for status, n := range taskCounts {
		fmt.Fprintf(&b, "lookupx_tasks_total{status=\"%s\"} %d\n", escapeMetricLabel(status), n)
	}
	fmt.Fprintf(&b, "lookupx_disk_bytes %d\n", dirSizeBytes(s.persistentStore().Root))
	if s.metrics != nil {
		b.WriteString(s.metrics.Prometheus())
	}
	return c.SendString(b.String())
}

func (s *MultiServer) listIndexesFH(c fh.Ctx) error { return c.JSON(s.indexListWithCatalogStats()) }

// Disk-backed indexing keeps only an empty schema/router Index in memory. Its
// counts come from the published catalog; reading them must not open partitions.
func (s *MultiServer) indexListWithCatalogStats() []ManagedIndexInfo {
	infos := s.Manager.List()
	if !s.diskStorageEnabled() {
		for i := range infos {
			infos[i].TermsKnown = true
		}
		return infos
	}
	for i := range infos {
		mi, ok := s.Manager.Managed(infos[i].ID)
		if !ok || mi.Index == nil {
			continue
		}
		stats, termsKnown, ok := s.partitionCatalogStats(infos[i].ID, mi.Config)
		if !ok {
			infos[i].TermsKnown = true
			continue
		}
		infos[i].Stats.Docs = stats.Docs
		infos[i].Stats.LiveDocs = stats.LiveDocs
		infos[i].Stats.DeletedDocs = stats.DeletedDocs
		infos[i].Stats.Terms = stats.Terms
		infos[i].TermsKnown = termsKnown
		infos[i].Partitioned = true
	}
	return infos
}

func (s *MultiServer) partitionCatalogStats(id string, cfg Config) (Stats, bool, bool) {
	path := filepath.Join(s.persistentStore().Root, cleanIndexID(id), "partitions.json")
	dataset, err := loadServingCatalog(path)
	if err != nil || len(dataset.Generations) == 0 {
		return Stats{}, false, false
	}
	stats := Stats{Fields: len(cfg.Schema.Fields), Segments: len(dataset.Generations), Shards: len(dataset.Generations)}
	termsKnown := true
	for _, man := range dataset.Generations {
		if man.Docs > uint64(^uint(0)>>1)-uint64(stats.Docs) {
			return Stats{}, false, false
		}
		stats.Docs += int(man.Docs)
		if man.Summary == nil || !man.Summary.TermsKnown {
			termsKnown = false
		} else {
			stats.Terms += man.Summary.Terms
		}
	}
	stats.LiveDocs = stats.Docs
	return stats, termsKnown, true
}

func (s *MultiServer) createIndexFH(c fh.Ctx) error {
	var req CreateIndexRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if !ValidIndexID(cleanIndexID(req.ID)) {
		return fhError(c, 400, "invalid index id")
	}
	cfg := req.Config
	if cfg.Schema.Fields == nil {
		switch strings.ToLower(req.Schema) {
		case "record", "tuple", "lookup", "":
			cfg.Schema = TupleLookupSchema()
		default:
			return fhError(c, 400, "schema required (use schema: record or provide config.schema.fields)")
		}
	}
	def := IndexDefinition{ID: req.ID, Config: cfg, BulkOptions: req.BulkOptions}
	var err error
	if req.Replace {
		_, err = s.Manager.Register(def)
	} else {
		_, err = s.Manager.CreateIndex(def)
	}
	if err != nil {
		if errors.Is(err, ErrIndexExists) {
			return fhError(c, 409, "index already exists")
		}
		return fhError(c, 400, err.Error())
	}
	s.recordAudit("index.create", actorOf(c), cleanIndexID(req.ID), "ok")
	return c.Status(201).JSON(map[string]any{"ok": true, "id": cleanIndexID(req.ID)})
}

func (s *MultiServer) deleteIndexFH(c fh.Ctx) error {
	var req struct {
		ID string `json:"id"`
	}
	if err := decodeJSONStrict(c, &req, true); err != nil {
		return fhError(c, 400, err.Error())
	}
	if req.ID == "" {
		req.ID = c.Query("id")
	}
	if !s.Manager.Remove(cleanIndexID(req.ID)) {
		return fhError(c, 404, "index not found")
	}
	s.recordAudit("index.delete", actorOf(c), cleanIndexID(req.ID), "ok")
	return c.JSON(map[string]any{"ok": true})
}

func (s *MultiServer) autoIndexFH(c fh.Ctx) error {
	var req AutoIndexRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if err := checkDatasourceEgress(req.Driver, req.DSN, s.AllowPrivateDatasources); err != nil {
		return fhError(c, 403, err.Error())
	}
	resp, err := s.autoCreateIndexFH(c.Context(), req)
	if err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	s.recordAudit("index.auto_create", actorOf(c), resp.ID, "ok")
	return c.Status(201).JSON(resp)
}

func (s *MultiServer) inferColumnsRouteFH(c fh.Ctx) error {
	var req sqlSampleRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if err := checkDatasourceEgress(req.Driver, req.DSN, s.AllowPrivateDatasources); err != nil {
		return fhError(c, 403, err.Error())
	}
	resp, err := s.inferColumnsFH(c.Context(), req)
	if err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	return c.JSON(resp)
}

func (s *MultiServer) listTasksFH(c fh.Ctx) error {
	pruneTasks(s.Manager.Tasks(), 200)
	return c.JSON(map[string]any{"tasks": s.Manager.Tasks().List()})
}
func (s *MultiServer) getTaskFH(c fh.Ctx) error {
	task, ok := s.Manager.Tasks().Get(c.Param("task"))
	if !ok {
		return fhError(c, 404, "task not found")
	}
	return c.JSON(task)
}
func (s *MultiServer) cancelTaskFH(c fh.Ctx) error {
	if _, ok := s.Manager.Tasks().Get(c.Param("task")); !ok {
		return fhError(c, 404, "task not found")
	}
	return c.JSON(map[string]any{"ok": s.Manager.Tasks().Cancel(c.Param("task"))})
}
func (s *MultiServer) planFH(c fh.Ctx) error {
	rows := int64(c.QueryInt("rows"))
	if rows <= 0 {
		rows = 1_000_000
	}
	id := c.Query("index")
	if id == "" {
		id = "index"
	}
	return c.JSON(PlanBillionRowDeployment(id, rows, DefaultBillionRowBudget()))
}

type indexFHHandler func(fh.Ctx, *Index, string) error

func (s *MultiServer) withIndexFH(c fh.Ctx, handler indexFHHandler) error {
	id := strings.Clone(c.Param("id"))
	ix, ok := s.Manager.Get(id)
	if !ok {
		return fhError(c, 404, "index not found")
	}
	return handler(c, ix, id)
}

func (s *MultiServer) indexStatsFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		mi, _ := s.Manager.Managed(id)
		stats := ix.Stats()
		termsKnown := true
		if s.diskStorageEnabled() {
			if catalogStats, known, ok := s.partitionCatalogStats(id, mi.Config); ok {
				stats, termsKnown = catalogStats, known
			}
		}
		return c.JSON(map[string]any{"id": id, "stats": stats, "terms_known": termsKnown, "latency": mi.Latency, "progress": mi.Progress, "resources": readResourceUsage(), "generation": mi.Generation, "reloading": mi.Reloading})
	})
}
func (s *MultiServer) indexSchemaFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		return c.JSON(map[string]any{"id": id, "fields": schemaFieldsWire(ix.SchemaFields()), "lookup_rules": ix.cfg.LookupRules})
	})
}
func (s *MultiServer) indexPlanFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, _ *Index, id string) error {
		rows := int64(c.QueryInt("rows"))
		if rows <= 0 {
			rows = 1_000_000
		}
		return c.JSON(PlanBillionRowDeployment(id, rows, DefaultBillionRowBudget()))
	})
}
func (s *MultiServer) indexSearchFH(c fh.Ctx) error { return s.withIndexFH(c, s.searchIndexFH) }
func (s *MultiServer) indexCountFH(c fh.Ctx) error  { return s.withIndexFH(c, s.countIndexFH) }
func (s *MultiServer) indexLookupFH(c fh.Ctx) error { return s.withIndexFH(c, s.lookupIndexFH) }
func (s *MultiServer) indexReloadFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "reload"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, _ *Index, id string) error {
		stats, err := s.Manager.Reload(c.Context(), id)
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		return s.writeReloadResultFH(c, c.Context(), id, stats)
	})
}
func (s *MultiServer) indexReloadAsyncFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "reload-async"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, _ *Index, id string) error {
		// Detach from the request context so returning the response does not
		// cancel the reload; the task manager owns cancellation.
		taskID := s.Manager.Tasks().StartReload(context.Background(), s.Manager, id)
		pruneTasks(s.Manager.Tasks(), 200)
		return c.Status(202).JSON(map[string]any{"task_id": taskID, "state": "queued"})
	})
}
func (s *MultiServer) reloadFileRouteFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "reload-file"); err != nil {
		return err
	}
	return s.reloadFileFH(c, strings.Clone(c.Param("id")))
}
func (s *MultiServer) indexReloadSQLFH(c fh.Ctx) error {
	id := strings.Clone(c.Param("id"))
	if err := s.requireMemoryStorageFH(c, "reload-sql"); err != nil {
		return err
	}
	var req SQLReloadRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if err := checkDatasourceEgress(req.Driver, req.DSN, s.AllowPrivateDatasources); err != nil {
		return fhError(c, 403, err.Error())
	}
	stats, err := s.reloadSQLRequest(c.Context(), id, req)
	if err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	s.recordAudit("index.reload_sql", actorOf(c), id, "ok")
	return s.writeReloadResultFH(c, c.Context(), id, stats)
}
func (s *MultiServer) indexReloadTableFH(c fh.Ctx) error {
	id := strings.Clone(c.Param("id"))
	if err := s.requireMemoryStorageFH(c, "reload-table"); err != nil {
		return err
	}
	var req SQLTableReloadRequest
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if err := checkDatasourceEgress(req.Driver, req.DSN, s.AllowPrivateDatasources); err != nil {
		return fhError(c, 403, err.Error())
	}
	stats, err := s.reloadTableRequest(c.Context(), id, req)
	if err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	s.recordAudit("index.reload_table", actorOf(c), id, "ok")
	return s.writeReloadResultFH(c, c.Context(), id, stats)
}
func (s *MultiServer) indexSnapshotFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "snapshot"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		var body struct {
			Path string `json:"path"`
		}
		if err := decodeJSONStrict(c, &body, true); err != nil {
			return fhError(c, 400, err.Error())
		}
		if body.Path == "" {
			body.Path = id + ".snapshot.json"
		}
		confined, err := confinePath(s.persistentStore().Root, body.Path)
		if err != nil {
			return fhError(c, 403, "snapshot path is outside the data directory")
		}
		if err := ix.SaveSnapshot(confined); err != nil {
			return fhError(c, 500, err.Error())
		}
		s.recordAudit("index.snapshot", actorOf(c), id, "ok")
		return c.JSON(map[string]any{"ok": true, "path": filepath.Base(confined)})
	})
}
func (s *MultiServer) indexUpsertDocumentFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "document upsert"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		id := strings.Clone(c.Param("docid"))
		var doc Document
		if err := decodeJSONStrict(c, &doc, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if key := c.Get("Idempotency-Key"); key != "" {
			if entry, ok := s.idempotency.get("upsert:" + c.Param("id") + ":" + id + ":" + key); ok {
				c.Type("application/json")
				return c.Status(entry.status).Send(entry.body)
			}
		}
		if err := ix.Upsert(id, doc); err != nil {
			return fhError(c, 400, err.Error())
		}
		body, _ := json.Marshal(map[string]any{"ok": true, "id": id})
		if key := c.Get("Idempotency-Key"); key != "" {
			s.idempotency.put("upsert:"+c.Param("id")+":"+id+":"+key, 200, body)
		}
		c.Type("application/json")
		return c.Send(body)
	})
}
func (s *MultiServer) indexDeleteDocumentFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "document delete"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		if _, ok := ix.Get(strings.Clone(c.Param("docid"))); !ok {
			return fhError(c, 404, "document not found")
		}
		if err := ix.Delete(strings.Clone(c.Param("docid"))); err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(map[string]any{"ok": true})
	})
}
func (s *MultiServer) indexFreezeFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "freeze"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		if err := ix.Freeze(); err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(map[string]any{"ok": true, "frozen": ix.IsFrozen()})
	})
}
func (s *MultiServer) indexPersistFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "persist"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		manifest, err := s.persistentStore().SaveIndex(c.Context(), id, ix)
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(manifest)
	})
}
func (s *MultiServer) indexCompositeLookupFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "composite lookup"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		groupID, _ := strconv.ParseUint(c.Query("group_id"), 10, 32)
		limit := (&Server{Index: ix}).sanitizeLimit(ParseIntDefault(c.Query("limit"), 20))
		_, hits := ix.SearchInto(SearchRequest{Query: TupleCompositeQuery{Term: c.Query("term"), GroupID: uint32(groupID), DateKey: c.Query("date_key")}, Limit: limit}, nil)
		return c.JSON(map[string]any{"hits": hits, "total": len(hits)})
	})
}
func (s *MultiServer) indexGenerationsFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "generations"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, _ *Index, id string) error {
		generations, err := s.persistentStore().ListGenerations(c.Context(), id)
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(map[string]any{"generations": generations})
	})
}
func (s *MultiServer) indexValidateFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		if s.diskStorageEnabled() {
			path := filepath.Join(s.persistentStore().Root, cleanIndexID(id), "partitions.json")
			dataset, err := LoadPartitionDataset(path)
			if err != nil {
				return fhError(c, 500, err.Error())
			}
			report := ValidatePartitionDataset(c.Context(), dataset, ix.cfg)
			return c.JSON(report)
		}
		report, err := ValidatePersistentIndex(c.Context(), s.persistentStore(), id, Config{})
		if err != nil && len(report.Issues) == 0 {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(report)
	})
}
func (s *MultiServer) indexRepairFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "repair"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, _ *Index, id string) error {
		manifest, report, err := RepairPersistentIndex(c.Context(), s.persistentStore(), id, Config{})
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(map[string]any{"manifest": manifest, "validation": report})
	})
}

// indexCompactFH both prunes old persisted generations on disk and rebuilds
// this index's in-memory vector ANN graphs, dropping nodes for deleted or
// expired documents. Without the latter, vector deletes never shrink the
// graph (Add has no corresponding Remove), so churn on a long-running vector
// index leaks memory and keeps biasing neighbor search forever.
func (s *MultiServer) indexCompactFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "compact"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		var policy GenerationPolicy
		if len(c.Body()) > 0 {
			if err := decodeJSONStrict(c, &policy, false); err != nil {
				return fhError(c, 400, err.Error())
			}
		}
		if err := ix.Compact(); err != nil {
			return fhError(c, 500, err.Error())
		}
		removed, err := CompactPersistentGenerations(c.Context(), s.persistentStore(), id, policy)
		if err != nil {
			return fhError(c, 500, err.Error())
		}
		return c.JSON(map[string]any{"removed": removed, "vectors_rebuilt": true})
	})
}

func (s *MultiServer) searchIndexFH(c fh.Ctx, ix *Index, id string) error {
	defer ix.queryMetrics.observe(c, time.Now())
	var q WireQuery
	if err := decodeJSONStrict(c, &q, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	limit := (&Server{Index: ix}).sanitizeLimit(q.Limit)
	if err := q.validate(ix, 0); err != nil {
		return fhError(c, 400, err.Error())
	}
	verbose := q.Verbose
	if raw := c.Query("verbose"); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			verbose = verbose || parsed
		}
	}
	withDocs := true
	if raw := c.Query("with_docs"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return fhError(c, 400, "invalid with_docs")
		}
		withDocs = parsed
	}
	started := time.Now()
	searchReq := q.toSearchRequest(limit, withDocs, verbose)
	// post_filter filters hits only; aggregations/facets are computed over
	// the unfiltered query and merged back below.
	var aggRes *Result
	if q.PostFilter != nil && q.wantsAggregates() {
		aggReq := searchReq
		aggReq.Limit = 1
		aggReq.Offset = 0
		if r, partitioned, err := s.searchPartitionCatalog(c.Context(), ix, id, aggReq); err != nil {
			return partitionSearchError(c, err)
		} else if partitioned {
			aggRes = &r
		} else {
			r2, _ := ix.SearchInto(aggReq, nil)
			aggRes = &r2
		}
		searchReq = q.postFilterRequest(searchReq)
	} else if q.PostFilter != nil {
		searchReq = q.postFilterRequest(searchReq)
	}
	res, partitioned, err := s.searchPartitionCatalog(c.Context(), ix, id, searchReq)
	if err != nil {
		return partitionSearchError(c, err)
	}
	var hits []Hit
	if partitioned {
		hits = res.Hits
	} else {
		if q.Cursor != "" {
			after, ok := decodeMemoryCursor(q.Cursor)
			if !ok {
				return fhError(c, 400, "invalid cursor")
			}
			searchReq.AfterDocID = after
		}
		res, hits = ix.SearchInto(searchReq, nil)
		if len(hits) == limit && len(hits) > 0 {
			res.NextCursor = encodeMemoryCursor(hits[len(hits)-1].DocID)
		}
	}
	if aggRes != nil {
		res.Facets = aggRes.Facets
		res.Aggregations = aggRes.Aggregations
	}
	latency := time.Since(started)
	LogKV("query_search", "request_id", requestIDOf(c), "index", id, "query", wireQueryShape(q), "limit", limit, "offset", q.Offset, "hits", len(hits), "total", res.Total, "latency", latency)
	response := resultResponse(res, latency, verbose)
	return c.JSON(response)
}
func (s *MultiServer) countIndexFH(c fh.Ctx, ix *Index, id string) error {
	defer ix.queryMetrics.observe(c, time.Now())
	var q WireQuery
	if err := decodeJSONStrict(c, &q, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	started := time.Now()
	if err := q.validate(ix, 0); err != nil {
		return fhError(c, 400, err.Error())
	}
	partitionResult, partitioned, err := s.searchPartitionCatalog(c.Context(), ix, id, SearchRequest{Query: q.ToQuery(), Limit: 1, countOnly: true})
	if err != nil {
		return partitionSearchError(c, err)
	}
	count := 0
	if partitioned {
		count = partitionResult.Total
	} else {
		count = ix.Count(q.ToQuery())
	}
	LogKV("query_count", "index", id, "query", wireQueryShape(q), "count", count, "latency", time.Since(started))
	return c.JSON(map[string]any{"count": count, "latency_ns": time.Since(started).Nanoseconds()})
}
func (s *MultiServer) lookupIndexFH(c fh.Ctx, ix *Index, id string) error {
	return s.lookupFH(c, ix, id)
}

func (s *MultiServer) lookupFH(c fh.Ctx, ix *Index, id string) error {
	defer ix.queryMetrics.observe(c, time.Now())
	verbose, _ := strconv.ParseBool(c.Query("verbose"))
	profile, _ := strconv.ParseBool(c.Query("profile"))
	var before ResourceUsage
	if profile {
		before = readResourceUsage()
	}
	rawURL, err := url.ParseRequestURI(c.OriginalURL())
	if err != nil {
		return fhError(c, 400, err.Error())
	}
	values, err := url.ParseQuery(rawURL.RawQuery)
	if err != nil {
		return fhError(c, 400, err.Error())
	}
	query, err := ix.compileLookupValues(values)
	if err != nil {
		return fhError(c, 400, err.Error())
	}
	withDocs := true
	if raw := values.Get("with_docs"); raw != "" {
		if withDocs, err = strconv.ParseBool(raw); err != nil {
			return fhError(c, 400, "invalid with_docs")
		}
	}
	opts := WireQuery{Cursor: values.Get("cursor")}
	for _, field := range strings.Split(values.Get("projection"), ",") {
		if field = strings.TrimSpace(field); field != "" {
			opts.Projection = append(opts.Projection, field)
		}
	}
	for key, dest := range map[string]*int{"limit": &opts.Limit, "offset": &opts.Offset} {
		if raw := values.Get(key); raw != "" {
			if *dest, err = strconv.Atoi(raw); err != nil {
				return fhError(c, 400, "invalid "+key)
			}
		}
	}
	if err := opts.validate(ix, 0); err != nil {
		return fhError(c, 400, err.Error())
	}
	limit := (&Server{Index: ix}).sanitizeLimit(opts.Limit)
	started := time.Now()
	searchReq := SearchRequest{Query: query, Projection: opts.Projection, Cursor: opts.Cursor, Profile: profile, Limit: limit, Offset: opts.Offset, WithDocs: withDocs, SkipTotal: !verbose}
	result, partitioned, err := s.searchPartitionCatalog(c.Context(), ix, id, searchReq)
	if err != nil {
		return partitionSearchError(c, err)
	}
	var hits []Hit
	if partitioned {
		hits = result.Hits
	} else {
		if opts.Cursor != "" {
			after, ok := decodeMemoryCursor(opts.Cursor)
			if !ok {
				return fhError(c, 400, "invalid cursor")
			}
			searchReq.AfterDocID = after
		}
		result, hits = ix.SearchInto(searchReq, nil)
		if len(hits) == limit && len(hits) > 0 {
			result.NextCursor = encodeMemoryCursor(hits[len(hits)-1].DocID)
		}
	}
	latency := time.Since(started)
	fields := make([]string, 0, len(values))
	for key := range values {
		fields = append(fields, key)
	}
	sort.Strings(fields)
	LogKV("query_lookup", "index", id, "filters", strings.Join(fields, ","), "limit", limit, "hits", len(hits), "total", result.Total, "latency", time.Since(started))
	response := resultResponse(result, latency, verbose)
	if profile {
		response["resources"] = usageDelta(before, readResourceUsage())
	}
	return c.JSON(response)
}

// searchPartitionCatalog serves a completed low-memory partition build when
// the manager has no complete in-memory generation.
// The cold path bounds decoded partitions to the process-wide search worker cap.
func (s *MultiServer) searchPartitionCatalog(ctx context.Context, ix *Index, id string, req SearchRequest) (Result, bool, error) {
	if s == nil || ix == nil {
		return Result{}, false, nil
	}
	s.Manager.mu.RLock()
	managed := s.Manager.indexes[cleanIndexID(id)]
	preferMemory := managed != nil && (!managed.Reloading || managed.Generation > 1)
	s.Manager.mu.RUnlock()
	if preferMemory {
		ix.mu.RLock()
		hasRows := ix.nextDocID > 1
		ix.mu.RUnlock()
		if hasRows {
			return Result{}, false, nil
		}
	}
	catalogPath := filepath.Join(s.persistentStore().Root, cleanIndexID(id), "partitions.json")
	dataset, err := loadServingCatalog(catalogPath)
	if errors.Is(err, os.ErrNotExist) {
		return Result{}, false, nil
	}
	if err != nil {
		return Result{}, true, fmt.Errorf("load partition catalog: %w", err)
	}
	if len(dataset.Generations) == 0 {
		return Result{Hits: []Hit{}}, true, nil
	}
	root := strings.TrimSpace(dataset.Root)
	if root == "" {
		root = s.persistentStore().Root
	}
	var store PersistentStore = FileSegmentStore{Root: root}
	if strings.EqualFold(dataset.Generations[0].Format, string(LayoutMMapParts)) {
		store = FileMMapSegmentStore{Root: root}
	}
	req.signatures = ix.servingSignatures()
	result, err := SearchPartitionedPersistentResult(ctx, store, dataset.Generations, ix.cfg, req, nil)
	if errors.Is(err, os.ErrNotExist) && ctx.Err() == nil {
		// A replacement may be published and its old directories cleaned after
		// this request read the previous catalog but before a cold open. Retry
		// once against the new complete catalog; already-mapped leases stay valid.
		if fresh, loadErr := loadServingCatalog(catalogPath); loadErr == nil && fresh.BuildID != dataset.BuildID {
			freshRoot := strings.TrimSpace(fresh.Root)
			if freshRoot == "" {
				freshRoot = s.persistentStore().Root
			}
			var freshStore PersistentStore = FileSegmentStore{Root: freshRoot}
			if len(fresh.Generations) > 0 && strings.EqualFold(fresh.Generations[0].Format, string(LayoutMMapParts)) {
				freshStore = FileMMapSegmentStore{Root: freshRoot}
			}
			result, err = SearchPartitionedPersistentResult(ctx, freshStore, fresh.Generations, ix.cfg, req, nil)
		}
	}
	if err != nil {
		return Result{}, true, err
	}
	return result, true, nil
}

func partitionSearchError(c fh.Ctx, err error) error {
	status := 500
	if errors.Is(err, ErrInvalidCursor) || errors.Is(err, ErrPartitionedSearchUnsupported) {
		status = 400
	}
	return fhError(c, status, err.Error())
}

// hitResponse keeps the common lookup payload compact: hits are document
// records directly. Verbose mode adds Hit metadata and aggregate diagnostics.
func hitResponse(hits []Hit, total int, latency time.Duration, verbose bool) map[string]any {
	if !verbose && len(hits) > 0 && hits[0].Doc == nil {
		return map[string]any{"hits": hits}
	}
	if verbose {
		return map[string]any{"hits": hits, "total": total, "latency_ns": latency.Nanoseconds()}
	}
	records := make([]Document, 0, len(hits))
	for _, hit := range hits {
		records = append(records, hit.Doc)
	}
	return map[string]any{"hits": records}
}

func (s *MultiServer) reloadFileFH(c fh.Ctx, id string) error {
	fields := make(map[string]string)
	var uploadPath, filename string
	err := fh.StreamMultipart(c, fh.MultipartStreamOptions{
		MaxParts: 32, MaxFieldBytes: 1 << 20,
		MaxFileBytes: maxIndexUploadBytes, MaxTotalBytes: maxIndexUploadBytes + (64 << 20),
	}, func(part fh.MultipartStreamPart) error {
		if part.FieldName != "file" || part.FileName == "" {
			value, err := io.ReadAll(io.LimitReader(part.Reader, (1<<20)+1))
			if err != nil {
				return err
			}
			if len(value) > 1<<20 {
				return fmt.Errorf("multipart field exceeds 1 MiB")
			}
			fields[part.FieldName] = string(value)
			return nil
		}
		if uploadPath != "" {
			return fmt.Errorf("only one file is allowed")
		}
		tmpDir := filepath.Join(s.persistentStore().Root, "tmp")
		_ = os.MkdirAll(tmpDir, 0o700)
		file, err := os.CreateTemp(tmpDir, "lookupx-upload-*")
		if err != nil {
			return err
		}
		uploadPath = file.Name()
		filename = filepath.Base(part.FileName)
		written, copyErr := io.Copy(file, io.LimitReader(part.Reader, maxIndexUploadBytes+1))
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		if written > maxIndexUploadBytes {
			return fmt.Errorf("file exceeds the %d MiB upload limit", maxIndexUploadBytes>>20)
		}
		return nil
	})
	if err != nil {
		if uploadPath != "" {
			_ = os.Remove(uploadPath)
		}
		return fhError(c, 400, fmt.Sprintf("read upload form: %v", err))
	}
	if uploadPath == "" {
		return fhError(c, 400, "file is required")
	}
	defer os.Remove(uploadPath)
	format := strings.ToLower(strings.TrimSpace(fields["format"]))
	if format == "" || format == "auto" {
		format = strings.TrimPrefix(strings.ToLower(filepath.Ext(filename)), ".")
	}
	batchSize, _ := strconv.Atoi(strings.TrimSpace(fields["batch_size"]))
	stats, err := s.reloadFilePath(c.Context(), id, uploadPath, format, strings.TrimSpace(fields["id_field"]), strings.TrimSpace(fields["sheet"]), batchSize)
	if err != nil {
		return fhError(c, 400, err.Error())
	}
	s.recordAudit("index.reload_file", actorOf(c), id, "ok")
	return s.writeReloadResultFH(c, c.Context(), id, stats)
}

func (s *MultiServer) writeReloadResultFH(c fh.Ctx, ctx context.Context, id string, stats BulkStats) error {
	result := map[string]any{"ok": true, "stats": stats, "storage": "memory"}
	if s.diskStorageEnabled() {
		manifest, err := s.persistManagedIndex(ctx, id)
		if err != nil {
			return fhError(c, 500, "indexed but persistence failed: "+err.Error())
		}
		result["storage"] = "disk"
		result["manifest"] = manifest
	}
	return c.JSON(result)
}

func (s *MultiServer) inferColumnsFH(ctx context.Context, req sqlSampleRequest) (InferColumnsResponse, error) {
	req.DataDir = s.DataDir
	req.AllowPrivate = s.AllowPrivateDatasources
	db, cols, err := connectAndSample(ctx, req)
	if err != nil {
		return InferColumnsResponse{}, err
	}
	_ = db.Close()
	return InferColumnsResponse{Columns: autoColumnsWire(cols)}, nil
}

func (s *MultiServer) autoCreateIndexFH(ctx context.Context, req AutoIndexRequest) (AutoIndexResponse, error) {
	id := cleanIndexID(req.ID)
	if id == "" {
		return AutoIndexResponse{}, fmt.Errorf("id required")
	}
	req.sqlSampleRequest.DataDir = s.DataDir
	req.sqlSampleRequest.AllowPrivate = s.AllowPrivateDatasources
	db, cols, err := connectAndSample(ctx, req.sqlSampleRequest)
	if err != nil {
		return AutoIndexResponse{}, err
	}
	defer db.Close()
	ix, err := New(Config{Schema: AutoSchema(cols), InitialCapacity: 1024})
	if err != nil {
		return AutoIndexResponse{}, err
	}
	if err := s.Manager.AddIndex(id, ix); err != nil {
		_ = ix.Close()
		return AutoIndexResponse{}, err
	}
	return AutoIndexResponse{ID: id, Fields: schemaFieldsWire(ix.SchemaFields()), Columns: autoColumnsWire(cols)}, nil
}

func actorOf(c fh.Ctx) string {
	if v, ok := c.Locals("api_user").(string); ok && v != "" {
		return v
	}
	return "admin"
}

func upstreamStatus(err error) int {
	if errors.Is(err, ErrEgressDenied) || errors.Is(err, ErrPathOutsideData) {
		return 403
	}
	if errors.Is(err, ErrIndexExists) {
		return 409
	}
	if errors.Is(err, ErrIndexNotFound) {
		return 404
	}
	msg := strings.ToLower(err.Error())
	for _, hint := range []string{"connect", "dial", "connection refused", "timeout", "no such host", "driver", "dsn", "sql", "query", "table", "column"} {
		if strings.Contains(msg, hint) {
			// Validation-shaped SQL errors stay 400; connection failures 502.
			if strings.Contains(msg, "connect") || strings.Contains(msg, "dial") || strings.Contains(msg, "connection refused") || strings.Contains(msg, "no such host") {
				return 502
			}
			return 400
		}
	}
	return 400
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}

// pruneTasks caps retained finished tasks (retention policy).
func pruneTasks(tm *TaskManager, keep int) {
	if tm == nil {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if len(tm.tasks) <= keep {
		return
	}
	type entry struct {
		id string
		at time.Time
	}
	var finished []entry
	for id, task := range tm.tasks {
		if task.Status == TaskSucceeded || task.Status == TaskFailed || task.Status == TaskCancelled {
			finished = append(finished, entry{id, task.FinishedAt})
		}
	}
	sort.Slice(finished, func(i, j int) bool { return finished[i].at.Before(finished[j].at) })
	for len(tm.tasks) > keep && len(finished) > 0 {
		delete(tm.tasks, finished[0].id)
		delete(tm.cancels, finished[0].id)
		finished = finished[1:]
	}
}

// startTrackedTask runs fn as a cancellable, observable background task.
func (s *MultiServer) startTrackedTask(indexID string, fn func(context.Context) error) string {
	tm := s.Manager.Tasks()
	ctx, cancel := context.WithCancel(context.Background())
	tm.mu.Lock()
	tm.seq++
	id := fmt.Sprintf("task-%d", tm.seq)
	tm.tasks[id] = &TaskInfo{ID: id, IndexID: indexID, Status: TaskQueued}
	tm.cancels[id] = cancel
	tm.mu.Unlock()
	go func() {
		tm.update(id, func(t *TaskInfo) { t.Status = TaskRunning; t.StartedAt = time.Now() })
		err := fn(ctx)
		tm.mu.Lock()
		defer tm.mu.Unlock()
		delete(tm.cancels, id)
		task := tm.tasks[id]
		if task == nil {
			return
		}
		task.FinishedAt = time.Now()
		switch {
		case err == nil:
			task.Status = TaskSucceeded
		case ctx.Err() != nil:
			task.Status = TaskCancelled
			task.Error = "cancelled"
		default:
			task.Status = TaskFailed
			task.Error = redactSecrets(err.Error())
		}
	}()
	pruneTasks(tm, 200)
	return id
}

func (s *MultiServer) readyzFH(c fh.Ctx) error {
	if s.Manager == nil {
		return fhError(c, 503, "manager required")
	}
	if s.Ready != nil && !s.Ready() {
		return fhError(c, 503, "indexes are still loading")
	}
	for _, info := range s.Manager.List() {
		if info.Reloading && info.Generation <= 1 && info.Stats.LiveDocs == 0 {
			// First build still loading with nothing to serve.
			return fhError(c, 503, "indexes are still loading")
		}
	}
	return c.JSON(map[string]any{"ok": true, "ready": true, "indexes": len(s.Manager.List())})
}

func (s *MultiServer) getIndexFH(c fh.Ctx) error {
	id := strings.Clone(c.Param("id"))
	mi, ok := s.Manager.Managed(id)
	if !ok {
		return fhError(c, 404, "index not found")
	}
	stats := mi.Index.Stats()
	termsKnown := true
	if s.diskStorageEnabled() {
		if catalogStats, known, ok := s.partitionCatalogStats(mi.ID, mi.Config); ok {
			stats, termsKnown = catalogStats, known
		}
	}
	return c.JSON(map[string]any{
		"id": mi.ID, "generation": mi.Generation, "reloading": mi.Reloading,
		"closed": s.Manager.IsClosed(mi.ID), "stats": stats, "terms_known": termsKnown,
		"latency": mi.Latency, "progress": mi.Progress,
		"fields": schemaFieldsWire(mi.Index.SchemaFields()),
	})
}

func (s *MultiServer) deleteIndexByIDFH(c fh.Ctx) error {
	id := cleanIndexID(c.Param("id"))
	if s.Manager.DeleteAlias(id) {
		s.recordAudit("alias.delete", actorOf(c), id, "ok")
		return c.JSON(map[string]any{"ok": true, "alias_deleted": id})
	}
	if !s.Manager.Remove(id) {
		return fhError(c, 404, "index not found")
	}
	s.recordAudit("index.delete", actorOf(c), id, "ok")
	return c.JSON(map[string]any{"ok": true})
}

func (s *MultiServer) closeIndexFH(c fh.Ctx) error {
	if !s.Manager.CloseIndex(c.Param("id")) {
		return fhError(c, 404, "index not found")
	}
	s.recordAudit("index.close", actorOf(c), c.Param("id"), "ok")
	return c.JSON(map[string]any{"ok": true, "closed": true})
}

func (s *MultiServer) openIndexFH(c fh.Ctx) error {
	if !s.Manager.OpenIndex(c.Param("id")) {
		return fhError(c, 404, "index not found")
	}
	s.recordAudit("index.open", actorOf(c), c.Param("id"), "ok")
	return c.JSON(map[string]any{"ok": true, "closed": false})
}

func (s *MultiServer) reindexFH(c fh.Ctx) error {
	var req struct {
		Target string `json:"target"`
	}
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if !ValidIndexID(cleanIndexID(req.Target)) {
		return fhError(c, 400, "invalid target index id")
	}
	if err := s.Manager.CloneIndex(c.Param("id"), req.Target); err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	s.recordAudit("index.reindex", actorOf(c), c.Param("id")+"->"+req.Target, "ok")
	return c.Status(201).JSON(map[string]any{"ok": true, "source": c.Param("id"), "target": cleanIndexID(req.Target)})
}

func (s *MultiServer) listAliasesFH(c fh.Ctx) error {
	return c.JSON(map[string]any{"aliases": s.Manager.ListAliases()})
}

func (s *MultiServer) putAliasFH(c fh.Ctx) error {
	var req struct {
		Index string `json:"index"`
	}
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	alias := cleanIndexID(c.Param("alias"))
	if err := s.Manager.SetAlias(alias, req.Index); err != nil {
		return fhError(c, upstreamStatus(err), err.Error())
	}
	s.recordAudit("alias.put", actorOf(c), alias+"->"+req.Index, "ok")
	return c.JSON(map[string]any{"ok": true, "alias": alias, "index": cleanIndexID(req.Index)})
}

func (s *MultiServer) deleteAliasFH(c fh.Ctx) error {
	if !s.Manager.DeleteAlias(c.Param("alias")) {
		return fhError(c, 404, "alias not found")
	}
	s.recordAudit("alias.delete", actorOf(c), c.Param("alias"), "ok")
	return c.JSON(map[string]any{"ok": true})
}

func (s *MultiServer) auditLogFH(c fh.Ctx) error {
	return c.JSON(map[string]any{"audit": s.auditEntries()})
}

func (s *MultiServer) analyzeIndexFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		var body struct {
			Field string `json:"field"`
			Text  string `json:"text"`
		}
		if err := decodeJSONStrict(c, &body, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if body.Field != "" {
			if _, ok := ix.cfg.Schema.Fields[body.Field]; !ok {
				return fhError(c, 400, "unknown field")
			}
		}
		return c.JSON(map[string]any{"tokens": ix.Analyze(body.Field, body.Text)})
	})
}

func (s *MultiServer) suggestIndexFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		var body struct {
			Field string `json:"field"`
			Text  string `json:"text"`
			Limit int    `json:"limit,omitempty"`
		}
		if err := decodeJSONStrict(c, &body, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if body.Field != "" {
			if _, ok := ix.cfg.Schema.Fields[body.Field]; !ok {
				return fhError(c, 400, "unknown field")
			}
		}
		return c.JSON(map[string]any{"suggestions": suggestTerms(ix, body.Field, body.Text, body.Limit)})
	})
}

func (s *MultiServer) getDocumentFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		doc, ok := ix.Get(strings.Clone(c.Param("docid")))
		if !ok {
			return fhError(c, 404, "document not found")
		}
		return c.JSON(map[string]any{"id": c.Param("docid"), "doc": doc})
	})
}

func (s *MultiServer) patchDocumentFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "document update"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		id := strings.Clone(c.Param("docid"))
		existing, ok := ix.Get(id)
		if !ok {
			return fhError(c, 404, "document not found")
		}
		var patch Document
		if err := decodeJSONStrict(c, &patch, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		// Accept {"doc":{...}} wrapper too.
		if inner, ok := patch["doc"].(map[string]any); ok && len(patch) == 1 {
			patch = Document(inner)
		}
		for k, v := range patch {
			existing[k] = v
		}
		if err := ix.Upsert(id, existing); err != nil {
			return fhError(c, 400, err.Error())
		}
		return c.JSON(map[string]any{"ok": true, "id": id, "doc": existing})
	})
}

func (s *MultiServer) bulkIndexFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "bulk ingest"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		if key := c.Get("Idempotency-Key"); key != "" {
			if entry, ok := s.idempotency.get("bulk:" + id + ":" + key); ok {
				c.Type("application/json")
				return c.Status(entry.status).Send(entry.body)
			}
		}
		result, status, err := applyBulkNDJSON(c.Context(), ix, c.Body())
		if err != nil {
			return fhError(c, status, err.Error())
		}
		body, _ := json.Marshal(result)
		if key := c.Get("Idempotency-Key"); key != "" {
			s.idempotency.put("bulk:"+id+":"+key, 200, body)
		}
		s.recordAudit("index.bulk", actorOf(c), id, "ok")
		c.Type("application/json")
		return c.Send(body)
	})
}

func (s *MultiServer) deleteByQueryFH(c fh.Ctx) error {
	if err := s.requireMemoryStorageFH(c, "delete-by-query"); err != nil {
		return err
	}
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, id string) error {
		var q WireQuery
		if err := decodeJSONStrict(c, &q, false); err != nil {
			return fhError(c, 400, err.Error())
		}
		if err := q.validate(ix, 0); err != nil {
			return fhError(c, 400, err.Error())
		}
		deleted := 0
		after := DocID(0)
		for {
			_, hits := ix.SearchInto(SearchRequest{Query: q.ToQuery(), Limit: 1000, AfterDocID: after}, nil)
			if len(hits) == 0 {
				break
			}
			for _, h := range hits {
				after = h.DocID
				if h.ID != "" {
					if err := ix.Delete(h.ID); err == nil {
						deleted++
					}
				}
			}
			if len(hits) < 1000 {
				break
			}
		}
		s.recordAudit("index.delete_by_query", actorOf(c), id, "ok")
		return c.JSON(map[string]any{"ok": true, "deleted": deleted})
	})
}

func (s *MultiServer) exportIndexFH(c fh.Ctx) error {
	return s.withIndexFH(c, func(c fh.Ctx, ix *Index, _ string) error {
		limit := ParseIntDefault(c.Query("limit"), 10000)
		if limit <= 0 || limit > 100000 {
			return fhError(c, 400, "limit must be between 1 and 100000")
		}
		c.Type("application/x-ndjson")
		pr, pw := io.Pipe()
		go func() {
			defer pw.Close()
			enc := json.NewEncoder(pw)
			after := DocID(0)
			sent := 0
			for sent < limit {
				page := 1000
				if limit-sent < page {
					page = limit - sent
				}
				_, hits := ix.SearchInto(SearchRequest{Query: MatchAll{}, Limit: page, AfterDocID: after, WithDocs: true}, nil)
				if len(hits) == 0 {
					break
				}
				for _, h := range hits {
					after = h.DocID
					if err := enc.Encode(map[string]any{"_id": h.ID, "doc": h.Doc}); err != nil {
						return
					}
					sent++
				}
				if len(hits) < page {
					break
				}
			}
		}()
		return c.SendStream(pr)
	})
}

func (s *MultiServer) msearchFH(c fh.Ctx) error {
	var req struct {
		Searches []struct {
			Index string    `json:"index"`
			Query WireQuery `json:"query"`
		} `json:"searches"`
	}
	if err := decodeJSONStrict(c, &req, false); err != nil {
		return fhError(c, 400, err.Error())
	}
	if len(req.Searches) == 0 || len(req.Searches) > 64 {
		return fhError(c, 400, "searches must contain 1-64 entries")
	}
	allowedIndexes, _ := c.Locals("api_user_indexes").([]string)
	results := make([]any, 0, len(req.Searches))
	for _, search := range req.Searches {
		if len(allowedIndexes) > 0 {
			allowed := false
			for _, allowedID := range allowedIndexes {
				if allowedID == "*" || allowedID == s.Manager.ResolveID(search.Index) {
					allowed = true
					break
				}
			}
			if !allowed {
				results = append(results, map[string]any{"index": search.Index, "error": map[string]any{"code": "forbidden", "message": "index not allowed for this API key"}})
				continue
			}
		}
		ix, ok := s.Manager.Get(search.Index)
		if !ok {
			results = append(results, map[string]any{"index": search.Index, "error": map[string]any{"code": "not_found", "message": "index not found"}})
			continue
		}
		if err := search.Query.validate(ix, 0); err != nil {
			results = append(results, map[string]any{"index": search.Index, "error": map[string]any{"code": "bad_request", "message": safeErrorMessage(400, err.Error())}})
			continue
		}
		limit := (&Server{Index: ix}).sanitizeLimit(search.Query.Limit)
		mreq := search.Query.toSearchRequest(limit, true, true)
		var mAgg *Result
		if search.Query.PostFilter != nil && search.Query.wantsAggregates() {
			aggReq := mreq
			aggReq.Limit = 1
			aggReq.Offset = 0
			r2, _ := ix.SearchInto(aggReq, nil)
			mAgg = &r2
			mreq = search.Query.postFilterRequest(mreq)
		} else if search.Query.PostFilter != nil {
			mreq = search.Query.postFilterRequest(mreq)
		}
		res, hits := ix.SearchInto(mreq, nil)
		_ = hits
		if mAgg != nil {
			res.Facets = mAgg.Facets
			res.Aggregations = mAgg.Aggregations
		}
		entry := map[string]any{"index": search.Index, "total": res.Total, "hits": res.Hits, "facets": res.Facets}
		if len(res.Aggregations) > 0 {
			entry["aggregations"] = res.Aggregations
		}
		if res.NextSearchAfter != "" {
			entry["next_search_after"] = res.NextSearchAfter
		}
		results = append(results, entry)
	}
	return c.JSON(map[string]any{"results": results})
}

func (s *MultiServer) openAPIFH(c fh.Ctx) error {
	c.Type("application/json")
	return c.Send([]byte(openAPISpecJSON))
}
