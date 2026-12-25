# HTTP API

Base URL in examples: `http://127.0.0.1:8089` (loopback by default).
Authenticate with an API key (`X-API-Key: ...` or `Authorization: Bearer ...`)
or a browser session. Scopes: `search:read` (search/inspect),
`docs:write` (document mutations, bulk, delete-by-query, percolator
registration), `index:admin` (index lifecycle), `datasource:admin`
(DSN-accepting reload/infer endpoints). `/healthz` and `/readyz` are
unauthenticated; `/health` and `/metrics` require auth. The machine-readable
spec is served at `/openapi.json` (also `docs/openapi.json` in the repo).
Client SDKs: `sdk/go`, `sdk/typescript`, `sdk/python`.

Errors: `{"ok":false,"status":400,"error":{"code":"bad_request","message":"...","request_id":"..."}}`.
Unknown query types, unknown fields, and unknown JSON keys are rejected
with 400 — nothing is silently ignored.

## Indexes and documents

| Method | Path | Scope | Purpose |
|---|---|---|---|
| GET | `/v1/indexes` | search:read | list indexes with stats/progress |
| POST | `/v1/indexes` | index:admin | create index (201; 409 if exists unless `"replace":true`) |
| DELETE | `/v1/indexes/{id}` | index:admin | delete index |
| GET | `/v1/indexes/{id}` | search:read | index detail |
| POST | `/v1/indexes/{id}/close` · `/open` | index:admin | close/open |
| POST | `/v1/indexes/{id}/clone` · `/reindex` | index:admin | clone/reindex |
| PUT | `/v1/indexes/{id}/docs/{docid}` | docs:write | upsert document |
| GET | `/v1/indexes/{id}/docs/{docid}` | search:read | get document |
| PATCH | `/v1/indexes/{id}/docs/{docid}` | docs:write | partial merge |
| DELETE | `/v1/indexes/{id}/docs/{docid}` | docs:write | delete document |
| POST | `/v1/indexes/{id}/bulk` | docs:write | NDJSON bulk (see below) |
| POST | `/v1/indexes/{id}/delete-by-query` | docs:write | delete by WireQuery |
| GET | `/v1/indexes/{id}/export` | search:read | NDJSON export |

Create with a schema:

```bash
curl -X POST http://127.0.0.1:8089/v1/indexes -H "X-API-Key: $KEY" \
  -H 'Content-Type: application/json' -d '{
  "id": "products",
  "config": {"schema": {"fields": {
    "title":    {"kind": "text", "indexed": true, "stored": true, "lowercase": true, "phrase": true},
    "category": {"kind": "keyword", "indexed": true, "stored": true, "lowercase": true, "facetable": true},
    "price":    {"kind": "float", "indexed": true, "stored": true, "sortable": true},
    "location": {"kind": "geo", "indexed": true, "stored": true}
  }}}}'
```

Bulk NDJSON lines: `{"_id":"p1","doc":{...}}` (upsert),
`{"index":{"_id":"p1"}}` + doc line, `{"update":{"_id":"p1"}}` +
`{"doc":{partial}}`, `{"delete":{"_id":"p1"}}`. Response carries per-item
results (`indexed`/`deleted`/`failed`/`items`); `Idempotency-Key` is honoured.

## Search

`POST /v1/indexes/{id}/search` (also `/count`, `/v1/msearch` with
`{"searches":[{"index":"...","query":{...}}]}`).

```bash
curl -X POST http://127.0.0.1:8089/v1/indexes/products/search \
  -H "X-API-Key: $KEY" -H 'Content-Type: application/json' -d '{
  "type": "bool",
  "must":   [{"type": "multi_match", "fields": ["title"], "text": "wireless keyboard"}],
  "filter": [{"type": "range", "field": "price", "lte": 150}],
  "facets": ["category"],
  "aggregations": [{"name": "by_category", "field": "category", "type": "terms"}],
  "highlight": {"fields": ["title"]},
  "explain": true, "verbose": true, "limit": 10}'
```

Response: `{total, hits:[{doc_id, score, doc, explanation?, highlights?}],
facets?, aggregations?, next_cursor?, next_search_after?, collapsed_total?,
latency_ns}`. `verbose:true` includes total/facets/aggregations.

### Query types (`type`)

| Type | Key fields | Notes |
|---|---|---|
| `match_all` / `match_none` | — | |
| `term` / `terms` | `field`, `value` / `values` | exact; BM25-ranked on text fields |
| `prefix` / `suffix` / `contains` | `field`, `value` | contains is substring-verified |
| `fuzzy` | `field`, `value`, `distance`, `limit_terms` | |
| `fuzzy_match` | `field`, `value`, `distance`, `auto`, `prefix_length`, `no_transpositions` | AUTO distance like Lucene |
| `phrase` / `proximity` | `field`, `value`/`values`, `slop`, `ordered` | total-slop semantics |
| `range` | `field`, `gte`/`gt`/`lte`/`lt` | |
| `exists` / `missing` | `field` | |
| `match` | `field`, `text`, `operator` (`or`/`and`), `min_should_match(_percent)`, `boost` | analyzed at query time |
| `multi_match` | `fields`, `text`, `match_type` (`best_fields`/`most_fields`/`cross_fields`/`phrase`), `field_boosts`, `operator`, `boost` | |
| `query_string` | `field` or `fields`, `query_text` | `field:term`, `+req`, `-excl`, `"phrase"`, `prefix*`, `fuzzy~`, `term^boost`, `AND/OR/NOT` |
| `bool` | `must`, `should`, `filter`, `must_not`, `min_should_match(_percent)` | Lucene should semantics |
| `and` / `or` | `must` / `should` | shorthand |
| `wildcard` | `field`, `pattern` (`*`, `?`) | dictionary scan, capped |
| `regexp` | `field`, `pattern` | anchored to whole term |
| `geo_distance` | `field`, `lat`, `lon`, `radius_km` | |
| `geo_bbox` | `field`, `min_lat`, `max_lat`, `min_lon`, `max_lon` | |
| `constant_score` | `inner`, `score` | |
| `dis_max` | `queries`, `tie_breaker`, `boost` | |
| `boosting` | `positive`, `negative`, `negative_boost` (0–1) | demotes, never excludes |
| `function_score` | `inner`, `field`, `modifier` (`field_value_factor`/`decay`), `factor`, `origin`, `scale` | |
| `more_like_this` | `fields`, `doc` or `like_id`, `max_terms` | |
| `boost` | `inner`, `boost` | score multiplier wrapper |
| `vector` | `field`, `vector`, `k`, `metric`, `ef_search`, `oversample`, `exact`, `filter` | ANN + optional filter clauses |
| `cidr` / `domain_wildcard` / `compound` / `simple` | `field`, `value` / `fields`+`values` | lookup-oriented |

| `span_term` | `field`, `value` | |
| `span_near` | `queries` (span clauses), `slop`, `ordered` | Lucene slop semantics |
| `span_or` | `queries` | |
| `span_not` | `positive`, `negative`, `params.pre/post` | |
| `intervals` | `field`, `params.match{query,max_gaps,ordered}` or `params.all_of/any_of{intervals:[...]}` | |
| `terms_set` | `field`, `values`, `min_should_match` or `params.minimum_should_match_field` | |
| `rank_feature` | `field`, `params.function` (`saturation`/`log`/`sigmoid`), `params.pivot/scaling_factor/exp` | |
| `sparse_vector` | `field`, `params.query_vector` (term→weight), `params.min_score` | |
| `nested` | `params.path`, `inner`, `params.score_mode` | same-object binding |
| `has_child` / `has_parent` | `inner`, `params.type/parent_type/min_children/max_children` | join-field convention |

Extension types registered in-process via `RegisterWireQueryType` are
also accepted by name; their parameters travel in `"params": {...}`.
Built-in types reject `params`.

Aggregations also accept `percentiles`, `significant_terms`, `filter`
and `global` types. Replication endpoints (index:admin scope +
`LOOKUPX_REPLICATION_TOKEN`): `GET /v1/indexes/{id}/replication/entries`,
`POST /v1/indexes/{id}/replication/ack`,
`GET /v1/indexes/{id}/replication/status`. Percolator registrations
persist under the data dir and restore after restart.

### Request options (search endpoints)

`limit`, `offset`, `after_doc_id`, `cursor`, `search_after` (opaque cursor
from `next_search_after`), `skip_total`, `with_docs`, `verbose`,
`projection`, `sort` (`[{field, desc, missing, mode, lat, lon}]`, `_score`
and geo sort supported), `facets`, `facet_options`, `aggregations`
(`terms`/`range`/`histogram`/`date_histogram`/`stats`/`cardinality`),
`highlight` (`{fields, fragment_size, max_fragments}`), `explain`,
`collapse_field`, `rescore` + `rescore_window`, `post_filter` (filters hits
only; facets/aggregations are computed over the unfiltered query),
`profile`, `timeout_ms`.

## Suggest, analyze, percolator

| Method | Path | Scope | Body |
|---|---|---|---|
| POST | `/v1/indexes/{id}/suggest` | search:read | `{"field":"title","text":"wire","limit":10}` → `{suggestions:[...]}` |
| POST | `/v1/indexes/{id}/analyze` | search:read | `{"field":"title","text":"..."}` → `{tokens:[{term,position,start,end}]}` |
| PUT | `/v1/indexes/{id}/percolator/queries/{qid}` | docs:write | `{"query": WireQuery}` register/replace |
| DELETE | `/v1/indexes/{id}/percolator/queries/{qid}` | docs:write | delete (404 if missing) |
| GET | `/v1/indexes/{id}/percolator/queries` | search:read | list registered queries |
| POST | `/v1/indexes/{id}/percolator/match` | search:read | `{"doc":{...}}` → `{matches:[query_ids]}` |

Percolator registrations persist under the data dir and restore after
a server restart.

## Ingestion, lifecycle, operations

Reload/datasource endpoints (`reload`, `reload-async`, `reload-file`,
`reload-sql`, `reload-table`, `rebuild`, `auto-index`, `infer-columns`)
require `datasource:admin`; DSNs come from the environment, private
datasource targets are denied unless explicitly allowed. Lifecycle
(`freeze`, `persist`, `snapshot`, `compact`, `repair`, `validate`,
`generations`, aliases, tasks) requires `index:admin`. See
`/openapi.json` for the complete path list with per-operation scopes,
`docs/operations.md` for runbooks, and `examples/http_server/curl.sh`
for a walkthrough.
