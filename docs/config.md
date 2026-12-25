# Configuration (BCL)

The server is configured with a BCL file (`config/lookupx.bcl` by
default; `-config ""` starts with no configured indexes). BCL supports
`env("NAME")` / `env("NAME", "default")` interpolation, `const` values,
and reusable named blocks spread with `&block.name`
(see `examples/bcl-reuse`).

**Secrets come from the environment only.** Never put a real DSN, API key,
or password in a config file, and never rely on a fallback credential —
there is none.

## Top level

```bcl
addr env("ADDR", "127.0.0.1:8089")
data_dir env("LOOKUPX_DATA_DIR", "./data/indexes")
api_keys [env("LOOKUPX_API_KEY", "")]
```

Environment variables are documented in `.env.example`
(`LOOKUPX_SESSION_SECRET` is required for `serve`, ≥32 chars).

## Indexes and fields

```bcl
index "products" {
  schema "record"
  # datasource "products_db"   # optional, see below
  schema_field "title" {
    kind "text"          # keyword|text|int|float|bool|time|vector
    indexed true
    stored true
    lowercase true
    fuzzy true
    phrase true
    term_search true     # participates in term= / GlobalTerm search
  }
  schema_field "category" {
    kind "keyword"
    indexed true
    stored true
    lowercase true
    facetable true
    sortable true
  }
  schema_field "price" {
    kind "float"
    indexed true
    stored true
    sortable true
  }
}
```

Field options include `prefix`, `suffix`, `ngram` (+ `min_gram`/`max_gram`),
`min_prefix`/`max_prefix`, `analyzer`, `unique`, `lookup`, `stored_only`,
and index/stored aliases. Enable only the derived structures you query —
each costs indexing time, memory, and disk.

`lookup_rule` blocks map request parameters to field filters, e.g. a
`since` parameter to a date field with operator `gte` and optional
`group_by` latest-per-group behavior.

## Datasources

Kinds: `sql_query`, `sql_table`, `sql_file`, `csv`, `jsonl`, `http`.
Column blocks map source columns to index fields with a kind.

```bcl
datasource "products_db" {
  kind "sql_query"
  driver "postgres"              # mysql | postgres | sqlite
  dsn env("DATABASE_URL")        # environment only, SELECT-only user
  id_column "id"
  query {
    file "queries/products.sql"  # relative to the BCL file, one SELECT
    # or: string "SELECT id, sku, title FROM products"
  }
  column "sku"   { field "sku"   kind "keyword" }
  column "title" { field "title" kind "text" }
}
```

Large SQL imports: add `seq_column` (stable, unique, increasing, indexed
numeric key returned by the query) and `page_size` for keyset-paged,
resumable imports. Without a paging key the source streams one long
query and a connection loss restarts the scan. Use an immutable snapshot
or fixed high-water mark during a build so rows behind the last key are
not missed. Check the database `EXPLAIN` plan — batching cannot fix a
full scan per page.

SQLite DSNs are confined to `<data_dir>/sqlite`; URI options and paths
outside that directory are rejected. `:memory:` is allowed for temporary
databases.

## Bulk settings

```bcl
bulk {
  batch_size 32768
  # max_batch_bytes / max_partition_bytes bound estimated source payload
  # per batch/partition for disk-mode builds.
}
```

Reusable `bulk_settings`, `column_set`, `schema_field_set`, and
`index_defaults` blocks keep shared configuration in one place.

## Applying changes

The admin console can edit and validate BCL/SQL files; applying config
changes requires a server restart. Keep the config directory writable
only if you want console edits to persist (see `deploy/README.md`).
