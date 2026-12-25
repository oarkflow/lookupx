# Operations

## Running the server

```bash
cp .env.example .env && chmod 600 .env   # set LOOKUPX_SESSION_SECRET etc.
go run ./cmd/lookupx serve -addr 127.0.0.1:8089
```

- Bind loopback and terminate TLS at a reverse proxy for remote access.
  Set `LOOKUPX_SESSION_SECURE=true`, `LOOKUPX_SESSION_TRUSTED_PROXIES`
  (proxy peer IPs/CIDRs), and `FH_ALLOWED_HOSTS`. Do not expose the plain
  HTTP port to the internet.
- First visit creates the admin account, or bootstrap with
  `LOOKUPX_ADMIN_USERNAME` + `LOOKUPX_ADMIN_PASSWORD` (both or neither).
- API keys: prefer managed keys (admin console) with scopes, expiry, and
  IP allowlists; keys are stored hashed and shown once.
- Docker and systemd: see `deploy/README.md`.

## Storage and durability

- `LOOKUPX_STORAGE=disk` (default) serves partitioned indexes from
  `LOOKUPX_DATA_DIR`; `memory` keeps indexes in RAM with generation
  persistence for restart recovery.
- Persisted generations are published atomically with checksummed
  manifests; `lookupx validate|repair|compact|generations -index <id>`
  manage them from the CLI, and equivalent HTTP endpoints exist.
- Embedded use: WAL (`EnableWAL`, `WALSyncEveryWrite`, `StrictRecovery`)
  and snapshots (`SaveSnapshot`/`LoadSnapshot`) are configured per index.
  Choose sync settings deliberately: acknowledged-write durability on OS
  crash requires sync; throughput benchmarks must state the setting
  (see `../BENCHMARKS.md`).
- Back up by copying the data directory with the service stopped (or
  after a persist/snapshot), and test restores.

## Observability

- `GET /health` and `GET /metrics` (Prometheus text) require auth —
  give probes/scrapers a read-only key.
- Search/lookup logs record index, query shape, hit count, and latency;
  query values are omitted from routine logs. `LOOKUPX_LOG_COLOR`
  controls ANSI colors (`auto|always|never`).
- Profiling is available to admin sessions; treat it as a privileged
  operation.
- Resource limits: `LOOKUPX_MAX_HEAP_BYTES` (soft heap ceiling),
  `LOOKUPX_PARTITION_CACHE_BYTES` (partition cache budget).

## Upgrades

Pre-1.0: read `CHANGELOG.md` before upgrading; on-disk formats and APIs
may change between minor releases. Keep the previous binary and a data
backup until the new version is verified (`validate` + spot searches).
