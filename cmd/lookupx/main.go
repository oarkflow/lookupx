package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/term"

	lookupxweb "github.com/oarkflow/lookupx"
	lookup "github.com/oarkflow/lookupx/pkg"

	// Blank-imported so their database/sql drivers ("pgx", "mysql", "sqlite")
	// are registered for the reload-sql/reload-table HTTP endpoints, which
	// connect by driver name at request time (see pkg/datasource_sql.go).
	_ "github.com/oarkflow/squealx/drivers/mysql"
	_ "github.com/oarkflow/squealx/drivers/postgres"
	_ "github.com/oarkflow/squealx/drivers/sqlite"
)

// version is set via -ldflags "-X main.version=vX.Y.Z" for releases.
var (
	version = "dev"
	commit  = ""
	date    = ""
)

func main() {
	loadDotEnvFile(".env")
	if len(os.Args) < 2 {
		serveCmd(nil)
		return
	}
	switch os.Args[1] {
	case "version", "--version", "-version":
		versionCmd(os.Args[2:])
	case "help", "-h", "--help":
		if len(os.Args) > 2 {
			helpCmd(os.Args[2])
		} else {
			usage()
		}
	case "serve":
		serveCmd(os.Args[2:])
	case "demo":
		demoCmd(os.Args[2:])
	case "search":
		searchCmd(os.Args[2:])
	case "persist-demo":
		persistDemoCmd(os.Args[2:])
	case "restore-search":
		restoreSearchCmd(os.Args[2:])
	case "validate":
		validateCmd(os.Args[2:])
	case "repair":
		repairCmd(os.Args[2:])
	case "compact":
		compactCmd(os.Args[2:])
	case "generations":
		generationsCmd(os.Args[2:])
	case "plan":
		planCmd(os.Args[2:])
	case "healthcheck":
		healthcheckCmd(os.Args[2:])
	case "replicate":
		replicateCmd(os.Args[2:])
	case "promote":
		promoteCmd(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usageTo(os.Stderr)
		os.Exit(2)
	}
}

func versionCmd(args []string) {
	jsonOut := false
	for _, arg := range args {
		if arg == "--json" || arg == "-json" {
			jsonOut = true
		} else {
			fmt.Fprintf(os.Stderr, "unknown version flag %q\n", arg)
			os.Exit(2)
		}
	}
	info := map[string]any{"version": version, "commit": commit, "date": date, "go": runtime.Version()}
	if build, ok := debug.ReadBuildInfo(); ok {
		info["module"] = build.Main.Path
		if build.Main.Version != "" {
			info["module_version"] = build.Main.Version
		}
		for _, setting := range build.Settings {
			if setting.Key == "vcs.revision" {
				info["commit"] = setting.Value
			}
		}
	}
	if jsonOut {
		b, _ := jsonMarshalIndent(info)
		fmt.Println(string(b))
		return
	}
	fmt.Printf("lookupx %s (%s)\n", version, runtime.Version())
}

func healthcheckCmd(args []string) {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = "127.0.0.1:8089"
	}
	for i := 0; i < len(args); i++ {
		if args[i] == "-addr" && i+1 < len(args) {
			addr = args[i+1]
			i++
		} else {
			fmt.Fprintf(os.Stderr, "unknown healthcheck flag %q\n", args[i])
			os.Exit(2)
		}
	}
	if strings.HasPrefix(addr, "0.0.0.0:") {
		addr = "127.0.0.1:" + strings.TrimPrefix(addr, "0.0.0.0:")
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + addr + "/healthz")
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "healthcheck: status %s\n", resp.Status)
		os.Exit(1)
	}
	fmt.Println("ok")
}

var commandHelp = map[string]string{
	"serve":          "lookupx serve [-addr 127.0.0.1:8089] [-config file.bcl] [-data dir] [-storage disk|memory] [-web dir] [-tls-cert f -tls-key f [-tls-client-ca f]]\nDefaults: loopback bind, embedded web UI, no config unless -config/LOOKUPX_CONFIG set or config/lookupx.bcl exists.",
	"demo":           "lookupx demo [-rows N] [--json]",
	"search":         "lookupx search -index ID [-rows N] [-q query] [-limit N] [--json]",
	"persist-demo":   "lookupx persist-demo [-rows N] [-data dir] [--json]",
	"restore-search": "lookupx restore-search -index ID [-data dir] [-q query] [-limit N] [--json]",
	"validate":       "lookupx validate -index ID [-data dir]  (JSON report; exit 2 if invalid)",
	"repair":         "lookupx repair -index ID [-data dir] [--dry-run] [--yes]  (writes a repaired generation)",
	"compact":        "lookupx compact -index ID [-data dir] [-keep N] [--dry-run] [--yes]  (deletes old generations)",
	"generations":    "lookupx generations -index ID [-data dir]  (JSON)",
	"plan":           "lookupx plan -index ID [-rows N]  (JSON)",
	"version":        "lookupx version [--json]",
	"healthcheck":    "lookupx healthcheck [-addr host:port]  (GET /healthz; exit 1 if unhealthy)",
	"replicate":      "lookupx replicate -index <id> -primary <url> [-config config/lookupx.bcl] [-data ./data/replica] [-once]  (token: LOOKUPX_REPLICATION_TOKEN)",
	"promote":        "lookupx promote [-state ./data/replica/replication-state.json]",
}

func helpCmd(cmd string) {
	if text, ok := commandHelp[cmd]; ok {
		fmt.Println(text)
		return
	}
	fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
	usageTo(os.Stderr)
	os.Exit(2)
}

func usage() { usageTo(os.Stdout) }

func usageTo(out *os.File) {
	fmt.Fprint(out, `lookupx CLI

Commands:
  version         Print version and build info
  serve           Start HTTP API server (create indexes via API or web UI)
  demo            Build demo indexes and print indexing/search latency
  search          Build one demo index and run a lookup query
  persist-demo    Build demo indexes, freeze, and persist them to disk
  restore-search  Load a persisted index from disk and run a lookup query
  validate        Validate a persisted index generation
  repair          Rebuild derived structures and persist a repaired generation
  compact         Remove old persisted generations
  generations     List persisted generations
  plan            Print a 1B-row partition/batch deployment plan
  healthcheck     Check a running server (for Docker/systemd probes)
  replicate       Pull WAL entries from a primary into a local replica index
  promote         Promote a replica state file to primary (term bump)

Examples:
  lookupx serve            (127.0.0.1:8089, embedded UI)
  lookupx serve -addr 0.0.0.0:8089   (explicit non-loopback)
  lookupx demo -rows 100000
  lookupx search -index my_index -rows 100000 -q 'term=key-0013&group_id=4&date_key=2026-01-01'
  lookupx persist-demo -rows 100000 -data ./data/indexes
  lookupx restore-search -index my_index -data ./data/indexes -q 'term=key-0013&group_id=4&date_key=2026-01-01'

HTTP API:
  GET  /v1/indexes                         List all indexes
  POST /v1/indexes                         Create a new index
  DELETE /v1/indexes                       Delete an index
  GET  /v1/indexes/{id}/stats              Get index stats
  GET  /v1/indexes/{id}/lookup?k=v&...     Lookup query
  POST /v1/indexes/{id}/search             Search with JSON body
  POST /v1/indexes/{id}/reload             Reload from registered source
  POST /v1/indexes/{id}/reload-sql         Reload from SQL connection
  POST /v1/indexes/{id}/reload-table       Reload from SQL table (paged)
  POST /v1/indexes/{id}/reload-file        Reload from CSV, TSV, XLSX, JSON, or JSON Lines upload
  GET  /v1/indexes/{id}/generations        List persisted generations
  POST /v1/indexes/{id}/restore            Restore a generation
  POST /v1/indexes/{id}/freeze             Freeze index for read acceleration
  POST /v1/indexes/{id}/compact            Compact old generations
  GET  /v1/indexes/{id}/validate           Validate persisted index
  POST /v1/indexes/{id}/repair             Repair persisted index
  /                                        Web frontend (when -web flag is set)
`)
}

func serveCmd(args []string) {
	lookup.EnableLogStreaming()
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", getenv("ADDR", "127.0.0.1:8089"), "listen address (loopback by default; set 0.0.0.0:8089 explicitly to expose)")
	maxHeapBytesStr := fs.String("max-heap-bytes", getenv("LOOKUPX_MAX_HEAP_BYTES", "0"), "soft memory limit (GOMEMLIMIT) in bytes; 0 leaves Go's default GC behavior unchanged. Profiling is served natively via fh at /admin/debug/pprof (admin session required)")
	configPath := fs.String("config", getenv("LOOKUPX_CONFIG", ""), "BCL configuration file; empty = config/lookupx.bcl if present, else no configured indexes")
	apiKey := fs.String("api-key", getenv("LOOKUPX_API_KEY", ""), "optional API key")
	apiKeyFile := fs.String("api-key-file", getenv("LOOKUPX_API_KEY_FILE", ""), "file containing an API key (preferred over -api-key, which is visible in ps)")
	tlsCert := fs.String("tls-cert", getenv("LOOKUPX_TLS_CERT", ""), "TLS certificate file")
	tlsKey := fs.String("tls-key", getenv("LOOKUPX_TLS_KEY", ""), "TLS private key file")
	tlsClientCA := fs.String("tls-client-ca", getenv("LOOKUPX_TLS_CLIENT_CA", ""), "client CA bundle for mTLS (requires -tls-cert/-tls-key)")
	webDir := fs.String("web", getenv("LOOKUPX_WEB_DIR", ""), "serve frontend files from this directory (default: embedded UI)")
	dataDir := fs.String("data", getenv("LOOKUPX_DATA_DIR", "./data/indexes"), "persistent index directory")
	storage := fs.String("storage", getenv("LOOKUPX_STORAGE", "disk"), "index storage: disk (partitioned low-memory) or memory")
	adminUser := getenv("LOOKUPX_ADMIN_USERNAME", "")
	adminPassword := getenv("LOOKUPX_ADMIN_PASSWORD", "")
	adminUser = strings.TrimSpace(adminUser)
	if (adminUser == "") != (strings.TrimSpace(adminPassword) == "") {
		log.Fatal("LOOKUPX_ADMIN_USERNAME and LOOKUPX_ADMIN_PASSWORD must be set together (incomplete bootstrap pair)")
	}
	sessionSecret := getenv("LOOKUPX_SESSION_SECRET", "")
	sessionTrustedProxies := splitNonEmptyCSV(getenv("LOOKUPX_SESSION_TRUSTED_PROXIES", ""))
	sessionSecure, err := strconv.ParseBool(getenv("LOOKUPX_SESSION_SECURE", "true"))
	if err != nil {
		log.Fatalf("LOOKUPX_SESSION_SECURE must be true or false: %v", err)
	}
	_ = fs.Parse(args)
	flagSet := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { flagSet[f.Name] = true })
	if *apiKey != "" {
		log.Print("warning: -api-key is visible in the process list; prefer LOOKUPX_API_KEY or -api-key-file")
	}
	if envKey := os.Getenv("LOOKUPX_API_KEY"); envKey != "" && *apiKey == "" {
		*apiKey = envKey
	}
	if *apiKeyFile != "" {
		raw, err := os.ReadFile(*apiKeyFile)
		if err != nil {
			log.Fatalf("read -api-key-file: %v", err)
		}
		*apiKey = strings.TrimSpace(string(raw))
	}
	if *configPath == "" && !flagSet["config"] {
		if _, err := os.Stat("config/lookupx.bcl"); err == nil {
			*configPath = "config/lookupx.bcl"
		}
	}
	*storage = strings.ToLower(strings.TrimSpace(*storage))
	if *storage != "memory" && *storage != "disk" {
		log.Fatal("-storage must be memory or disk")
	}
	if sessionSecret != "" && len(sessionSecret) < 32 {
		log.Fatal("LOOKUPX_SESSION_SECRET must contain at least 32 characters")
	}
	maxHeapBytes, err := strconv.ParseInt(strings.TrimSpace(*maxHeapBytesStr), 10, 64)
	if err != nil {
		log.Fatalf("-max-heap-bytes/LOOKUPX_MAX_HEAP_BYTES must be an integer byte count: %v", err)
	}
	if maxHeapBytes > 0 {
		debug.SetMemoryLimit(maxHeapBytes)
		lookup.LogKV("gomemlimit_set", "bytes", maxHeapBytes)
	}

	cacheBytes, err := strconv.ParseInt(getenv("LOOKUPX_PARTITION_CACHE_BYTES", "268435456"), 10, 64)
	if err != nil {
		log.Fatalf("LOOKUPX_PARTITION_CACHE_BYTES must be a nonnegative integer byte count: %v", err)
	}
	if err := lookup.ConfigurePartitionCache(cacheBytes); err != nil {
		log.Fatal(err)
	}

	ctx, cancelStartup := context.WithCancel(context.Background())
	var mgr *lookup.MultiIndexManager
	var startupConfig *lookup.LookupXConfig
	keys := []string{}
	if strings.TrimSpace(*configPath) != "" {
		cfg, err := lookup.LoadBCLConfig(*configPath, nil)
		if err != nil {
			log.Fatalf("load BCL config %s: %v", *configPath, err)
		}
		mgr, err = lookup.BuildFromBCLConfig(ctx, cfg, nil)
		if err != nil {
			log.Fatalf("build indexes from BCL config: %v", err)
		}
		startupConfig = cfg
		// Precedence: flag > env > config file.
		if !flagSet["addr"] && os.Getenv("ADDR") == "" && cfg.Addr != "" {
			*addr = cfg.Addr
		}
		if !flagSet["data"] && os.Getenv("LOOKUPX_DATA_DIR") == "" && cfg.DataDir != "" {
			*dataDir = cfg.DataDir
		}
		configuredIDs := make(map[string]struct{}, len(cfg.Indexes))
		for _, def := range cfg.Indexes {
			configuredIDs[strings.ToLower(strings.TrimSpace(def.ID))] = struct{}{}
		}
		for _, key := range cfg.APIKeys {
			if strings.TrimSpace(key) != "" {
				keys = append(keys, key)
			}
		}
	} else {
		mgr = lookup.NewMultiIndexManager()
	}
	if *apiKey != "" {
		keys = append(keys, *apiKey)
	}
	if sessionSecret == "" {
		if !isLoopbackAddr(*addr) {
			log.Fatal("LOOKUPX_SESSION_SECRET is required when binding a non-loopback address")
		}
		secret, path, err := loadOrCreateSessionSecret(*dataDir)
		if err != nil {
			log.Fatalf("session secret: %v", err)
		}
		sessionSecret = secret
		lookup.LogKV("session_secret_generated", "path", path, "note", "persisted with 0600 permissions; set LOOKUPX_SESSION_SECRET to override")
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		log.Fatal("-tls-cert and -tls-key must be set together")
	}
	if *tlsClientCA != "" && *tlsCert == "" {
		log.Fatal("-tls-client-ca requires -tls-cert/-tls-key")
	}
	ready := &atomicBool{}
	if startupConfig == nil && *storage != "disk" {
		ready.set(true)
	}
	server := &lookup.MultiServer{Manager: mgr, APIKeys: keys, AdminUser: adminUser, AdminPassword: adminPassword, SessionSecret: sessionSecret, SessionSecure: sessionSecure, SessionTrustedProxies: sessionTrustedProxies, ConfigPath: *configPath, WebDir: *webDir, DataDir: *dataDir, Storage: *storage,
		SetupToken: os.Getenv("LOOKUPX_SETUP_TOKEN"), CORSOrigins: splitNonEmptyCSV(os.Getenv("LOOKUPX_CORS_ORIGINS")),
		AllowPrivateDatasources: lookup.AllowPrivateDatasourceTargets(), Ready: ready.get}
	if *webDir == "" {
		server.WebFS = lookupxweb.WebFS()
	}
	if raw := os.Getenv("LOOKUPX_RATE_LIMIT_PER_MINUTE"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			server.RateLimitPerMinute = n
		} else {
			log.Fatalf("LOOKUPX_RATE_LIMIT_PER_MINUTE must be an integer: %v", err)
		}
	}
	app := lookup.NewFHApp(server)
	listenResult := make(chan error, 1)
	go func() {
		switch {
		case *tlsClientCA != "":
			listenResult <- serveMTLS(app, *addr, *tlsCert, *tlsKey, *tlsClientCA)
		case *tlsCert != "":
			listenResult <- app.ListenTLSWithGracefulShutdown(*addr, *tlsCert, *tlsKey)
		default:
			listenResult <- app.ListenWithGracefulShutdown(*addr)
		}
	}()
	if err := waitForListener(*addr, listenResult, 15*time.Second); err != nil {
		cancelStartup()
		log.Fatal(err)
	}
	lookup.LogKV("server_listening", "address", *addr, "storage", *storage, "indexes", len(mgr.List()), "web_console", "/")
	if startupConfig != nil {
		go func() {
			warmConfiguredIndexes(ctx, mgr, startupConfig, *storage, *dataDir)
			ready.set(true)
		}()
	} else if *storage == "disk" {
		go func() {
			if err := mgr.RestorePersistent(ctx, lookup.FileSegmentStore{Root: *dataDir}); err != nil && ctx.Err() == nil {
				lookup.LogKV("index_restore_failed", "error", err)
			}
			lookup.WarmAllPublishedPartitions(ctx, mgr, *dataDir)
			ready.set(true)
		}()
	} else {
		ready.set(true)
	}
	listenErr := <-listenResult
	cancelStartup()
	// Graceful shutdown: drain/cancel background tasks and close indexes.
	mgr.Close()
	if listenErr != nil {
		log.Fatal(listenErr)
	}
}

func waitForListener(addr string, listenResult <-chan error, timeout time.Duration) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("parse listen address %q: %w", addr, err)
	}
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	if host == "::" {
		host = "::1"
	}
	probe := net.JoinHostPort(host, port)
	deadline := time.NewTimer(timeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	for {
		conn, dialErr := net.DialTimeout("tcp", probe, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case listenErr := <-listenResult:
			if listenErr == nil {
				return fmt.Errorf("server stopped before accepting connections")
			}
			return fmt.Errorf("start HTTP server: %w", listenErr)
		case <-deadline.C:
			return fmt.Errorf("server did not start listening on %s within %s", addr, timeout)
		case <-ticker.C:
		}
	}
}

func warmConfiguredIndexes(ctx context.Context, mgr *lookup.MultiIndexManager, cfg *lookup.LookupXConfig, storage, dataDir string) {
	if storage == "disk" {
		defer func() {
			// Once ingestion is idle, return its temporary heap pages to the OS.
			// This runs once after startup builds, never per partition or request.
			debug.FreeOSMemory()
			var memory runtime.MemStats
			runtime.ReadMemStats(&memory)
			lookup.LogKV("index_startup_complete", "indexes", len(cfg.Indexes), "heap_bytes", memory.HeapAlloc, "heap_released_bytes", memory.HeapReleased)
		}()
	}
	indexes := mgr.List()
	indexConfigs := make(map[string]lookup.Config, len(cfg.Indexes))
	datasources := make(map[string]lookup.DatasourceDef, len(cfg.Datasources))
	for _, def := range cfg.Indexes {
		indexConfigs[def.ID] = def.ToConfig()
	}
	for _, ds := range cfg.Datasources {
		datasources[ds.ID] = ds
	}
	unpagedSQLIndexes := make([]string, 0)
	for _, index := range cfg.Indexes {
		ds, ok := datasources[index.DatasourceID]
		if ok && strings.EqualFold(ds.Kind, "sql_query") && strings.TrimSpace(ds.SeqColumn) == "" {
			unpagedSQLIndexes = append(unpagedSQLIndexes, index.ID)
		}
	}
	if len(unpagedSQLIndexes) > 0 {
		lookup.LogKV("sql_indexing_notice",
			"status", "indexing continues",
			"indexes", strings.Join(unpagedSQLIndexes, ","),
			"reason", "these SQL datasources do not configure seq_column",
			"behavior", "LookupX streams each SELECT as written. If RDS disconnects, it retries from row 1; after four retries, that index build stops.",
			"hint", "Return a unique, increasing numeric key in the SELECT, then set seq_column and page_size in that datasource.",
			"custom_sql_hint", "For expensive SQL, page the SELECT with key > {{lookupx_after}} ORDER BY key ASC LIMIT {{lookupx_limit}}.")
	}

	if storage == "memory" {
		store := lookup.FileSegmentStore{Root: dataDir}
		for _, info := range indexes {
			if ctx.Err() != nil {
				return
			}
			started := time.Now()
			if err := mgr.RestorePersistentIndex(ctx, store, info.ID, indexConfigs[info.ID]); err == nil {
				ready, _ := mgr.Managed(info.ID)
				if ready != nil {
					lookup.LogKV("index_ready", "index", info.ID, "state", "restored", "storage", "memory", "generation", ready.Generation, "docs", ready.Index.Stats().Docs, "elapsed", time.Since(started))
				}
			} else if !os.IsNotExist(err) && ctx.Err() == nil {
				lookup.LogKV("index_restore_failed", "index", info.ID, "error", err)
			}
		}
	}

	if storage == "disk" {
		// Previously published partitions keep serving while the rebuilds
		// below stream each source again. Warm them first so queries issued
		// right after a restart/deploy don't pay cold mmap decodes inline.
		lookup.WarmAllPublishedPartitions(ctx, mgr, dataDir)
	}

	// Disk mode uses partition catalogs so a large source is not accumulated in
	// one in-memory Index. Keep the regular persistent restore path for memory
	// mode, where a complete in-memory index is intentional.
	for _, info := range indexes {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		lookup.LogKV("index_load_started", "index", info.ID, "storage", storage, "background", true)
		if storage == "disk" {
			// Building partitions stays on the same goroutine as this
			// sequential loop deliberately: running it in its own goroutine
			// let it overlap with the next index's SQL streaming and build,
			// which contended for CPU/GC and showed up as elevated latency
			// on whichever query landed during that window.
			stopProgress := startIndexProgress(ctx, mgr, info.ID)
			_, err := lookup.RebuildPartitionedIndex(ctx, mgr, dataDir, info.ID)
			stopProgress()
			if err != nil && ctx.Err() == nil {
				lookup.LogKV("index_load_failed", "index", info.ID, "error", err, "elapsed", time.Since(started))
			}
			continue
		}
		stopProgress := startIndexProgress(ctx, mgr, info.ID)
		stats, err := mgr.Reload(ctx, info.ID)
		stopProgress()
		if err != nil {
			if ctx.Err() == nil {
				lookup.LogKV("index_load_failed", "index", info.ID, "error", err, "elapsed", time.Since(started))
			}
			continue
		}
		ready, _ := mgr.Managed(info.ID)
		if ready == nil {
			continue
		}
		indexFields := []any{"index", info.ID, "state", "indexed", "storage", storage, "rows_seen", stats.Seen, "rows_indexed", stats.Indexed, "rows_skipped", stats.Skipped, "docs", ready.Index.Stats().Docs, "rows_per_second", fmt.Sprintf("%.1f", stats.RowsPerSecond), "elapsed", time.Since(started)}
		lookup.LogKV("index_ready", indexFields...)
	}
}

func startIndexProgress(ctx context.Context, mgr *lookup.MultiIndexManager, id string) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	info, err := os.Stderr.Stat()
	terminal := err == nil && info.Mode()&os.ModeCharDevice != 0
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		spin := []string{"|", "/", "-", "\\"}
		lastLog := time.Now()
		observedReload := false
		for {
			select {
			case <-ctx.Done():
				if terminal {
					lookup.ClearTerminalProgressLine()
				}
				return
			case <-stop:
				if terminal {
					lookup.ClearTerminalProgressLine()
				}
				return
			case now := <-ticker.C:
				var current *lookup.ManagedIndexInfo
				for _, item := range mgr.List() {
					if item.ID == id {
						copy := item
						current = &copy
						break
					}
				}
				if current == nil {
					continue
				}
				progress := current.Progress
				elapsed := now.Sub(progress.StartedAt)
				if elapsed < 0 {
					elapsed = 0
				}
				rate := float64(0)
				if elapsed > 0 {
					rate = float64(progress.Seen) / elapsed.Seconds()
				}
				partition := ""
				if progress.Partition > 0 {
					partition = fmt.Sprintf("  partition %s (%s rows)", formatProgressNumber(uint64(progress.Partition)), formatProgressNumber(progress.CurrentPartitionRows))
				}
				if terminal {
					line := fmt.Sprintf("\033[36m%s\033[0m  %-18s  %s rows seen  %s indexed  %s skipped  %s rows/s%s  %s elapsed",
						spin[int(now.Unix())%len(spin)], id, formatProgressNumber(progress.Seen), formatProgressNumber(progress.Indexed), formatProgressNumber(progress.Skipped), formatProgressNumber(uint64(rate)), partition, formatProgressDuration(elapsed))
					lookup.SetTerminalProgressLine(fitTerminalLine(line, terminalWidth()))
				}
				if now.Sub(lastLog) >= 5*time.Second {
					lookup.LogKV("index_load_progress", "index", id, "rows_seen", progress.Seen, "rows_indexed", progress.Indexed, "rows_skipped", progress.Skipped, "partition", progress.Partition, "completed_partitions", progress.Partitions, "current_partition_rows", progress.CurrentPartitionRows, "rows_per_second", fmt.Sprintf("%.1f", rate), "elapsed", elapsed.Round(time.Second))
					lastLog = now
				}
				if current.Reloading {
					observedReload = true
				} else if observedReload {
					if terminal {
						lookup.ClearTerminalProgressLine()
					}
					return
				}
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

// terminalWidth returns the current terminal column count, or a safe
// fallback when it can't be queried (not a TTY, or the ioctl fails).
func terminalWidth() int {
	if w, _, err := term.GetSize(int(os.Stderr.Fd())); err == nil && w > 0 {
		return w
	}
	return 80
}

// fitTerminalLine truncates a progress line's visible text so it never
// exceeds the terminal width. A line longer than the terminal wraps onto a
// second row; the next redraw's leading "\r" then returns only to that
// second row, leaving the first row's stale text on screen and making a
// single updating status line look like several stacked ones.
func fitTerminalLine(line string, width int) string {
	limit := width - 1
	if limit < 1 {
		return line
	}
	visible := 0
	cut := -1
	for i := 0; i < len(line); {
		if line[i] == 0x1b {
			if end := strings.IndexByte(line[i:], 'm'); end >= 0 {
				i += end + 1
				continue
			}
		}
		_, size := utf8.DecodeRuneInString(line[i:])
		visible++
		i += size
		if visible == limit {
			cut = i
		}
	}
	if cut < 0 || visible <= limit {
		return line
	}
	return line[:cut] + "\033[0m"
}

func formatProgressNumber(n uint64) string {
	value := strconv.FormatUint(n, 10)
	if len(value) <= 3 {
		return value
	}
	first := len(value) % 3
	if first == 0 {
		first = 3
	}
	var formatted strings.Builder
	formatted.Grow(len(value) + len(value)/3)
	formatted.WriteString(value[:first])
	for i := first; i < len(value); i += 3 {
		formatted.WriteByte(',')
		formatted.WriteString(value[i : i+3])
	}
	return formatted.String()
}

func formatProgressDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	seconds := int64(d.Round(time.Second).Seconds())
	return fmt.Sprintf("%02d:%02d:%02d", seconds/3600, (seconds/60)%60, seconds%60)
}

func splitNonEmptyCSV(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			values = append(values, item)
		}
	}
	return values
}

// loadDotEnvFile loads KEY=VALUE entries without replacing process env.
// Handles BOM, export prefix, quoted values, inline comments on unquoted
// values, and long lines.
func loadDotEnvFile(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 64<<10)
	for {
		raw, err := reader.ReadString('\n')
		line := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
		if line != "" && !strings.HasPrefix(line, "#") {
			line = strings.TrimPrefix(line, "export ")
			if key, value, ok := strings.Cut(line, "="); ok {
				key, value = strings.TrimSpace(key), strings.TrimSpace(value)
				if len(value) >= 2 && ((value[0] == '"' && value[len(value)-1] == '"') || (value[0] == '\'' && value[len(value)-1] == '\'')) {
					value = value[1 : len(value)-1]
				} else if idx := strings.Index(value, " #"); idx >= 0 {
					value = strings.TrimSpace(value[:idx])
				}
				if key != "" {
					if _, exists := os.LookupEnv(key); !exists {
						_ = os.Setenv(key, value)
					}
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func demoCmd(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	rows := fs.Int("rows", 100000, "rows per index")
	jsonOut := fs.Bool("json", false, "JSON output")
	_ = fs.Parse(args)
	mgr := lookup.NewMultiIndexManager()
	if err := lookup.RegisterDemoIndexes(mgr, *rows); err != nil {
		log.Fatal(err)
	}
	for _, id := range []string{"dataset_a", "dataset_b", "dataset_c"} {
		if err := loadDemo(mgr, id, *rows); err != nil {
			log.Fatal(err)
		}
		ix, _ := mgr.Get(id)
		raw := sampleQuery(id)
		q := lookup.ParseLookupQuery(raw)
		hits, totalNS, avgNS := lookup.TimeSearch(ix, q, 5, 1000)
		if *jsonOut {
			b, _ := jsonMarshalIndent(map[string]any{"index": id, "query": raw, "hits": hits, "total_query_ns": totalNS, "avg_query_ns": avgNS, "loops": 1000})
			fmt.Println(string(b))
		} else {
			fmt.Printf("index=%s query=%q hits=%d total_query_ns=%d avg_query_ns=%d loops=1000\n", id, raw, hits, totalNS, avgNS)
		}
	}
}

func persistDemoCmd(args []string) {
	fs := flag.NewFlagSet("persist-demo", flag.ExitOnError)
	rows := fs.Int("rows", 100000, "rows per index")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	_ = fs.Parse(args)
	mgr := lookup.NewMultiIndexManager()
	if err := lookup.RegisterDemoIndexes(mgr, *rows); err != nil {
		log.Fatal(err)
	}
	store := lookup.FileSegmentStore{Root: *data}
	for _, id := range []string{"dataset_a", "dataset_b", "dataset_c"} {
		if err := loadDemo(mgr, id, *rows); err != nil {
			log.Fatal(err)
		}
		ix, _ := mgr.Get(id)
		if err := ix.Freeze(); err != nil {
			log.Fatal(err)
		}
		man, err := ix.SavePersistent(context.Background(), store, id)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("persisted index=%s generation=%d docs=%d path=%s\n", id, man.Generation, man.Docs, man.Path)
	}
}

func restoreSearchCmd(args []string) {
	fs := flag.NewFlagSet("restore-search", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	raw := fs.String("q", "term=key-0013&group_id=4&date_key=2026-01-01", "lookup query string")
	limit := fs.Int("limit", 5, "limit")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	ix, man, err := lookup.OpenPersistent(context.Background(), lookup.FileSegmentStore{Root: *data}, *id, lookup.Config{})
	if err != nil {
		log.Fatal(err)
	}
	started := time.Now()
	_, hits := ix.SearchInto(lookup.SearchRequest{Query: lookup.ParseLookupQuery(*raw), Limit: *limit}, nil)
	took := time.Since(started)
	fmt.Printf("loaded index=%s generation=%d query=%q hits=%d latency_ns=%d latency=%s\n", *id, man.Generation, *raw, len(hits), took.Nanoseconds(), took)
	for _, h := range hits {
		fmt.Println(h.ID)
	}
}

func searchCmd(args []string) {
	fs := flag.NewFlagSet("search", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	rows := fs.Int("rows", 100000, "demo rows")
	raw := fs.String("q", "term=key-0013&group_id=4&date_key=2026-01-01", "lookup query string")
	limit := fs.Int("limit", 5, "limit")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	mgr := lookup.NewMultiIndexManager()
	if err := lookup.RegisterDemoIndexes(mgr, *rows); err != nil {
		log.Fatal(err)
	}
	if err := loadDemo(mgr, *id, *rows); err != nil {
		log.Fatal(err)
	}
	ix, _ := mgr.Get(*id)
	started := time.Now()
	_, hits := ix.SearchInto(lookup.SearchRequest{Query: lookup.ParseLookupQuery(*raw), Limit: *limit}, nil)
	took := time.Since(started)
	fmt.Printf("index=%s query=%q hits=%d latency_ns=%d latency=%s\n", *id, *raw, len(hits), took.Nanoseconds(), took)
	for _, h := range hits {
		fmt.Println(h.ID)
	}
}

func loadDemo(mgr *lookup.MultiIndexManager, id string, rows int) error {
	mi, ok := mgr.Managed(id)
	if !ok {
		return fmt.Errorf("index %s not registered", id)
	}
	factory := func(ix *lookup.Index) (lookup.Source, error) { return demoSource(ix, id, rows), nil }
	started := time.Now()
	stats, err := mgr.ReloadFromFactory(context.Background(), id, factory, lookup.BulkOptions{Name: id, BatchSize: 65536})
	if err != nil {
		return err
	}
	_ = mi
	fmt.Printf("index=%s %s\n", id, lookup.LatencySummary(stats.Indexed, time.Since(started)))
	return nil
}

func demoSource(ix *lookup.Index, indexID string, rows int) lookup.Source {
	term := ix.FieldID("term")
	work := ix.FieldID("group_id")
	date_key := ix.FieldID("date_key")
	partition := ix.FieldID("partition_id")
	records := make([]lookup.SourceRecord, rows)
	for i := 1; i <= rows; i++ {
		code := codeFor(indexID, i)
		wi := strconv.Itoa((i % 10) + 1)
		day := fmt.Sprintf("2026-01-%02d", (i%28)+1)
		if i%1000 == 123 {
			code, wi, day = firstTerm(indexID), "4", "2026-01-01"
		}
		records[i-1].ID = fmt.Sprintf("%s-%06d", indexID, i)
		records[i-1].Seq = uint64(i)
		records[i-1].Values = append(records[i-1].Values,
			lookup.SourceValue{Field: term, Kind: lookup.ValueKeyword, String: strings.ToLower(code), Normalized: true},
			lookup.SourceValue{Field: work, Kind: lookup.ValueKeyword, String: wi, Normalized: true},
			lookup.SourceValue{Field: date_key, Kind: lookup.ValueKeyword, String: day, Normalized: true},
			lookup.SourceValue{Field: partition, Kind: lookup.ValueKeyword, String: strconv.Itoa((i % 200) + 1), Normalized: true},
		)
	}
	return lookup.SliceSource{Records: records}
}

func codeFor(indexID string, i int) string {
	switch strings.ToLower(indexID) {
	case "dataset_b":
		codes := [...]string{"key-1011", "key-1012", "key-1013", "key-1014", "key-1015", "key-2000", "key-1053", "key-2025"}
		return codes[i%len(codes)]
	case "dataset_c":
		codes := [...]string{"key-2011", "key-2012", "key-2013", "key-2014", "key-2015", "key-3000", "key-2053", "key-3025"}
		return codes[i%len(codes)]
	default:
		codes := [...]string{"key-0011", "key-0012", "key-0013", "key-0014", "key-0015", "key-3000", "key-0053", "key-5025", "key-6415", "key-1046"}
		return codes[i%len(codes)]
	}
}

func firstTerm(indexID string) string {
	if indexID == "dataset_b" {
		return "key-1013"
	}
	if indexID == "dataset_c" {
		return "key-2013"
	}
	return "key-0013"
}

func sampleQuery(indexID string) string {
	return "term=" + firstTerm(indexID) + "&group_id=4&date_key=2026-01-01"
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func validateCmd(args []string) {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	rep, err := lookup.ValidatePersistentIndex(context.Background(), lookup.FileSegmentStore{Root: *data}, *id, lookup.Config{})
	if err != nil && len(rep.Issues) == 0 {
		log.Fatal(err)
	}
	b, _ := jsonMarshalIndent(rep)
	fmt.Println(string(b))
	if !rep.OK {
		os.Exit(2)
	}
}

func repairCmd(args []string) {
	fs := flag.NewFlagSet("repair", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	dryRun := fs.Bool("dry-run", false, "validate and report without writing")
	yes := fs.Bool("yes", false, "confirm writing a repaired generation")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	if *dryRun {
		rep, err := lookup.ValidatePersistentIndex(context.Background(), lookup.FileSegmentStore{Root: *data}, *id, lookup.Config{})
		if err != nil && len(rep.Issues) == 0 {
			log.Fatal(err)
		}
		b, _ := jsonMarshalIndent(map[string]any{"dry_run": true, "validation": rep})
		fmt.Println(string(b))
		return
	}
	if !*yes {
		log.Fatal("repair writes a new generation; re-run with --yes (or --dry-run to preview)")
	}
	man, rep, err := lookup.RepairPersistentIndex(context.Background(), lookup.FileSegmentStore{Root: *data}, *id, lookup.Config{})
	if err != nil {
		log.Fatal(err)
	}
	b, _ := jsonMarshalIndent(map[string]any{"manifest": man, "validation": rep})
	fmt.Println(string(b))
}

func compactCmd(args []string) {
	fs := flag.NewFlagSet("compact", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	keep := fs.Int("keep", 2, "generations to keep")
	dryRun := fs.Bool("dry-run", false, "list generations that would be removed")
	yes := fs.Bool("yes", false, "confirm deleting old generations")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	if *keep < 1 {
		log.Fatal("-keep must be at least 1")
	}
	if *dryRun {
		gens, err := lookup.ListIndexGenerations(context.Background(), lookup.FileSegmentStore{Root: *data}, *id)
		if err != nil {
			log.Fatal(err)
		}
		b, _ := jsonMarshalIndent(map[string]any{"dry_run": true, "keep": *keep, "generations": gens})
		fmt.Println(string(b))
		return
	}
	if !*yes {
		log.Fatal("compact deletes old generations; re-run with --yes (or --dry-run to preview)")
	}
	removed, err := lookup.CompactPersistentGenerations(context.Background(), lookup.FileSegmentStore{Root: *data}, *id, lookup.GenerationPolicy{KeepLast: *keep})
	if err != nil {
		log.Fatal(err)
	}
	b, _ := jsonMarshalIndent(map[string]any{"removed": removed})
	fmt.Println(string(b))
}

func generationsCmd(args []string) {
	fs := flag.NewFlagSet("generations", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	data := fs.String("data", "./data/indexes", "persistent index directory")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	gens, err := lookup.ListIndexGenerations(context.Background(), lookup.FileSegmentStore{Root: *data}, *id)
	if err != nil {
		log.Fatal(err)
	}
	b, _ := jsonMarshalIndent(gens)
	fmt.Println(string(b))
}

func planCmd(args []string) {
	fs := flag.NewFlagSet("plan", flag.ExitOnError)
	id := fs.String("index", "", "index id (required)")
	rows := fs.Int64("rows", 1_000_000, "estimated rows")
	_ = fs.Parse(args)
	if *id == "" {
		log.Fatal("-index flag is required")
	}
	b, _ := jsonMarshalIndent(lookup.PlanBillionRowDeployment(*id, *rows, lookup.DefaultBillionRowBudget()))
	fmt.Println(string(b))
}

func jsonMarshalIndent(v any) ([]byte, error) {
	return lookup.JSONMarshalIndent(v)
}

type atomicBool struct{ v int32 }

func (a *atomicBool) set(v bool) {
	if v {
		atomic.StoreInt32(&a.v, 1)
	} else {
		atomic.StoreInt32(&a.v, 0)
	}
}
func (a *atomicBool) get() bool { return atomic.LoadInt32(&a.v) == 1 }

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// loadOrCreateSessionSecret persists a generated secret (0600) under the
// data dir so loopback dev mode works without configuration and survives
// restarts. The secret itself is never printed.
func loadOrCreateSessionSecret(dataDir string) (string, string, error) {
	dir := filepath.Join(dataDir, "auth")
	path := filepath.Join(dir, "session-secret")
	if raw, err := os.ReadFile(path); err == nil {
		if secret := strings.TrimSpace(string(raw)); len(secret) >= 32 {
			return secret, path, nil
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", path, err
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", path, err
	}
	secret := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
		return "", path, err
	}
	return secret, path, nil
}

func serveMTLS(app interface {
	ServeTLS(net.Listener, *tls.Config) error
}, addr, certFile, keyFile, clientCAFile string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}
	caPEM, err := os.ReadFile(clientCAFile)
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("no certificates found in -tls-client-ca file")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		MinVersion:   tls.VersionTLS12,
	}
	return app.ServeTLS(ln, cfg)
}

// replicateCmd runs a WAL-shipping replica: schema from BCL config,
// entries pulled from -primary (base URL of the primary's replication
// endpoints, e.g. http://host:8089/v1/indexes/products/replication).
// Token from LOOKUPX_REPLICATION_TOKEN. Async shipping, no consensus:
// unshipped primary writes are lost on promotion.
func replicateCmd(args []string) {
	fs := flag.NewFlagSet("replicate", flag.ExitOnError)
	configPath := fs.String("config", "config/lookupx.bcl", "BCL config path")
	indexID := fs.String("index", "", "index id from config (required)")
	primary := fs.String("primary", "", "primary replication base URL (required)")
	dataDir := fs.String("data", "./data/replica", "replica data directory (WAL + state)")
	name := fs.String("name", "replica-1", "replica name for ack/lag tracking")
	once := fs.Bool("once", false, "sync once and exit")
	interval := fs.Duration("interval", 2*time.Second, "poll interval")
	allowPrivate := fs.Bool("allow-private", false, "allow private/loopback primary URL")
	_ = fs.Parse(args)
	if *indexID == "" || *primary == "" {
		log.Fatal("replicate: -index and -primary are required")
	}
	token := os.Getenv("LOOKUPX_REPLICATION_TOKEN")
	if token == "" {
		log.Fatal("replicate: LOOKUPX_REPLICATION_TOKEN is required")
	}
	cfg, err := lookup.LoadBCLConfig(*configPath, nil)
	if err != nil {
		log.Fatalf("load BCL config: %v", err)
	}
	var ixCfg *lookup.Config
	for i := range cfg.Indexes {
		if strings.EqualFold(cfg.Indexes[i].ID, *indexID) {
			c := cfg.Indexes[i].ToConfig()
			ixCfg = &c
			break
		}
	}
	if ixCfg == nil {
		log.Fatalf("replicate: index %q not in config", *indexID)
	}
	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		log.Fatal(err)
	}
	ixCfg.EnableWAL = true
	ixCfg.WALPath = filepath.Join(*dataDir, "wal.log")
	ix, err := lookup.New(*ixCfg)
	if err != nil {
		log.Fatal(err)
	}
	defer ix.Close()
	replica := &lookup.ReplicationReplica{
		Index: ix, PrimaryURL: strings.TrimSuffix(*primary, "/"),
		Token: token, Name: *name,
		StatePath:    filepath.Join(*dataDir, "replication-state.json"),
		AllowPrivate: *allowPrivate,
	}
	ctx := context.Background()
	for {
		n, err := replica.SyncOnce(ctx)
		if err != nil {
			log.Fatalf("replicate sync: %v", err)
		}
		st := replica.Status()
		fmt.Printf("replicated=%d applied_seq=%d primary_seq=%d lag=%d term=%d role=%s\n",
			n, st.AppliedSeq, st.PrimarySeq, st.Lag, st.Term, st.Role)
		if *once {
			return
		}
		time.Sleep(*interval)
	}
}

func promoteCmd(args []string) {
	fs := flag.NewFlagSet("promote", flag.ExitOnError)
	state := fs.String("state", "./data/replica/replication-state.json", "replica state file")
	_ = fs.Parse(args)
	replica := &lookup.ReplicationReplica{StatePath: *state}
	term, err := replica.Promote()
	if err != nil {
		log.Fatalf("promote: %v", err)
	}
	fmt.Printf("promoted term=%d role=primary state=%s\n", term, *state)
}
