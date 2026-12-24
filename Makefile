SHELL := /bin/bash

ROWS ?= 100000
LOOPS ?= 1000
FIELDS ?= field_a,field_b,field_c
BENCH_DIR ?= benchdata
DATASET := $(BENCH_DIR)/dataset.jsonl
QUERIES := $(BENCH_DIR)/queries.jsonl
LOOKUPX_RESULT ?= $(BENCH_DIR)/lookupx-result.json
LOOKUPX_DISK_RESULT ?= $(BENCH_DIR)/lookupx-disk-result.json
LOOKUPX_DISK_DIR ?= $(BENCH_DIR)/lookupx-disk-store
LUCENE_RESULT ?= $(BENCH_DIR)/lucene-result.json
ELASTIC_URL ?= http://localhost:9200
ELASTIC_RESULT ?= $(BENCH_DIR)/elasticsearch-result.json

.PHONY: help test bench bench-scale verify-search run example zip \
	install-macos-tools install-mvn check-java check-mvn \
	benchdata bench-lookupx bench-lookupx-disk bench-lucene bench-elasticsearch \
	bench-compare bench-compare-disk bench-compare-elasticsearch bench-clean

help:
	@echo "LookupX targets"
	@echo "  make test                 Run Go tests"
	@echo "  make bench                Run Go indexing/search benchmarks"
	@echo "  make bench-scale          Measure cached serving at 1, 8, 32 and 64 clients"
	@echo "  make verify-search        Run tests, allocation checks, race detector and vet"
	@echo "  make install-mvn          Install Maven on macOS via Homebrew when missing"
	@echo "  make benchdata ROWS=100000 FIELDS=term,group_id,date_key"
	@echo "  make bench-lookupx        Run LookupX benchmark using shared JSONL data (in-memory)"
	@echo "  make bench-lookupx-disk   Run LookupX benchmark persisted to and served from disk"
	@echo "  make bench-lucene         Run Lucene benchmark using same JSONL data"
	@echo "  make bench-elasticsearch  Run Elasticsearch benchmark using same JSONL data (ELASTIC_URL=...)"
	@echo "  make bench-compare-elasticsearch  Run LookupX and Elasticsearch on the same generated data"
	@echo "  make bench-compare        Generate data, run LookupX (in-memory) and Lucene, save JSON results"
	@echo "  make bench-compare-disk   Generate data, run LookupX (disk-backed) and Lucene, save JSON results"
	@echo "  make bench-clean          Remove generated benchmark data/results"

# Backward-compatible alias.
install-macos-tools: install-mvn

install-mvn:
	@set -euo pipefail; \
	if command -v mvn >/dev/null 2>&1; then \
		echo "mvn already installed: $$(mvn -version | head -n 1)"; \
		exit 0; \
	fi; \
	if [[ "$$(uname -s)" != "Darwin" ]]; then \
		echo "mvn is not installed. Automatic install is only supported on macOS in this Makefile." >&2; \
		echo "Install Maven manually for your OS, then rerun make bench-lucene." >&2; \
		exit 1; \
	fi; \
	if ! command -v brew >/dev/null 2>&1; then \
		echo "Homebrew is required to install Maven on macOS." >&2; \
		echo "Install Homebrew from https://brew.sh, then rerun: make install-mvn" >&2; \
		exit 1; \
	fi; \
	echo "Installing Maven with Homebrew..."; \
	brew update; \
	brew install maven; \
	mvn -version | head -n 1

check-java:
	@set -euo pipefail; \
	if ! command -v java >/dev/null 2>&1; then \
		echo "Java 17+ is required for the Lucene benchmark." >&2; \
		if [[ "$$(uname -s)" == "Darwin" ]] && command -v brew >/dev/null 2>&1; then \
			echo "Install it with: brew install openjdk@17" >&2; \
		else \
			echo "Install Java 17+ for your OS and rerun." >&2; \
		fi; \
		exit 1; \
	fi; \
	java -version 2>&1 | head -n 1

check-mvn: install-mvn

$(DATASET):
	@mkdir -p $(BENCH_DIR)
	go run ./cmd/benchgen -rows $(ROWS) -out $(BENCH_DIR) -fields $(FIELDS)
	@echo "Generated: $(DATASET) and $(QUERIES)"

$(QUERIES): $(DATASET)
	@if [[ ! -f "$@" ]]; then go run ./cmd/benchgen -rows $(ROWS) -out $(BENCH_DIR) -fields $(FIELDS); fi

benchdata: $(DATASET) $(QUERIES)

bench-lookupx: $(DATASET) $(QUERIES)
	go run ./cmd/benchlookupx \
		-data $(DATASET) \
		-queries $(QUERIES) \
		-fields $(FIELDS) \
		-loops $(LOOPS) | tee $(LOOKUPX_RESULT)

bench-lookupx-disk: $(DATASET) $(QUERIES)
	go run ./cmd/benchlookupx \
		-data $(DATASET) \
		-queries $(QUERIES) \
		-fields $(FIELDS) \
		-loops $(LOOPS) \
		-disk \
		-disk-dir $(LOOKUPX_DISK_DIR) | tee $(LOOKUPX_DISK_RESULT)

bench-lucene: check-java check-mvn $(DATASET) $(QUERIES)
	cd bench/lucene && mvn -q compile exec:java \
		-Dexec.args="--data ../../$(DATASET) --queries ../../$(QUERIES) --fields $(FIELDS) --loops $(LOOPS)" | tee ../../$(LUCENE_RESULT)

bench-elasticsearch: $(DATASET) $(QUERIES)
	go run ./cmd/benchelasticsearch -url $(ELASTIC_URL) -data $(DATASET) -queries $(QUERIES) -fields $(FIELDS) -loops $(LOOPS) | tee $(ELASTIC_RESULT)

bench-compare: benchdata
	$(MAKE) bench-lookupx ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	$(MAKE) bench-lucene ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	@echo "LookupX result: $(LOOKUPX_RESULT)"
	@echo "Lucene result:  $(LUCENE_RESULT)"

# Like bench-compare, but LookupX persists its index to disk and serves
# queries from a freshly reopened, mmap-backed copy instead of the
# in-memory index it just built, for a like-for-like comparison against
# Lucene's on-disk index.
bench-compare-disk: benchdata
	$(MAKE) bench-lookupx-disk ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR) LOOKUPX_DISK_RESULT=$(LOOKUPX_DISK_RESULT) LOOKUPX_DISK_DIR=$(LOOKUPX_DISK_DIR)
	$(MAKE) bench-lucene ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	@echo "LookupX (disk) result: $(LOOKUPX_DISK_RESULT)"
	@echo "Lucene result:         $(LUCENE_RESULT)"

bench-compare-elasticsearch: benchdata
	$(MAKE) bench-lookupx ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	$(MAKE) bench-elasticsearch ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR) ELASTIC_URL=$(ELASTIC_URL)
	@echo "LookupX result:       $(LOOKUPX_RESULT)"
	@echo "Elasticsearch result: $(ELASTIC_RESULT)"

bench-clean:
	rm -rf $(BENCH_DIR)

test:
	go test ./...

bench:
	go test ./pkg -run '^$$' -bench '^BenchmarkIndexing$$' -benchmem -benchtime=1000x
	go test ./pkg -run '^$$' -bench '^Benchmark(Search|PartitionServing|ConfiguredChargeLookup)$$' -benchmem -benchtime=200ms

SCALE_ROWS ?= 10000,100000,1000000,2000000
bench-scale:
	LOOKUPX_SCALE_ROWS='$(SCALE_ROWS)' go test ./pkg -run '^$$' -bench '^BenchmarkPartitionConcurrency$$' -benchmem -benchtime=512x -timeout=10m

verify-search:
	go test -count=1 ./...
	go test -race -count=1 ./...
	go vet ./...

run:
	go run ./cmd/lookupx

example:
	go run ./examples/basic

zip:
	cd .. && zip -r lookupx.zip lookupx -x 'lookupx/data/*' 'lookupx/benchdata/*'
