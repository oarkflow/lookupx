SHELL := /bin/bash

ROWS ?= 100000
LOOPS ?= 1000
FIELDS ?= sku,title,body,category,price
CPT_FIELDS ?= cpt_code,patient_status,event_dos,work_item_id,owner_id,client_proc_desc,category,price
BENCH_DIR ?= benchdata
DATASET := $(BENCH_DIR)/dataset.jsonl
QUERIES := $(BENCH_DIR)/queries.jsonl
LOOKUPX_RESULT ?= $(BENCH_DIR)/lookupx-result.json
LOOKUPX_DISK_RESULT ?= $(BENCH_DIR)/lookupx-disk-result.json
LOOKUPX_DISK_DIR ?= $(BENCH_DIR)/lookupx-disk-store
LUCENE_RESULT ?= $(BENCH_DIR)/lucene-result.json
ELASTIC_URL ?= http://localhost:9200
ELASTIC_RESULT ?= $(BENCH_DIR)/elasticsearch-result.json
ZIP ?= lookupx.zip

.PHONY: help test bench bench-scale verify verify-search run example zip \
	install-mvn check-java check-mvn \
	benchdata bench-lookupx bench-lookupx-disk bench-lucene bench-elasticsearch \
	bench-compare bench-compare-disk bench-compare-elasticsearch bench-verify bench-clean

.PHONY: bench-compare-cpt

help:
	@echo "LookupX targets"
	@echo "  make test                 Run Go tests"
	@echo "  make verify               gofmt check + vet + tests + race detector"
	@echo "  make example              Run examples/basic (embedded quick start)"
	@echo "  make run                  Start the server (needs .env, see .env.example)"
	@echo "  make bench                Go benchmarks, -benchmem -count=3 (compare with benchstat)"
	@echo "  make benchdata            Generate generic Zipf corpus (ROWS=100000)"
	@echo "  make bench-compare        LookupX (memory) + Lucene on shared corpus"
	@echo "  make bench-compare-disk   LookupX (persisted/reopened) + Lucene"
	@echo "  make bench-verify         Verify top-K IDs match between runners (required)"
	@echo "  make bench-compare-cpt    LookupX + Lucene across CPT autocomplete and general query types"
	@echo "  make bench-elasticsearch  Elasticsearch runner (ELASTIC_URL=...)"
	@echo "  make zip                  Allowlist ZIP (no secrets/local state)"
	@echo "  make bench-clean          Remove generated benchmark data/results"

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
		echo "Java 21+ is required for the Lucene 10.x benchmark." >&2; \
		if [[ "$$(uname -s)" == "Darwin" ]] && command -v brew >/dev/null 2>&1; then \
			echo "Install it with: brew install openjdk@21" >&2; \
		else \
			echo "Install Java 21+ for your OS and rerun." >&2; \
		fi; \
		exit 1; \
	fi; \
	java -version 2>&1 | head -n 1

check-mvn: install-mvn

benchdata:
	go run ./cmd/benchgen -rows $(ROWS) -out $(BENCH_DIR) -fields $(FIELDS)

bench-lookupx: benchdata
	go run ./cmd/benchlookupx \
		-data $(DATASET) \
		-queries $(QUERIES) \
		-fields $(FIELDS) \
		-loops $(LOOPS) | tee $(LOOKUPX_RESULT)

bench-lookupx-disk: benchdata
	go run ./cmd/benchlookupx \
		-data $(DATASET) \
		-queries $(QUERIES) \
		-fields $(FIELDS) \
		-loops $(LOOPS) \
		-disk \
		-disk-dir $(LOOKUPX_DISK_DIR) | tee $(LOOKUPX_DISK_RESULT)

bench-lucene: check-java check-mvn benchdata
	cd bench/lucene && MAVEN_OPTS=--add-modules=jdk.incubator.vector mvn -q compile exec:java \
		-Dexec.args="--data $(abspath $(DATASET)) --queries $(abspath $(QUERIES)) --fields $(FIELDS) --loops $(LOOPS)" | tee $(abspath $(LUCENE_RESULT))

bench-elasticsearch: benchdata
	go run ./cmd/benchelasticsearch -url $(ELASTIC_URL) -data $(DATASET) -queries $(QUERIES) -fields $(FIELDS) -loops $(LOOPS) | tee $(ELASTIC_RESULT)

bench-compare: benchdata
	$(MAKE) bench-lookupx ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	$(MAKE) bench-lucene ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	@echo "LookupX result: $(LOOKUPX_RESULT)"
	@echo "Lucene result:  $(LUCENE_RESULT)"
	@echo "Now run: make bench-verify"

bench-compare-disk: benchdata
	$(MAKE) bench-lookupx-disk ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR) LOOKUPX_DISK_RESULT=$(LOOKUPX_DISK_RESULT) LOOKUPX_DISK_DIR=$(LOOKUPX_DISK_DIR)
	$(MAKE) bench-lucene ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	@echo "LookupX (disk) result: $(LOOKUPX_DISK_RESULT)"
	@echo "Lucene result:         $(LUCENE_RESULT)"
	@echo "Now run: make bench-verify LOOKUPX_RESULT=$(LOOKUPX_DISK_RESULT)"

bench-compare-elasticsearch: benchdata
	$(MAKE) bench-lookupx ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR)
	$(MAKE) bench-elasticsearch ROWS=$(ROWS) LOOPS=$(LOOPS) FIELDS=$(FIELDS) BENCH_DIR=$(BENCH_DIR) ELASTIC_URL=$(ELASTIC_URL)
	@echo "LookupX result:       $(LOOKUPX_RESULT)"
	@echo "Elasticsearch result: $(ELASTIC_RESULT)"

bench-compare-cpt: ROWS = 10000
bench-compare-cpt: check-java check-mvn
	python3 bench/cpt_charge_master.py --rows $(ROWS) --out $(BENCH_DIR)
	go run ./cmd/benchlookupx -data $(DATASET) -queries $(QUERIES) -fields $(CPT_FIELDS) -loops $(LOOPS) | tee $(LOOKUPX_RESULT)
	cd bench/lucene && MAVEN_OPTS=--add-modules=jdk.incubator.vector mvn -q compile exec:java -Dexec.args="--data $(abspath $(DATASET)) --queries $(abspath $(QUERIES)) --fields $(CPT_FIELDS) --loops $(LOOPS)" | tee $(abspath $(LUCENE_RESULT))
	python3 bench/verify.py $(LOOKUPX_RESULT) $(LUCENE_RESULT) --queries $(QUERIES)

bench-verify:
	python3 bench/verify.py $(LOOKUPX_RESULT) $(LUCENE_RESULT) --queries $(QUERIES)

bench-clean:
	rm -rf $(BENCH_DIR)

test:
	go test ./...

# Go micro-benchmarks. -count=3 so benchstat can report variance:
#   make bench > old.txt; make bench > new.txt; benchstat old.txt new.txt
bench:
	go test ./pkg -run '^$$' -bench . -benchtime=100ms -benchmem -count=3

SCALE_ROWS ?= 10000,100000,1000000,2000000
bench-scale:
	LOOKUPX_SCALE_ROWS='$(SCALE_ROWS)' go test ./pkg -run '^$$' -bench '^BenchmarkPartitionConcurrency$$' -benchmem -benchtime=512x -timeout=10m

verify:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	go vet ./...
	go test -count=1 ./...
	go test -race -count=1 ./...

# Backward-compatible alias.
verify-search: verify

run:
	go run ./cmd/lookupx serve -addr 127.0.0.1:8089

example:
	go run ./examples/basic

# Allowlist packaging: only named public paths are included, and secret /
# local-state patterns are excluded even inside them. Never ship .env,
# keys, data, benchmark output, or tooling state.
zip:
	rm -f $(ZIP)
	zip -r $(ZIP) \
		LICENSE README.md CHANGELOG.md ROADMAP.md BENCHMARKS.md \
		SECURITY.md CONTRIBUTING.md CODE_OF_CONDUCT.md \
		.env.example .gitignore .goreleaser.yml .golangci.yml \
		Dockerfile docker-compose.yml Makefile go.mod go.sum web_embed.go \
		.github cmd pkg web config deploy docs examples bench sdk \
		-x '.env' '*/.env' '*.pem' '*.key' 'data/*' 'benchdata/*' '*/target/*' 'target/*' \
		   '.claude/*' '*/.claude/*' '__MACOSX/*' '*/__MACOSX/*' \
		   '*.zip' 'lookupx' 'lookupx.exe' '*.test' 'coverage.out' \
		   '.DS_Store' '*/.DS_Store'
	@echo "Wrote $(ZIP)"
	@unzip -l $(ZIP) | tail -1
