SHELL := /bin/bash

ZIG ?= zig
ZIG_BUILD_FLAGS ?=
UV ?= uv
SCRIPTS_PY := $(UV) run --project ../scripts --locked python
INFERENCE_BIN ?= ./zig-out/bin/antfly

# ====================================================================================
# Build
# ====================================================================================

.PHONY: build test unit-test unit-test-ownership-check antfly-unit-test

build: ## Build the Antfly runtime; optional inference dependencies are provisioned explicitly.
	python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build antfly $(ZIG_BUILD_FLAGS)

test: ## Run the default Zig test aggregate with bounded scheduler memory.
	python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build test $(ZIG_BUILD_FLAGS)

# PR CI uses reusable workflows from main: keep timings and disposable-cache
# policy in the checked-out command so the PR can validate them before merge.
# Catch label/rule drift before compiling the large aggregate. The fixture uses
# the same compiler and production ownership rule, with a negative control.
unit-test-ownership-check:
	ZIG="$(ZIG)" python3 tools/test_local_test_partitions.py LocalTestPartitions.test_shared_root_name_preserves_single_execution

unit-test: unit-test-ownership-check ## Run the existing repository unit gate across libraries, Antfly, and inference.
	@unit_cache_flags=; \
	build_args=($(ZIG_BUILD_FLAGS)); \
	unit_cache_dir="$${ZIG_LOCAL_CACHE_DIR:-}"; \
	for ((i=0; i<$${#build_args[@]}; i++)); do \
		if [ "$${build_args[i]}" = --cache-dir ]; then unit_cache_dir="$${build_args[i+1]:-}"; fi; \
	done; \
	if [ "$${CI:-}" = true ] && { [ "$$(uname -s)" = Linux ] || [ "$$(uname -s)" = Darwin ]; } && [ "$${unit_cache_dir##*/}" = zig-local ]; then \
		unit_cache_dir="$$(python3 tools/prune_completed_test_cache.py --validate-phase "$$unit_cache_dir")" || exit $$?; \
		unit_cache_flags=-Dunit-test-cache-release=true; \
	fi; \
	ANTFLY_TEST_TIMINGS="$${ANTFLY_TEST_TIMINGS:-$${CI:+1}}" python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build unit-test $$unit_cache_flags "$${build_args[@]}"; \
	unit_status=$$?; \
	if [ -n "$$unit_cache_flags" ]; then \
		python3 tools/report_test_cache.py "$$unit_cache_dir" || true; \
		python3 tools/prune_completed_test_cache.py --release-phase "$$unit_cache_dir" || unit_status=$$?; \
	fi; \
	exit $$unit_status

antfly-unit-test: ## Run hermetic Antfly unit tests with bounded scheduler memory.
	python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build antfly-unit-test $(ZIG_BUILD_FLAGS)

# Incremental compilation keeps its state in the watching process, so it only
# pays off with --watch: after the first build, an edit to a storage file
# rebuilds and reruns in seconds instead of minutes.
WATCH_STEP ?= antfly-storage-db-test
WATCH_FILTER ?=
# Zig 0.17's incremental Mach-O linker panics on linked archives
# (TODO(MachO2): load archive). Keep watch usable on macOS, with an override
# for testing newer compilers. Linux retains the measured incremental loop.
ifeq ($(shell uname -s),Darwin)
WATCH_INCREMENTAL ?= false
else
WATCH_INCREMENTAL ?= true
endif

.PHONY: watch

watch: ## Rebuild and rerun WATCH_STEP on every save with incremental compilation (WATCH_FILTER selects tests).
	python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build $(WATCH_STEP) $(if $(filter true,$(WATCH_INCREMENTAL)),-fincremental,-fno-incremental) --watch $(ZIG_BUILD_FLAGS) $(if $(WATCH_FILTER),-- "$(WATCH_FILTER)",)

.PHONY: watch-plans
watch-plans: WATCH_STEP = query-paging-test
watch-plans: ## Watch focused planners without configuring the complete product/test graph.
	python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build --build-file build.focused.zig $(WATCH_STEP) $(if $(filter true,$(WATCH_INCREMENTAL)),-fincremental,-fno-incremental) --watch $(ZIG_BUILD_FLAGS) $(if $(WATCH_FILTER),-- "$(WATCH_FILTER)",)

.PHONY: inference-e2e-models

inference-e2e-models: ## Prefetch the curated inference E2E model set with `antfly inference pull`.
	cd pkg/inference && zig build
	ANTFLY_BIN=$(INFERENCE_BIN) $(if $(ANTFLY_INFERENCE_MODELS_DIR),ANTFLY_INFERENCE_MODELS_DIR=$(ANTFLY_INFERENCE_MODELS_DIR),) $(UV) run --project e2e/inference python e2e/inference/pull_models.py

# ====================================================================================
# TLA+ Verification Commands
# ====================================================================================

.PHONY: generate generated-check tls-compat-check openapi-generate openapi-check mcp-schema-fragments-generate mcp-schema-fragments-check snowball-generate snowball-check sql-grammar-generate sql-grammar-check cabi-header-generate cabi-header-check license-headers license-check tla-tools tla-check tla-list tla-audit tla-clean tla-check-txn tla-check-split tla-check-snap tla-check-lsm tla-check-quepaxa-round tla-check-quepaxa-slow-recovery tla-check-quepaxa-read tla-check-quepaxa-owner tla-check-quepaxa-placement tla-check-quepaxa-application tla-check-quepaxa-result tla-check-quepaxa-membership tla-check-quepaxa-split-placement tla-check-quepaxa-raft-handoff tla-check-quepaxa-to-raft tla-trace tla-trace-raft tla-trace-txn

generate: engine-errors-generate openapi-generate snowball-generate sql-grammar-generate cabi-header-generate source-catalog-generate ## Regenerate checked-in generated sources.

generated-check: engine-errors-check tls-compat-check openapi-check snowball-check sql-grammar-check cabi-header-check source-catalog-check ## Check all checked-in generated sources are current.

# New model/codec failures must retain their identities across runtime units.
.PHONY: engine-errors-generate engine-errors-check
engine-errors-generate:
	$(SCRIPTS_PY) tools/generate_engine_errors.py --zig $(ZIG)

engine-errors-check:
	$(SCRIPTS_PY) tools/generate_engine_errors.py --zig $(ZIG) --check

.PHONY: source-catalog-generate source-catalog-check
source-catalog-generate:
	$(SCRIPTS_PY) tools/check_storage_compilation.py --write-control-catalog

source-catalog-check:
	$(SCRIPTS_PY) tools/check_storage_compilation.py --check-control-catalog

tls-compat-check: ## Verify the checked-in Zig TLS compatibility patch has not drifted.
	@sh lib/httpx/src/tls/check_client_compat.sh

openapi-generate: mcp-schema-fragments-generate
	$(ZIG) build regen-openapi $(ZIG_BUILD_FLAGS)

openapi-check: memory-contracts-check mcp-schema-fragments-check
	$(ZIG) build check-openapi $(ZIG_BUILD_FLAGS)

.PHONY: memory-contracts-check
memory-contracts-check:
	$(SCRIPTS_PY) ../scripts/generate_memory_openapi.py --zig $(ZIG) --check

mcp-schema-fragments-generate:
	$(SCRIPTS_PY) ../scripts/generate_mcp_schema_fragments.py

mcp-schema-fragments-check:
	cd .. && $(UV) run --project scripts --locked python -m unittest scripts.test_generate_mcp_schema_fragments
	$(SCRIPTS_PY) ../scripts/generate_mcp_schema_fragments.py --check

snowball-generate:
	$(ZIG) build regen-snowball $(ZIG_BUILD_FLAGS)

snowball-check:
	$(ZIG) build check-snowball $(ZIG_BUILD_FLAGS)

sql-grammar-generate:
	$(ZIG) build regen-sql-grammar $(ZIG_BUILD_FLAGS)

sql-grammar-check:
	$(ZIG) build sql-grammar-generated-check $(ZIG_BUILD_FLAGS)

cabi-header-generate:
	$(SCRIPTS_PY) ../scripts/packaging/sync_cabi_header.py

cabi-header-check:
	$(SCRIPTS_PY) ../scripts/packaging/sync_cabi_header.py --check

license-headers: ## Add license headers to first-party source files.
	$(SCRIPTS_PY) ../scripts/license_headers.py

license-check: ## Check first-party source files have license headers.
	$(SCRIPTS_PY) ../scripts/license_headers.py --check
	$(SCRIPTS_PY) ../scripts/check_apache_boundary.py

tla-tools: ## Download tla2tools.jar and CommunityModules into ~/.tla-tools.
	@bash ../scripts/tla-tools.sh

# TLA+ checks are sections of specs/tla/**/<Model>.cfgs; see specs/tla/README.md.
# JSON=<path> writes one result per check (JSON Lines); JOBS=<n> sets the
# number of concurrent TLC runs for fast checks and mutants.
TLA_CHECK_OPTS = $(if $(JSON),--json "$(JSON)") $(if $(JOBS),--jobs $(JOBS))

tla-check: tla-tools ## Full TLA+ run (audit, parse, core, fast, heavy, every mutant; tens of minutes). QUICK=1 skips heavy; TIER=<core|fast|heavy|manual> or CHECK=<id> runs a subset.
ifdef CHECK
	@bash ../scripts/tla-check.sh $(TLA_CHECK_OPTS) run $(CHECK)
else ifdef TIER
	@bash ../scripts/tla-check.sh $(TLA_CHECK_OPTS) tier $(TIER)
else ifdef QUICK
	@bash ../scripts/tla-check.sh $(TLA_CHECK_OPTS) quick
else
	@bash ../scripts/tla-check.sh $(TLA_CHECK_OPTS) gate
endif

tla-list: ## List TLA+ check ids with their tiers.
	@bash ../scripts/tla-check.sh list

tla-audit: ## Static hygiene audit of the TLA+ specs (no model checking).
	@bash ../scripts/tla-check.sh audit

tla-clean: ## Remove generated TLA+ configs, TLC state directories, and TTrace files.
	@bash ../scripts/tla-check.sh clean

# Per-model names from before the dispatcher, kept as aliases.
tla-check-txn: tla-tools
	@bash ../scripts/tla-check.sh run AntflyTransaction

tla-check-split: tla-tools
	@bash ../scripts/tla-check.sh run AntflyShardSplit

tla-check-snap: tla-tools
	@bash ../scripts/tla-check.sh run AntflySnapshotTransfer-safety

tla-check-lsm: tla-tools
	@bash ../scripts/tla-check.sh run AntflyLsmLifecycle

tla-trace: tla-tools ## Validate NDJSON files against one Trace* module: TRACE_MODEL=<module> TRACE_FILES=...
ifndef TRACE_MODEL
	$(error TRACE_MODEL is required. Example: make tla-trace TRACE_MODEL=TraceAntflyTransaction TRACE_FILES=/tmp/segment.ndjson)
endif
ifndef TRACE_FILES
	$(error TRACE_FILES is required)
endif
	@bash ../scripts/tla-check.sh $(TLA_CHECK_OPTS) trace $(TRACE_MODEL) $(TRACE_FILES)


tla-check-quepaxa-round: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaRound

tla-check-quepaxa-slow-recovery: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaSlowRecovery

tla-check-quepaxa-read: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaRead

tla-check-quepaxa-owner: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaJobOwner

tla-check-quepaxa-placement: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaAgentPlacement

tla-check-quepaxa-application: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaApplication

tla-check-quepaxa-result: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaResult

tla-check-quepaxa-membership: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaMembership

tla-check-quepaxa-split-placement: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaSplitPlacement

tla-check-quepaxa-raft-handoff: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaRaftHandoff

tla-check-quepaxa-to-raft: tla-tools
	@bash ../scripts/tla-check.sh run QuePaxaToRaft

tla-trace-raft: tla-tools ## Segment and validate live raft traces against Traceetcdraft: TRACE_FILES=...
ifndef TRACE_FILES
	$(error TRACE_FILES is required. Example: make tla-trace-raft TRACE_FILES=/tmp/raft-trace.ndjson)
endif
	@set -e; \
	segdir=$$(mktemp -d); \
	trap 'rm -rf "$$segdir"' EXIT; \
	producer=0; \
	for f in $(TRACE_FILES); do \
	  producer=$$((producer + 1)); \
	  python3 ../scripts/tla-segment-raft-trace.py "$$f" "$$segdir/producer-$$producer"; \
	done; \
	segments=$$(find "$$segdir" -name '*.ndjson' -size +0c | sort); \
	if [ -n "$$segments" ]; then \
	  bash ../scripts/tla-validate-trace.sh -S \
	    -s specs/tla/Traceetcdraft.tla \
	    -c specs/tla/Traceetcdraft.cfg \
	    $$segments; \
	else \
	  echo "No non-empty trace segments found"; \
	  exit 1; \
	fi

tla-trace-txn: tla-tools ## Filter, segment, and validate live transaction traces against TraceAntflyTransaction: TRACE_FILES=...
ifndef TRACE_FILES
	$(error TRACE_FILES is required. Example: make tla-trace-txn TRACE_FILES=/tmp/txn-trace.ndjson)
endif
	@python3 ../scripts/test_tla_filter_txn_trace.py
	@set -e; \
	cfg=$$(bash ../scripts/tla-check.sh config TraceAntflyTransaction); \
	validated=0; \
	tmpfiles=""; tmpdirs=""; \
	trap 'rm -f $$tmpfiles; rm -rf $$tmpdirs' EXIT; \
	for f in $(TRACE_FILES); do \
	  filtered=$$(mktemp); \
	  tmpfiles="$$tmpfiles $$filtered"; \
	  python3 ../scripts/tla-filter-txn-trace.py < "$$f" > "$$filtered"; \
	  if [ -s "$$filtered" ]; then \
	    segdir=$$(mktemp -d); \
	    tmpdirs="$$tmpdirs $$segdir"; \
	    python3 ../scripts/tla-segment-txn-trace.py "$$filtered" "$$segdir"; \
	    segments=$$(find "$$segdir" -name '*.ndjson' -size +0c | sort); \
	    if [ -n "$$segments" ]; then \
	      bash ../scripts/tla-validate-trace.sh -S \
	        -s specs/tla/storage/db/TraceAntflyTransaction.tla \
	        -c "$$cfg" \
	        $$segments; \
	      validated=$$((validated + 1)); \
	    else \
	      echo "SKIP $$f (no non-empty transaction trace segments)"; \
	    fi; \
	  else \
	    echo "SKIP $$f (no spec-compatible transactions after filtering)"; \
	  fi; \
	  rm -f "$$filtered"; \
	done; \
	if [ "$$validated" -eq 0 ]; then \
	  echo "No spec-compatible transactions found after filtering"; \
	  exit 1; \
	fi

# Trace conformance: simulator histories replayed through a Trace* module.
# SCENARIO=distributed-transaction is the default. Other wired runs (each also
# sets TRACE_MODEL_CONFORMANCE to its Trace* module; see specs/tla):
#   SCENARIO=transaction-occ (DOMAIN=transaction, the default)
#   SCENARIO=placement-evidence DOMAIN=placement
#   SCENARIO=node-drain DOMAIN=drain
#   SCENARIO=metadata DOMAIN=raft-ready | host-lifecycle
#   SCENARIO=ha-handoff DOMAIN=ha-handoff
#   SCENARIO=serverless-publication DOMAIN=serverless
#   SCENARIO=managed-index-readiness DOMAIN=derived
#   SCENARIO=metadata DOMAIN=raft VOPR_RUN_ARGS="--transitions 64"
TLA_CONFORMANCE_SCENARIO = $(or $(SCENARIO),distributed-transaction)
HISTORIES ?= 200
TRACE_MODEL_CONFORMANCE ?= TraceAntflyDistributedTransactionRecovery
TLA_CONFORMANCE_DIR ?= .tla-conformance

.PHONY: tla-conformance
tla-conformance: tla-tools ## Record VOPR histories, export, and validate each with TLC: SCENARIO=distributed-transaction HISTORIES=200 [DOMAIN=<vopr tla domain>] [TRACE_SECTION=witness] [VOPR_RUN_ARGS=...] [VOPR=<prebuilt vopr>] [JOBS=n] [TIMEOUT=s]. Results in .tla-conformance/<run>/.
	@if [ -z "$(VOPR)" ]; then python3 tools/run_bounded_zig_build.py --zig "$(ZIG)" -- build vopr-build $(ZIG_BUILD_FLAGS); fi
	@run="$(TLA_CONFORMANCE_DIR)/$$(date +%Y%m%d-%H%M%S)-$(TLA_CONFORMANCE_SCENARIO)"; \
	python3 ../scripts/tla-conformance.py --vopr "$(or $(VOPR),zig-out/bin/vopr)" \
	  --scenario "$(TLA_CONFORMANCE_SCENARIO)" --histories "$(HISTORIES)" --trace-model "$(TRACE_MODEL_CONFORMANCE)" \
	  $(if $(JOBS),--jobs $(JOBS)) $(if $(DOMAIN),--domain $(DOMAIN)) $(if $(TRACE_SECTION),--section $(TRACE_SECTION)) $(if $(TIMEOUT),--timeout $(TIMEOUT)) \
	  $(foreach a,$(VOPR_RUN_ARGS),--run-arg=$(a)) --out "$$run"

# Zig watch uses fanotify; Docker's default seccomp policy blocks it.
.PHONY: watch-linux
watch-linux: WATCH_STEP = query-paging-test
watch-linux: ## Use pinned Linux incremental watch through Docker (default: focused plans).
	@image="antfly-zig-dev:$$(shasum -a 256 toolchain.env | cut -c1-16)"; \
	docker build -f Dockerfile.dev -t "$$image" .. || exit $$?; \
	watch_target=watch; \
	case "$(WATCH_STEP)" in query-paging-test|aggregation-plan-test|mutation-plan-test) watch_target=watch-plans ;; esac; \
	docker run --rm --init -it --security-opt seccomp=unconfined --mount "type=bind,source=$$(cd .. && pwd),target=/workspace" \
	  $(if $(ANTFLY_ZIG_MAX_RSS),-e ANTFLY_ZIG_MAX_RSS,) \
	  "$$image" make "$$watch_target" WATCH_STEP="$(WATCH_STEP)" WATCH_FILTER="$(WATCH_FILTER)" WATCH_INCREMENTAL=true
