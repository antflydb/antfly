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

.PHONY: generate generated-check tls-compat-check openapi-generate openapi-check mcp-schema-fragments-generate mcp-schema-fragments-check snowball-generate snowball-check sql-grammar-generate sql-grammar-check cabi-header-generate cabi-header-check license-headers license-check tla-tools tla-check tla-check-txn tla-check-split tla-check-snap tla-check-lsm tla-check-quepaxa-round tla-check-quepaxa-slow-recovery tla-check-quepaxa-slow-recovery-paired tla-check-quepaxa-slow-recovery-draws tla-check-quepaxa-retry-draw tla-check-quepaxa-retry-draw-concurrent tla-check-quepaxa-retry-draw-later tla-check-quepaxa-retry-draw-extended tla-check-quepaxa-retry-all-phases tla-check-quepaxa-retry-all-phases-later tla-check-quepaxa-retry-all-phases-extended tla-check-quepaxa-delayed-reply tla-check-quepaxa-delayed-overlap tla-check-quepaxa-delayed-later tla-check-quepaxa-read tla-check-quepaxa-read-batch tla-check-quepaxa-maintenance tla-check-quepaxa-owner tla-check-quepaxa-placement tla-check-quepaxa-application tla-check-quepaxa-result tla-check-quepaxa-receipt-window tla-check-quepaxa-membership tla-check-quepaxa-membership-five tla-check-quepaxa-split-placement tla-check-quepaxa-raft-handoff tla-trace-raft tla-trace-txn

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

tla-tools:
	@bash ../scripts/tla-tools.sh

tla-check: tla-check-txn tla-check-split tla-check-snap tla-check-lsm tla-check-quepaxa-round tla-check-quepaxa-read tla-check-quepaxa-read-batch tla-check-quepaxa-maintenance tla-check-quepaxa-owner tla-check-quepaxa-placement tla-check-quepaxa-application tla-check-quepaxa-result tla-check-quepaxa-receipt-window tla-check-quepaxa-membership tla-check-quepaxa-split-placement tla-check-quepaxa-raft-handoff

tla-check-txn: tla-tools
	@echo "==> Model checking transaction spec..."
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/AntflyTransaction.cfg specs/tla/MC.tla \
	  -workers auto -deadlock

tla-check-split: tla-tools
	@echo "==> Model checking shard split spec..."
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/AntflyShardSplit.cfg specs/tla/ShardSplitMC.tla \
	  -workers auto -deadlock

tla-check-snap: tla-tools
	@echo "==> Model checking snapshot transfer spec (safety only, symmetry reduced)..."
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/AntflySnapshotTransfer-safety.cfg specs/tla/SnapshotTransferMC.tla \
	  -workers auto -deadlock

tla-check-lsm: tla-tools
	@echo "==> Model checking LSM lifecycle OOM safety..."
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/AntflyLsmLifecycle.cfg specs/tla/AntflyLsmLifecycle.tla \
	  -workers auto -deadlock

tla-check-quepaxa-round: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1g -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRound.cfg specs/tla/QuePaxaRound.tla \
	  -metadir .zig-cache/tlc/quepaxa-round -workers 2 -deadlock

tla-check-quepaxa-slow-recovery: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx2g -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaSlowRecovery.cfg specs/tla/QuePaxaSlowRecovery.tla \
	  -metadir .zig-cache/tlc/quepaxa-slow-recovery -workers 4 -deadlock

tla-check-quepaxa-slow-recovery-paired: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaSlowRecoveryPaired.cfg specs/tla/QuePaxaSlowRecovery.tla \
	  -metadir .zig-cache/tlc/quepaxa-slow-recovery-paired -workers 3 -deadlock

tla-check-quepaxa-slow-recovery-draws: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaSlowRecoveryDraws.cfg specs/tla/QuePaxaSlowRecovery.tla \
	  -metadir .zig-cache/tlc/quepaxa-slow-recovery-draws -workers 3 -deadlock

tla-check-quepaxa-retry-draw: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryDraw.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-draw -workers 3 -deadlock

tla-check-quepaxa-retry-draw-concurrent: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryDrawConcurrent.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-draw-concurrent -workers 2 -deadlock

tla-check-quepaxa-retry-draw-later: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryDrawLater.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-draw-later -workers 2 -deadlock

tla-check-quepaxa-retry-draw-extended: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryDrawExtended.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-draw-extended -workers 2 -deadlock

tla-check-quepaxa-retry-all-phases: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryAllPhases.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-all-phases -workers 2 -deadlock

tla-check-quepaxa-retry-all-phases-later: tla-tools
	@mkdir -p specs/tla/states
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryAllPhasesLater.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir specs/tla/states/quepaxa-retry-all-phases-later -workers 2 -deadlock

tla-check-quepaxa-retry-all-phases-extended: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRetryAllPhasesExtended.cfg specs/tla/QuePaxaRetryDraw.tla \
	  -metadir .zig-cache/tlc/quepaxa-retry-all-phases-extended -workers 3 -deadlock

tla-check-quepaxa-delayed-reply: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaDelayedReply.cfg specs/tla/QuePaxaDelayedReply.tla \
	  -metadir .zig-cache/tlc/quepaxa-delayed-reply -workers 2 -deadlock

tla-check-quepaxa-delayed-overlap: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaDelayedReplyOverlap.cfg specs/tla/QuePaxaDelayedReply.tla \
	  -metadir .zig-cache/tlc/quepaxa-delayed-overlap -workers 2 -deadlock

tla-check-quepaxa-delayed-later: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaDelayedReplyLater.cfg specs/tla/QuePaxaDelayedReply.tla \
	  -metadir .zig-cache/tlc/quepaxa-delayed-later -workers 2 -deadlock

tla-check-quepaxa-read: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRead.cfg specs/tla/QuePaxaRead.tla \
	  -metadir .zig-cache/tlc/quepaxa-read -workers 2 -deadlock

tla-check-quepaxa-read-batch: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1536m -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaReadBatch.cfg specs/tla/QuePaxaReadBatch.tla \
	  -metadir .zig-cache/tlc/quepaxa-read-batch -workers 2 -deadlock

tla-check-quepaxa-maintenance: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx320m -XX:+UseSerialGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaMaintenance.cfg specs/tla/QuePaxaMaintenance.tla \
	  -metadir .zig-cache/tlc/quepaxa-maintenance -workers 1 -deadlock

tla-check-quepaxa-owner: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaJobOwner.cfg specs/tla/QuePaxaJobOwner.tla \
	  -metadir .zig-cache/tlc/quepaxa-owner -workers 2 -deadlock

tla-check-quepaxa-placement: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaAgentPlacement.cfg specs/tla/QuePaxaAgentPlacement.tla \
	  -metadir .zig-cache/tlc/quepaxa-placement -workers 2 -deadlock

tla-check-quepaxa-application: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaApplication.cfg specs/tla/QuePaxaApplication.tla \
	  -metadir .zig-cache/tlc/quepaxa-application -workers 2 -deadlock

tla-check-quepaxa-result: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaResult.cfg specs/tla/QuePaxaResult.tla \
	  -metadir .zig-cache/tlc/quepaxa-result -workers 2 -deadlock

tla-check-quepaxa-receipt-window: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx1g -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaReceiptWindow.cfg specs/tla/QuePaxaReceiptWindow.tla \
	  -metadir .zig-cache/tlc/quepaxa-receipt-window -workers 2 -deadlock && \
	"$$TLA_JAVA" -Xmx1g -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaReceiptWindowConcurrent.cfg specs/tla/QuePaxaReceiptWindow.tla \
	  -metadir .zig-cache/tlc/quepaxa-receipt-window-concurrent -workers 2 -deadlock

tla-check-quepaxa-membership: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaMembership.cfg specs/tla/QuePaxaMembership.tla \
	  -metadir .zig-cache/tlc/quepaxa-membership -workers 2 -deadlock

tla-check-quepaxa-membership-five: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -Xmx1536m -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaMembershipFive.cfg specs/tla/QuePaxaMembership.tla \
	  -metadir .zig-cache/tlc/quepaxa-membership-five -workers 2 -deadlock

tla-check-quepaxa-split-placement: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -Xmx192m -XX:+UseSerialGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaSplitPlacement.cfg specs/tla/QuePaxaSplitPlacement.tla \
	  -metadir .zig-cache/tlc/split-placement -workers 1 -deadlock

tla-check-quepaxa-raft-handoff: tla-tools
	@mkdir -p .zig-cache/tlc
	source ../scripts/tla-tools.sh && \
	"$$TLA_JAVA" -XX:+UseParallelGC -cp "$$TLA2TOOLS" tlc2.TLC \
	  -config specs/tla/QuePaxaRaftHandoff.cfg specs/tla/QuePaxaRaftHandoff.tla \
	  -metadir .zig-cache/tlc/quepaxa-raft-handoff -workers 2 -deadlock

tla-trace-raft: tla-tools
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

tla-trace-txn: tla-tools
ifndef TRACE_FILES
	$(error TRACE_FILES is required. Example: make tla-trace-txn TRACE_FILES=/tmp/txn-trace.ndjson)
endif
	@python3 ../scripts/test_tla_filter_txn_trace.py
	@set -e; \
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
	        -s specs/tla/TraceAntflyTransaction.tla \
	        -c specs/tla/TraceAntflyTransaction.cfg \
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
