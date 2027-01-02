// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const std = @import("std");
const AntflyRootImports = @import("../../../build_support/antfly/imports.zig").AntflyRootImports;
const selectTestFilters = @import("../../../build_support/antfly/test_support.zig").selectTestFilters;
const compileFiltersWithAnchors = @import("../../../build_support/antfly/test_support.zig").compileFiltersWithAnchors;
const addFilteredTestRunArtifactWithRuntimeFilters = @import("../../../build_support/antfly/test_support.zig").addFilteredTestRunArtifactWithRuntimeFilters;
const addFilteredTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addFilteredTestRunArtifact;
const addCuratedTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact;

pub const AddTestsOptions = struct {
    production_cluster_mod: *std.Build.Module,
    api_http_runtime_test_mod: *std.Build.Module,
    vopr: *std.Build.Module,
    optimize: std.lang.Optimize,
    openapi_root_check: *std.Build.Step.Run,
    antfly_imports: AntflyRootImports,
    antfly_test_mod: *std.Build.Module,
    run_lib_usermgr_tests: *std.Build.Step.Run,
};
pub const AddTestsResult = struct {
    linked_consumer_tests: []const *std.Build.Step.Compile,
    hosted_recovery_tests: [3]*std.Build.Step.Compile,
    hosted_recovery_step: *std.Build.Step,
    standalone_backup_restore_step: *std.Build.Step,
    distributed_query_availability_step: *std.Build.Step,
    public_api_parity_step: *std.Build.Step,
    run_sql_owner_lifecycle_tests: [46]*std.Build.Step.Run,
    run_lib_api_auth_tests: *std.Build.Step.Run,
    run_algebraic_dynamic_template_tests: *std.Build.Step.Run,
    run_lib_api_connections_tests: *std.Build.Step.Run,
    run_lib_api_storage_authority_tests: *std.Build.Step.Run,
    api_table_writes_docid_test_mod: *std.Build.Module,
    write_implementation_tests: *std.Build.Step.Compile,
    public_api_parity_tests: *std.Build.Step.Compile,
    api_table_reads_docid_test_mod: *std.Build.Module,
    run_lib_api_docid_tests: *std.Build.Step.Run,
    api_derived_coverage_test_mod: *std.Build.Module,
    run_lib_api_derived_coverage_tests: *std.Build.Step.Run,
    run_lib_serverless_docid_tests: *std.Build.Step.Run,
    run_api_transactions_docid_tests: *std.Build.Step.Run,
    run_api_table_writes_docid_tests: *std.Build.Step.Run,
    run_api_table_reads_docid_tests: *std.Build.Step.Run,
    run_api_public_table_http_docid_tests: *std.Build.Step.Run,
    run_raft_transition_runtime_docid_tests: *std.Build.Step.Run,
    run_api_table_writes_production_regression_unit_tests: *std.Build.Step.Run,
    run_lib_docid_lifecycle_tests: *std.Build.Step.Run,
};

fn hostedTestModule(b: *std.Build, options: AddTestsOptions, source: []const u8) *std.Build.Module {
    const antfly_imports = options.antfly_imports;
    const test_imports = @import("../../../build_support/antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    const module = b.createModule(.{
        .root_source_file = b.path(source),
        .target = options.antfly_imports.platform_target,
        .optimize = options.optimize,
        .strip = options.antfly_test_mod.strip,
    });
    test_imports.configureConsumer(b, module);
    module.addImport("quepaxa", antfly_imports.quepaxa);
    module.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    module.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    module.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = options.antfly_imports.platform_target,
        .optimize = options.optimize,
        .strip = options.antfly_test_mod.strip,
    });
    storage.addImport("antfly_root", module);
    storage.addImport("antfly_platform", antfly_imports.platform);
    module.addImport("usermgr_storage", storage);
    return module;
}

pub fn addTests(b: *std.Build, options: AddTestsOptions) AddTestsResult {
    const target = options.antfly_imports.platform_target;
    const optimize = options.optimize;
    const openapi_root_check = options.openapi_root_check;
    const antfly_imports = options.antfly_imports;
    const test_imports = @import("../../../build_support/antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    const antfly_test_mod = options.antfly_test_mod;
    const run_lib_usermgr_tests = options.run_lib_usermgr_tests;
    const lake_store_opening_root = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/lake_store_opening_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, lake_store_opening_root);
    lake_store_opening_root.addImport("antfly_source_root", lake_store_opening_root);
    const lake_store_opening_tests = b.addTest(.{
        .name = "lake-store-opening-tests",
        .root_module = lake_store_opening_root,
        .filters = &.{ "lake store opening", "statistics ownership", "statistics frequency" },
        .max_rss = 3 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const lake_store_opening_run = b.addRunArtifact(lake_store_opening_tests);
    lake_store_opening_run.addArg("--require-no-skips");
    b.step("antfly-lake-store-opening-test", "Verify lake provider and partial allocation ownership on opening failure")
        .dependOn(&lake_store_opening_run.step);
    const privacy_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/privacy_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, privacy_mod, true);
    const privacy_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = privacy_mod, .filters = &.{ "privacy", "artifact publication upload", "ordered artifact inventory publication queue", "snappy", "lsm.table_file", "vector replay coalescing cancels and revives" } });
    const privacy_step = b.step("antfly-privacy-test", "Run privacy scan, evidence and transport fence contracts");
    privacy_step.dependOn(&b.addRunArtifact(privacy_tests).step);
    const privacy_transition_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = privacy_mod,
        .filters = &.{ "privacy API and transport contracts", "privacy policy replacement", "privacy new index migration", "privacy model migration", "index alias legacy incarnation", "index alias conditional deletion", "alias deletion rejects validators" },
    });
    b.step("antfly-privacy-transition-test", "Verify policy generation replacement and protected model migration")
        .dependOn(&b.addRunArtifact(privacy_transition_tests).step);

    const owner_readiness_transport_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = privacy_mod, .filters = &.{"privacy compact owner readiness transport"} });
    b.step("cypher-owner-readiness-transport-test", "Verify compact selected-owner HTTP transport budgets and namespaces")
        .dependOn(&b.addRunArtifact(owner_readiness_transport_tests).step);
    const public_api_parity_default_filters = [_][]const u8{
        "empty activation page validates source catalog without probing external parents",
        "SQL API cross-table MERGE retains both source and target range proofs",
        "api http server authenticates bounded online merge owner routes",
        "online merge ingress bounds owner work using the transport clock",
        "online merge private standalone rewrite port pins authority and never fabricates Raft coordinates",
        "online merge private port fences owners cancellation and deadlines before dispatch",
        "online merge private port preserves source recovery errors through foreign runtime dispatch",
        "join planning",
        "public openapi contract module is generated and wired",
        "public enrollment encoding preserves a signed u128 root without JSON rounding",
        "system catalog SQL setting publication requires cluster admin and forwards only an admitted grant",
        "public index publication recovery requires table admin and preserves exact logical scope",
        "store-root enrollment requires cluster admin and forwards only valid possession proof",
        "admin openapi contract module is generated and wired",
        "internal openapi contract module is generated and wired",
        "metadata openapi module generates extractor surface for routed endpoints",
        "usermgr openapi module generates extractor surface for routed endpoints",
        "client openapi module resolves shared refs through owner modules",
        "batch parser accepts supported Go transform op spelling",
        "batch parser accepts pull for exact array values",
        "batch parser rejects every recognized but unsupported transform operator",
        "public table batch handler forwards pull transforms",
        "public table contract exposes migration metadata",
        "api http client round-trips public table management routes",
        "api http server serves status",
        "api http server returns json eval and query builder validation errors",
        "api http server returns json not found for missing query builder table",
        "api http server serves eval response envelope",
        "api http server serves query builder response envelope",
        "api http server query builder infers semantic indexes from table metadata",
        "api http server query builder handles tree graph indexes",
        "api http server query builder replays clarification decisions",
        "api http server serves secrets crud when backed by a local store",
        "api http server lists secrets status without a local secret store",
        "api http server rejects secret writes without a local secret store",
        "api http server serves table lookup with version header",
        "api http server serves table scan as ndjson",
        "api http server routes table query through read schema full text index",
        "api http server serves table query response envelope",
        "api http server query string boolean controls survive reopen",
        "query string stopword pruning survives worker transport",
        "api http server executes public Query filter roots and compositions",
        "public table query handler preserves structured filter and hierarchy diagnostics",
        "query dependency errors expose a stable JSON retry contract",
        "api http server serves retrieval agent response envelope",
        "api http server serves table batch writes",
        "api http server routes table batches through the batch commit hook",
        "api http server coordinated batch outcomes retain prepared names and conflict keys",
        "api http server rewrite job authorization follows the complete cohort",
        "auto bulk max-window request waits for idle finish",
        "auto bulk group writes release leases so idle finish can publish",
        "auto bulk background finish skips entries with active foreground leases",
        "provisioned table write source seeds doc identity namespace from table range",
        "provisioned table write source cached runtime status does not fetch catalog coverage",
        "managed startup catch-up uses provided indexes json without catalog fetch",
        "managed startup catch-up marks FileNotFound index open terminal degraded",
        "managed startup catch-up preserves restore repair debt while index load is terminal",
        "managed startup catch-up defers while shared bulk ingest state is active",
        "idle startup runtime status preserves live empty cached status",
        "idle startup completion cannot downgrade a superseding live index status",
        "api http server serves table batch transforms",
        "api http server updates local table schema through bound write source",
        "api http server serves public transaction commit route",
        "api http server surfaces structured participant diagnostics for unavailable transaction commits",
        "api http server surfaces structured decision conflicts for transaction commits",
        "api http server surfaces structured torn-state conflicts when txn record is missing",
        "api http server surfaces structured torn-state conflicts when txn record is corrupted",
        "api http server serves transaction session cleanup route",
        "api http server serves table metadata list and detail",
        "api http server serves runtime schema debug on table and index detail",
        "api http server serves table index metadata routes",
        "api runtime status upsert keeps one authoritative observation per group",
        "api index status uses read runtime status without consulting write source",
        "api index status refreshes synthetic configured index status from write source",
        "api index status refreshes writer when read snapshot omits requested index",
        "api index status prefers current same-name incarnation from write source",
        "api index status uses propagated remote store runtime status",
        "api index status ignores propagated runtime status from removed owner",
        "api index status reports missing remote shard as not ready",
        "single embeddings index encoder keeps backfill active while enrichment replay lags",
        "api http server serves local index runtime status",
        "api http server join planner uses complete fresh local stats before metadata publication",
        "api http server serves provisioned index runtime backfill status across shards",
        "table contract rejects unsupported index kinds before catalog admission",
        "table contract keeps operational create request failures on the internal error path",
        "api http server rejects unsupported table index before metadata publication",
        "api http server serves table create and drop",
        "api http server table create waits for every placed leader",
        "api http server serves table metadata routes against real metadata service",
        "api http server create table with replication sources returns encoded table detail",
        "api http server lists cluster backups through public route",
        "api http server returns retryable not leader when cluster backup read barrier times out",
        "api http server fails closed when backup fences are unsupported",
        "api http server cluster backup succeeds after load balanced metadata timeout retry",
        "api http server does not advertise a retry after cluster backup side effects begin",
        "cluster backup retains its fenced attempt after an ambiguous table outcome",
        "table backup retry preserves the retained ambiguous generation",
        "public metadata mutation retries transient authority loss only within its deadline",
        "api http server rejects restore before persistence without an asynchronous worker",
        "configured api http server attaches durable restore job persistence",
        "restore job observation authorizes one replicated record and retries authority loss",
        "restore job list paginates after authorization filtering",
        "restore job list bounds authorization scans with an empty continuation page",
        "api http server backs up and restores a table through public routes",
        "api http server cluster overwrite restores from read-only repository without dropping live table",
        "api http server durability-pending restore preserves committed metadata",
        "api http server cluster restore rehydrates extension metadata",
        "api http server prefers metadata-owned restore over inline write-source restore",
        "api http server does not retry authoritative metadata table-exists conflict",
        "api http server retries interrupted metadata restore publication",
        "api query contract parses direct JSON-pointer path aliases",
        "api query contract scalar evidence preserves JSON-shaped plaintext bytes",
        "api query contract structured dollar projection never exposes internal fields",
        "api query contract serializes derived hierarchy ancestry",
        "api query contract serializes mention evidence hierarchy",
        "api query contract validates canonical hierarchy controls",
        "native member traversal requires producer and private parent admission",
        "native member ancestry ignores payload source and unit identities",
        "reshapeChunkBackedResult hydrates direct chunk ancestors",
        "native member parent admission uses exact source candidates",
        "native member value verification retains scan policy and work budgets",
        "native member verification preserves candidate provenance after native filtering",
        "query max score preserves negative relevance scores",
        "query hit exposes relevance score and raw vector distance separately",
        "query merge orders pure dense results by descending relevance score",
        "query parser accepts graph pattern searches",
        "query parser treats explicit graph document fields as a projection",
        "api http server serves fielded full-text search through mcp tools",
        "api query contract canonicalizes public Query filter roots and compositions",
        "api query contract keeps filter carriers out of vector fusion",
        "api query contract accepts multi_match bool_prefix full text",
        "api query contract bounds public fuzzy integers without narrowing traps",
        "api query contract preserves supported match options and rejects semantic loss",
        "api query contract preserves nested direct boosts and rejects ambiguous scoring roots",
        "api query contract accepts explicit empty public boolean branches",
        "api query contract preserves schema-dependent canonical ranges",
        "api query contract preserves text native public filter variants",
        "api query contract accepts text-index queries in canonical boolean filters",
        "api query contract expands text-index document filter bindings",
        "api query contract keeps text-index bindings in bool must non-scoring",
        "api query contract keeps full text binding references non-scoring",
        "api query contract retains structured bindings beside text bindings",
        "api query contract retains structured dependencies of text bindings",
        "api query contract classifies transitive text binding dependencies",
        "api query contract rejects unused bindings with unknown syntax",
        "api query contract splits mixed structured and text binding conjunctions",
        "api query contract binding expansion observes zero timeout",
        "api query contract honors caller absolute deadline during normalization",
        "api query contract expansion budget checks its absolute deadline",
        "api query contract final binding validation observes caller deadline",
        "api query contract limits binding expansion growth not input size",
        "api query contract bounds expanded binding output bytes",
        "api query contract combines public and internal filter representations losslessly",
        "structured filter grammar validates ranges without a runtime schema",
        "api query contract preserves canonical structured compounds without speculative parsing",
        "api query contract cleans up partially parsed direct query arrays",
        "api query contract reports the failing nested filter node",
        "api query contract classifies typed filter errors as validation errors",
        "api query contract applies one inclusive depth limit to filter dependencies",
        "api query contract distinguishes explicit zero from implicit pure should minimum",
        "api query contract orders forward document filter dependencies",
        "api query contract rejects invalid document filter dependency graphs",
        "api query contract keeps compact ref fields distinct from binding references",
        "api query contract keeps should optional beside required filters",
        "encode query request losslessly carries optional should and named filter bindings",
        "encode query request rejects duplicate named filter bindings",
        "encode query request round-trips all public phrase geo and ip queries",
        "encode query request round-trips every scalar Query text variant",
        "encode query request round-trips schema valid multi match boosts",
        "encode query request rejects invalid public phrase geo and ip values",
        "optional pure should preserves zero baseline and text scores",
        "remote query preserves optional should and named filter bindings",
        "api query contract graph evaluation preserves base hit paging and shard windows",
        "distributed reranking widens retrieval and stays coordinator owned",
        "reranker candidate and output windows have distinct bounds",
        "reranker admission precedes candidate rendering",
        "reranker component paging includes the post-rerank offset",
        "reranker paging preserves the underlying retrieval total",
        "native join binds the retained right reader",
        "distributed join pinned shuffle",
        "distributed join context forwards one absolute deadline to every query callback",
        "distributed join ownership and transport failures remain retryable and fail closed",
        "distributed join search hit JSON normalizes non-finite scores",
        "distributed join unmatched worker returns only unmatched synthetic hits",
        "distributed join applies auth row filter to right table filter query",
        "distributed join filters accept the structured query",
        "distributed join preserves native public filters when adding join predicates",
        "scan request errors map to stable client responses",
        "httpx antfly reads preserve availability and terminal failures",
        "httpx lookup revalidates missing catalog bindings across restore",
        "httpx antfly scan honors optional body and documented bad requests",
        "httpx antfly scan reports a stale owner descriptor as temporarily unavailable",
        "httpx multi batch route uses the batch commit hook and public response contract",
        "httpx stable transaction commit durably hands off recovery before acknowledgement",
        "httpx model replacement owns responses and fences the observed catalog",
        "public transaction preparation generation transition is retryable without outcome claims",
        "httpx shared registrar keeps root probes and rejects removed data aliases",
        "httpx storage maintenance routes call typed operations directly",
        "httpx antfly routes require auth and enforce admin middleware",
        "httpx relational row query mutation endpoints enforce exact versions and schema epochs",
        "httpx SQL",
        "httpx retained read",
        "httpx hidden handoff receipt rejects public caller even in legacy internal mode",
        "httpx private schema preparation",
        "httpx FK source control rejects missing service token in legacy internal mode",
        "hidden generation handoff receipt requires exact scoped read-index request",
        "hidden generation handoff identity requires exact scoped read-index request",
        "api.sql.execution.execution.",
        "api.sql.transport.pgwire.",
        "api.sql_session",
        "api.sql_prepared",
        "HTTP connection record",
        "HTTP connection DISCARD",
        "HTTP connection recovers",
        "HTTP connection keeps",
        "HTTP connection reconciles",
        "HTTP connection publishes",
        "direct public transaction routes exclude connection-owned sessions",
        "api.sql_catalog",
        "api.sql_truncate",
        "api.sql_schema_cache",
        "api.sql_retained_snapshot",
        "SQL typed mutation boundary",
        "SQL JSON null metadata",
        "SQL domain session handoffs",
        "SQL domain distributed prepare",
        "SQL session metadata",
        "SQL staged statements",
        "relational row query coordinator",
        "httpx antfly schema update returns full table status after projection",
        "httpx antfly schema update owns self partial support and requires coordinated publication",
        "httpx schema patch merges at the authority and accepts version zero ETag",
        "schema ETags are strong and preserve version zero",
        "request context observes cancellation before deadline",
        "admission reservation releases exactly once",
        "probe operations distinguish health from readiness",
        "unsupported maintenance operations fail before transport adaptation",
        "storage maintenance typed operations run without an HTTP request",
        "httpx owned response preserves retryable JSON metadata",
        "httpx query admission rejects saturated queries without blocking control routes",
        "httpx query admission releases a cancelled query slot",
        "httpx query admission treats zero capacity as unlimited",
        "httpx write admission rejects saturated table mutations",
        "httpx inference connection uses the configured shared admission owner",
        "local inference connection admission is owned exactly once by its target",
        "httpx inference connection preserves upstream retry guidance",
        "request admission bounds positive capacity and preserves unlimited mode",
        "shared application admission covers MCP query and write operations",
        "compiled stored filters honor canonical JSON pointer fields and escapes",
        "jsonDocMatchesPatternFilter supports stored structured filters",
        "stored term filters preserve JSON scalar kinds",
        "api http invalid filter query response names the offending node",
        "api http unsupported filter query response names the offending node",
        "api http server drop table observes metadata absence before local cleanup",
    };
    // Native integration fixtures instantiate a complete cluster. Keep that
    // code-generation working set separate from the transport/SQL contracts;
    // the former combined object exceeded CI's entire 20 GiB compiler budget.
    const public_api_integration_filters = [_][]const u8{
        "public api smoke integration creates table inserts and queries documents",
        "public api integration supports hybrid query pruner and reranker",
        "provisioned table write source routes batch writes across ranges",
        "public api integration recreates managed embeddings index after corrupt artifact",
    };
    // Unlinked storage roots cannot serve the statement installation RPC.
    // Exercise distributed requests in the same profile as hosted SQL.
    const hosted_public_tests = b.addTest(.{
        .name = "hosted-public-api",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("hosted-public-api", b.graph.host.result, target.result, optimize, 0),
        .root_module = hostedTestModule(b, options, "pkg/antfly/src/api_hosted_public_test_root.zig"),
        .filters = &.{
            "public api split integration uses distributed global text stats for bm25 and significant_terms",
            "public api multi-node integration routes CRUD from a non-host node",
            "public api joins share a statement across mounted document tables",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_public_run = addFilteredTestRunArtifact(b, hosted_public_tests);
    hosted_public_run.addArg("--require-no-skips");
    b.step("hosted-public-api-test", "Run public joins, split statistics, and non-host routing against enrolled voters").dependOn(&hosted_public_run.step);
    // An explicit compile filter already selects one small closure. Preserve
    // the legacy single-owner focused path instead of compiling/running it in
    // both shards. Runtime-only filters use the fixed buckets and union audit.
    const focused_public_api_compile = selectTestFilters(b, &.{}).len != 0;
    const public_api_integration_runtime_filters: []const []const u8 = &public_api_integration_filters;
    const public_api_integration = @import("linked_tests.zig").add(b, .{
        .name = "public-api-integration",
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, public_api_integration_runtime_filters),
        .max_rss = 0,
    });
    const public_api_parity_runtime_filters = selectTestFilters(b, &public_api_parity_default_filters);
    const public_api_parity = @import("linked_tests.zig").add(b, .{
        .name = "public-api-parity",
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, public_api_parity_runtime_filters),
        // The macOS debug root includes the complete public transport,
        // generated-contract, and native-index surface. Debug test
        // compilation has a measured native floor in testCompileMaxRss;
        // retain this authored fallback for unmeasured host profiles.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 15 else 7) * 1024 * 1024 * 1024,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const public_api_parity_tests = public_api_parity.executable;
    const public_api_compile_step = b.step("public-api-parity-compile", "Compile public API contract and integration owners without running fixtures");
    public_api_compile_step.dependOn(&public_api_parity_tests.step);
    public_api_compile_step.dependOn(&public_api_integration.executable.step);
    public_api_compile_step.dependOn(&hosted_public_tests.step);
    const test_support = @import("../../../build_support/antfly/test_support.zig");
    const direct_public_step = b.step("direct-public-api-test", "Run public operations with direct storage writers");
    test_support.addOwnerTestRuns(b, direct_public_step, &.{
        .{ .artifact = public_api_integration.executable, .filters = &public_api_integration_filters },
    }, &.{});
    const public_api_parity_test_step = b.step("public-api-parity-test", "Run focused stateful public API parity tests");
    // A focused parity compile already includes matching direct integration
    // tests. The enrolled-voter fixtures always live in a separate root.
    const owners = [_]test_support.OwnerTests{
        .{ .artifact = public_api_parity_tests, .filters = public_api_parity_runtime_filters },
        .{ .artifact = hosted_public_tests, .filters = hosted_public_tests.filters },
        .{ .artifact = public_api_integration.executable, .filters = &public_api_integration_filters },
    };
    const selected_owners: []const test_support.OwnerTests = if (focused_public_api_compile) owners[0..2] else &owners;
    test_support.addOwnerTestRuns(b, public_api_parity_test_step, selected_owners, &.{});
    public_api_parity_test_step.dependOn(&openapi_root_check.step);

    const lib_api_auth_default_filters = [_][]const u8{
        "durable external destinations",
        "trusted principal table operations",
        "trusted principal replication grants",
        "storage migration job observation preserves admitted and unpublished catalog state",
        "storage migration command admission fences delayed starts across handlers",
        "api http server requires auth on public routes when enabled",
        "continuous HA rejects non-replicated public mutations before handlers",
        "HA mutation middleware fails closed for unregistered HTTP methods",
        "continuous HA freezes pre-existing restore workers and resumption",
        "continuous HA allows a configured RemoteApply batch write",
        "api http server document scan requires table read permission",
        "api http server does not replay create when local reconcile lease is lost",
        "api http server returns retryable not leader when metadata proposal is dropped",
        "api http server returns retryable not leader through public table adapter mutation",
        "api http server returns retryable not leader when cluster backup read barrier times out",
        "api http server fails closed when backup fences are unsupported",
        "api http server cluster backup succeeds after load balanced metadata timeout retry",
        "api http server does not advertise a retry after cluster backup side effects begin",
        "cluster backup retains its fenced attempt after an ambiguous table outcome",
        "table backup retry preserves the retained ambiguous generation",
        "typed HA route operation dispatches admin and internal executors",
        "typed HA route operation requires exact bearer token for internal replication routes",
        "api http server forbids non-admin secret access when auth is enabled",
        "api http server query builder requires table read permission when auth is enabled",
        "global multi-query rechecks live permission before each table result",
        "api http server restricts runtime schema debug to admins when auth is enabled",
        "api http server serves user management routes when auth is enabled",
        "api http server serves api key and row filter routes",
        "api http server returns json user auth errors",
        "document artifact routes declare read and admin permissions",
        "api http server durably retries table repair job when background submit is closing",
        "api http server serves MCP and hides A2A by default",
        "api http server serves MCP and opted-in A2A protocol surfaces",
        "api http server serves ARD catalogs with public bootstrap and authenticated tenant entries",
        "api http server requires auth for ARD tenant catalog when auth is enabled",
        "api http server serves ARD OpenAPI, skill, resource, and registry endpoints",
        "api http server filters extension mcp tools by trusted principal table permissions",
        "api http server serves document lookup through mcp tool",
        "ARD search filters scoped catalog entries",
        "ARD search requires text while explore accepts filter-only requests",
        "ARD search supports publisher and metadata filters",
        "ARD search validates federation and returns referral envelope",
        "ARD explore returns requested facet buckets over scoped entries",
        "ARD catalog entries contain required value or reference fields",
        "ARD catalog omits A2A discovery when disabled",
        "ARD catalog resolves artifact urls against configured base url",
        "ARD MCP descriptors resolve endpoints against configured base url",
        "ARD catalog hides admin-only built-in skills from non-admin entries",
        "ARD catalog applies declared table permissions to built-in skills",
        "ARD extension package entries use trust provenance for artifact digests",
        "ARD search supports extension metadata filters",
        "ARD profile filter keeps only profile-compatible skills",
        "ARD built-in skills ship source-controlled markdown for every manifest entry",
        "ARD visible skills follow catalog permissions for MCP skill listings",
        "auth row filter resolver expands username references",
        "auth row filter resolver does not parse unused malformed metadata",
        "auth row filter resolver expands metadata references",
        "auth row filter resolver fails closed for missing or incompatible identity values",
        "auth row filter validator bounds policy tree depth before materialization",
        "auth row filter resolver shares one bounded metadata expansion budget",
        "auth row filter resolver expands role references",
        "auth row filter validator accepts username references",
        "auth row filter admission requires executable Zig filter syntax",
        "auth row filter resolver rejects unsupported auth paths",
        "auth row filter validator rejects malformed auth node",
        "effective resolved row filter combines table and wildcard",
        "artifact operations apply source document row filter visibility",
        "scan line key uses reserved _id document identity",
    };
    const lib_api_auth_runtime_filters = selectTestFilters(
        b,
        &lib_api_auth_default_filters,
    );
    // Large native Debug auth objects need the same relocatable-object and
    // native final-link path as the public API suite.
    const lib_api_auth = @import("linked_tests.zig").add(b, .{
        .name = "api-auth-tests",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("api-auth-tests", b.graph.host.result, target.result, optimize, if (target.result.os.tag == .macos) 12 * 1024 * 1024 * 1024 else 0),
        .root_module = antfly_test_mod,
        .filters = lib_api_auth_runtime_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const lib_api_auth_tests = lib_api_auth.executable;
    const run_lib_api_auth_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_api_auth_tests,
        lib_api_auth_runtime_filters,
    );
    run_lib_api_auth_tests.step.dependOn(&openapi_root_check.step);
    const lib_api_auth_test_step = b.step("antfly-api-auth-test", "Run focused API auth/usermgr HTTP tests");
    lib_api_auth_test_step.dependOn(&run_lib_api_auth_tests.step);
    const completion_owner_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{ "completion live owner", "routing clones exclude operational and schema payloads" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("completion-owner-admission-test", "Verify authoritative current completion owner capture and deadlines").dependOn(&b.addRunArtifact(completion_owner_tests).step);
    const completion_begin_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{"completion begin wire"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("completion-begin-wire-test", "Verify frozen completion BEGIN encoding and downgrade rejection").dependOn(&b.addRunArtifact(completion_begin_tests).step);
    const source_checkpoint_read_filters = &.{"source checkpoint observation"};
    const source_checkpoint_read_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = source_checkpoint_read_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("source-checkpoint-read-test", "Verify qualified read-only native checkpoint recovery and strict evidence")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, source_checkpoint_read_tests, source_checkpoint_read_filters).step);
    const source_authority_filters = &.{ "source checkpoint authority", "metadata.source_control.", "metadata.source_delivery." };
    const source_authority_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, source_authority_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("source-checkpoint-authority-test", "Verify persistent checkpoint binding and confirmed metadata before admission").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, source_authority_tests, source_authority_filters).step);
    const api_kernel_abi_filters = &.{ "API kernel", "API imported runtime capability" };
    const api_kernel_abi_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, api_kernel_abi_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("api-kernel-abi-test", "Verify API callback layout and rejection of incompatible contexts").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, api_kernel_abi_tests, api_kernel_abi_filters).step);
    const source_plan_http_filters = &.{"source plan HTTP"};
    const source_plan_http_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, source_plan_http_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("source-plan-http-test", "Verify authenticated bounded source plan ingress and uncertainty contracts").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, source_plan_http_tests, source_plan_http_filters).step);
    const history_capability_filters = &.{ "internal capabilities advertise only the serving history apply profile", "internal namespace requires a service principal except hot standby", "source plan HTTP", "history control ingress", "history control client", "history page ingress", "history page client", "history grant ingress", "history grant client", "history resolution ingress", "history resolution client", "history publication ingress", "history publication client", "history owner ingress", "history owner client", "history decision ingress", "history decision client" };
    const history_capability_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, history_capability_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const history_capability_run = addFilteredTestRunArtifactWithRuntimeFilters(b, history_capability_tests, history_capability_filters);
    b.step("history-serving-capability-test", "Verify serving-profile retention protocol advertisement and internal authentication boundary").dependOn(&history_capability_run.step);
    b.step("history-retained-rpc-test", "Verify bounded retained-history control/page RPC and service authentication").dependOn(&history_capability_run.step);
    lib_api_auth_test_step.dependOn(&history_capability_run.step);
    const alias_http_tests = b.addTest(.{
        .name = "index-alias-http-tests",
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{ "index alias", "typed internal HTTP errors preserve conflict semantics", "hot-standby mutation inventory JSON", "hot-standby public non-GET route matrix" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_alias_http_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, alias_http_tests, &.{ "index alias", "typed internal HTTP errors preserve conflict semantics", "hot-standby mutation inventory JSON", "hot-standby public non-GET route matrix" });
    b.step("antfly-index-alias-http-test", "Verify alias routes, table permissions and readiness over HTTP").dependOn(&run_alias_http_tests.step);
    lib_api_auth_test_step.dependOn(&run_alias_http_tests.step);

    // The real MCP transport/database security regression does not need the
    // monolithic library discovery root or its full-suite memory reservation.
    const mcp_auth_filters = &.{ "MCP restore forwards destination policy", "api http server serves document lookup through mcp tool", "trusted principal table operations", "api http server serves stateless mcp discovery skills tasks and confirmations", "api agent task ids carry kind and job id", "api agent jobs delegate only rebuildable credentials", "api agent job driver runs only where it owns" };
    const mcp_auth_tests = b.addTest(.{
        .name = "api-mcp-auth-tests",
        .root_module = options.api_http_runtime_test_mod,
        .filters = mcp_auth_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    b.step("antfly-api-mcp-auth-test", "Run real MCP trusted-principal authorization regressions")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, mcp_auth_tests, mcp_auth_filters).step);

    const replication_receipt_filters = &.{"subscription receipt RPC"};
    const replication_receipt_tests = b.addTest(.{
        .name = "api-replication-receipt-tests",
        .root_module = options.api_http_runtime_test_mod,
        .filters = replication_receipt_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const replication_receipt_run = addFilteredTestRunArtifactWithRuntimeFilters(b, replication_receipt_tests, replication_receipt_filters);
    replication_receipt_run.addArg("--require-no-skips");
    b.step("antfly-api-replication-receipt-test", "Verify private subscription receipt routing and authority").dependOn(&replication_receipt_run.step);

    const source_merge_filters = &.{"linear merge"};
    const source_merge_tests = b.addTest(.{
        .name = "api-source-merge-tests",
        .root_module = options.api_http_runtime_test_mod,
        .filters = source_merge_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    b.step("antfly-api-source-merge-test", "Run bounded source LinearMerge regressions")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, source_merge_tests, source_merge_filters).step);

    const authorization_sink_filters = [_][]const u8{
        "api http server document scan requires table read permission",
        "global multi-query rechecks live permission before each table result",
        "transaction principals bind sessions to credential identity",
        "api transaction sessions enforce principal permissions and row filters",
        "stored destination admission requires write permission on every eventual sink",
        "query builder runtime preflight injects mandatory row filter",
        "stored destination envelopes cannot be forged and validate on resume",
        "stored destination grants bind credential source and live permissions",
        "api http client forwards bounded raft batch routing context without allocation",
        "internal service request signing uses the transport clock authority",
        "api http client authenticates only the internal API namespace",
        "MCP document sampling pushes mandatory row filters into storage scans",
        "internal service credentials cannot authorize public inference routes",
        "legacy restore jobs resume only when backed-up definitions are sink free",
        "failed destination authorization refresh reuses the idempotent restore job",
        "destination authorization adoption requires source table admin",
        "legacy stored destinations can be adopted idempotently",
        "api http server cluster restore",
        "cluster restore repository errors preserve operational failure semantics",
        "internal namespace requires a service principal except hot standby",
        "usermgr api key permission intersection narrows owner and key wildcards",
        "httpx internal control routes call typed operations directly",
    };
    const authorization_sink_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &authorization_sink_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_authorization_sink_tests = addFilteredTestRunArtifact(b, authorization_sink_tests);
    run_authorization_sink_tests.step.dependOn(&openapi_root_check.step);
    const authorization_sink_test_step = b.step(
        "antfly-api-authorization-sink-test",
        "Run exploit regressions for API authorization sinks",
    );
    authorization_sink_test_step.dependOn(&run_authorization_sink_tests.step);
    authorization_sink_test_step.dependOn(&run_lib_usermgr_tests.step);

    const authorization_audit_step = b.step(
        "authorization-audit",
        "Run the authorization sink audit and broader API auth suite",
    );
    authorization_audit_step.dependOn(authorization_sink_test_step);
    authorization_audit_step.dependOn(lib_api_auth_test_step);

    const algebraic_dynamic_template_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "dynamic template",
            "child cardinality cache",
            "public algebraic index definitions",
            "metadata.algebraic schema regeneration",
            "db managed algebraic admission builds and reopens",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_algebraic_dynamic_template_tests = b.addRunArtifact(algebraic_dynamic_template_tests);
    run_algebraic_dynamic_template_tests.step.dependOn(&openapi_root_check.step);
    const lib_storage_maintenance_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "storage maintenance requires an asynchronous backend runtime",
            "storage maintenance coordinator is idempotent and single flight",
            "storage maintenance job ids are namespaced by server boot",
            "storage maintenance cancellation reaches a cooperative engine",
            "storage maintenance shutdown fences and drains its backend runtime owner",
            "storage maintenance snapshots remain valid after retention pruning",
            "storage maintenance append allocation failure does not wedge coordinator",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_storage_maintenance_tests = addFilteredTestRunArtifact(b, lib_storage_maintenance_tests);
    const lib_storage_maintenance_test_step = b.step("antfly-storage-maintenance-test", "Run storage maintenance coordinator ownership and concurrency tests");
    lib_storage_maintenance_test_step.dependOn(&run_lib_storage_maintenance_tests.step);

    const api_connections_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_connections_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_connections_test_mod, true);
    api_connections_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lib_api_connections_tests = b.addTest(.{
        .root_module = api_connections_test_mod,
        .filters = &.{
            "object probe cache identity covers every bucket and credential source",
            "gateway and object probes retain cached worker errors",
            "connection filesystem probes use the explicit filesystem authority",
            "connection cache remains valid across every allocation failure",
            "build response exposes embedded inference as a local connection",
            "inference connection operations are allowlisted",
            "inference admission ownership uses explicit connection identity",
            "inference connection URLs require an HTTP origin",
            "build response reports mock connected and types filter",
            "build response reports configured external io connections",
            "build response reports configured web search connections",
            "build response includes cdc replication sources with generic cdc kind",
            "include param parsing",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_connections_tests = addFilteredTestRunArtifact(b, lib_api_connections_tests);
    const lib_api_connections_test_step = b.step("antfly-api-connections-test", "Run connection inventory and probe-admission tests");
    lib_api_connections_test_step.dependOn(&run_lib_api_connections_tests.step);

    const api_storage_authority_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_storage_authority_test_root.zig"),
        .target = target,
        .strip = antfly_test_mod.strip,
        .optimize = optimize,
    });
    test_imports.configure(b, api_storage_authority_test_mod, true);
    api_storage_authority_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lib_api_storage_authority_tests = b.addTest(.{
        .name = @import("test_owner_names.zig").api_storage_authority,
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss(@import("test_owner_names.zig").api_storage_authority, b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 10 else 7) * 1024 * 1024 * 1024),
        .root_module = api_storage_authority_test_mod,
        .filters = selectTestFilters(b, &.{
            "portable backup manifest rejects partial per-shard accepted generation proof",
            "public table backup and restore require named connections",
            "public table backup handler rejects an existing backup id",
            "public table backup handler exposes non-retryable fenced outcomes",
            "backup preparation preserves interruption errors",
            "backup clients preserve remote WAL budget failures by code",
            "cold serving document batch acknowledges during startup preparation",
            "backup fence headers require a complete canonical fence",
            "fenced backup forwarding treats post-send transport failure as ambiguous",
            "hosted backup fanout",
            "api http server retries interrupted metadata restore publication",
            "distributed restore verifies Go portable artifact bytes before metadata publication",
            "request context observes cancellation before deadline",
            "cluster backup APIs require named connections",
            "cluster backup vtable preserves request context and canceled ingress stops before parsing",
            "cluster backup format defaults portable and preserves explicit native",
            "cluster backup format one-table adapter keeps artifact IDs isolated",
            "cluster backup and restore reject duplicate table selectors",
            "backup API requests reject unknown operational fields",
            "backup manifest round trips through metadata path",
            "current Go portable metadata envelope materializes into a verified Zig manifest",
            "current Go portable metadata parsing is allocation failure safe",
            "current Go portable cluster envelope resolves table metadata ids",
            "restore admission validates the stable newest current Go attempt",
            "current Go table metadata identity matches the producer derivation",
            "current Go attempt parser is strict in one pass",
            "current Go migration head is strict",
            "current Go migration head selects only the digest-pinned marker",
            "current Go migration head rejects marker digest mismatch",
            "portable artifact availability rejects empty and non-regular local payloads",
            "remote uri canonicalizes object prefix separators",
            "remote uri keeps the storage account of azure authorities",
            "remote backup metadata reads are size bounded",
            "remote backup key joins canonicalize only the prefix boundary",
            "cluster backup list uses top-level remote manifests without recursing into payloads",
            "cluster backup selectors resolve raw and display collisions without CLI delimiters",
            "incomplete cluster backup attempts do not hide committed backups",
            "cluster backup list defers artifact validation to restore admission",
            "cluster backup list canonicalizes trailing prefix through s3 protocol",
            "cluster backup list canonicalizes trailing remote prefix slash",
            "remote backup reservations fence duplicate execution and can be released after cleanup",
            "remote backup reservations use captured provider generations for ownership mutations",
            "cluster repository reservation serializes distinct backup ids and owners",
            "named Zig restore ignores newer failed attempts and unrelated journals",
            "attempt head generation detects publication and retirement ABA",
            "native filesystem restore admission survives marker reclamation with per-table integrity verification",
            "unpublished remote cleanup preserves a conflicting manifest",
            "forwarded backup envelope retirement preserves canonical payload",
            "table backup reservation durably binds logical and artifact ids",
            "table backup writer lease fences cleanup until the storage owner expires",
            "standalone table backup stale reclamation fences delayed writers",
            "standalone table backup stale reclamation preserves committed manifests and legacy missing leases",
            "cluster writer lease reclamation persists bounded scan progress",
            "table backup cleanup removes the forwarded artifact envelope before payload",
            "cluster backup retains its fenced attempt after an ambiguous table outcome",
            "table backup retry preserves the retained ambiguous generation",
            "table backup retry reclaims an eligible reservation and admits the new generation",
            "cluster backup attempt markers reject overlapping cleanup identities",
            "deadline-fenced cluster cleanup retires table writer tombstones",
            "cluster cleanup recovers a late claim after the journal was retired",
            "cluster cleanup rechecks aggregate publication after a late claim",
            "stale owned cluster backup attempt retains generation fences and retires authoritative head",
            "expired recovery preserves an oversized remote commit record",
            "cluster backup reservation heartbeat fences premature and stale recovery",
            "filesystem cluster backup lease supports the maximum owner identity",
            "filesystem stale attempt reclamation index prevents directory-order starvation",
            "filesystem completed attempt tickets are deleted instead of durably rotated",
            "filesystem attempt publication tolerates concurrent bounded maintenance",
            "filesystem attempt maintenance removes only stale staged tickets",
            "filesystem reclaim removes invalid POSIX tickets containing backslashes",
            "local reclaim stays bound to its opened repository after a root swap",
            "filesystem stale attempt reclamation recovers an abandoned claim",
            "remote stale attempt reclamation cursor prevents prefix starvation",
            "legacy quarantine equivalence rejects a borrowed marker digest",
            "stale cluster backup attempt preserves aggregate referenced artifacts",
            "stale committed marker retires while the authoritative head is unchanged",
            "committed cluster reconciliation quarantines a different marker generation",
            "legacy cleanup prefix remains a valid public attempt identity",
            "cluster reservation transitions",
            "staged restore range reads classify missing and changed repository artifacts",
            "backup reads keep the status of a long provider error page",
            "filesystem backup listing is bounded and cursor stable",
            "legacy cluster restore pins child manifests under an unchanged aggregate",
            "native backup directory copy",
            "legacy native checkpoint identity is captured from the verified tree",
            "native artifact verification consistently rejects empty directories",
            "native verification receipt rejects membership changes after exact pass",
            "remote portable file transfer",
            "remote backup directory download",
            "api http server lists cluster backups through public route",
            "cluster backup maintenance queue retains distinct locations with bounded deduplication",
            "cluster backup maintenance queue rotates repositories without allocation",
            "cluster backup maintenance queue expires inactive repositories",
            "restore repository contention backoff is bounded and increasing",
            "restore retry deadline wakeup is interruptible without polling",
            "owned backup runtime has a finite worker ceiling",
            "remote backup prefix deletion runs in parallel within its operation budget",
            "remote backup directories transfer and verify files in parallel",
            "remote backup connection retains network io instead of filesystem io",
            "dynamic gcs credentials borrow distinct network and filesystem authorities",
            "dynamic s3 profile and web identity retain explicit credential authorities",
            "backup staging uses configured storage authority and exclusive generations",
            "remote backup staging keeps native filesystem io separate from repository transport",
            "owned restore verifies declared artifact identity instead of accepting staged bytes",
            "cluster restore repository errors preserve operational failure semantics",
        }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_storage_authority_tests = addFilteredTestRunArtifact(b, lib_api_storage_authority_tests);
    const lib_api_storage_authority_test_step = b.step("antfly-api-storage-authority-test", "Run remote backup credential-boundary tests");
    lib_api_storage_authority_test_step.dependOn(&run_lib_api_storage_authority_tests.step);

    const api_session_maintenance_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_session_maintenance_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_session_maintenance_test_mod, true);
    api_session_maintenance_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const retained_quota_tests = b.addTest(.{
        .root_module = api_session_maintenance_test_mod,
        .filters = &.{ "read admission bounds forwarded timeouts", "read admission preserves the tighter", "read admission never downgrades", "stateless retry requires evidence", "transport failure preserves possible delivery", "httpx multi batch route uses the batch commit hook", "retained quota", "api http server routes table batches through the batch commit hook", "api http client preserves public batch retry safety classifications", "api http point lookup retries bounded local readiness races", "internal routed batch preserves typed validation across the HTTP forwarding hop", "typed routed batch preserves forwarding cancellation and identity conflicts", "httpx antfly reads preserve availability and terminal failures", "httpx antfly scan" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-retained-quota-test", "Run retained-effects pressure outcome and retry contracts").dependOn(&addFilteredTestRunArtifact(b, retained_quota_tests).step);
    const lib_api_session_maintenance_tests = b.addTest(.{
        .root_module = api_session_maintenance_test_mod,
        .filters = &.{
            "durable session mutations publish only after persistence succeeds",
            "durable SQL LOCAL DEFAULT preserves committed setting across restart and savepoint",
            "durable transaction sessions retain terminal commit coordinator handoff",
            "repair-required transaction sessions replay propagation once then release coordination",
            "committed repair session without coordinator replays a write handoff",
            "terminal commit response preserves live debt ahead of repair",
            "transaction session commit request is sealed across retries",
            "durable recovery index tracks only validated commit execution and terminal handoff",
            "durable recovery scan rotates fairly beyond one maintenance batch",
            "in-memory recovery scan rotates fairly when the first page remains pending",
            "background recovery adopts an expired shared-store owner lease",
            "api http server retries stable terminal commits without replaying writes",
            "api session maintenance recovers crash window after durable 2pc commit",
            "api session maintenance skips live commit execution and acknowledgement",
            "session maintenance activation follows current range leadership without follower RPCs",
            "api session maintenance skips revoked catalog wakeups",
            "api session maintenance fences publication and resets subscription state across terms",
            "api session maintenance schedules on the shared executor clock",
            "api http server serves status using control metadata without diagnostic transfers",
            "transaction commit execution yields through caller io and preserves ownership on cancellation",
            "durable session limits",
            "transaction session registry adopts durable session ownership",
            "transaction session registry only adopts durable sessions after lease expiry",
            "transaction session registry reports status and cleans expired durable sessions",
            "transaction session registry enforces savepoint limits and reports remaining capacity",
            "transaction session registry can renew owned leases opportunistically",
            "api http server keeps session maintenance off public request paths",
            "api http server can renew owned session leases via explicit maintenance hook",
            "api http server keeps session maintenance off internal request paths",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_session_maintenance_tests = addFilteredTestRunArtifact(b, lib_api_session_maintenance_tests);
    const lib_api_session_maintenance_test_step = b.step("antfly-api-session-maintenance-test", "Run durable session concurrency and background-maintenance tests");
    lib_api_session_maintenance_test_step.dependOn(&run_lib_api_session_maintenance_tests.step);

    const lib_api_docid_tests = b.addTest(.{
        .name = "api-docid-tests",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("api-docid-tests", b.graph.host.result, target.result, optimize, if (target.result.os.tag == .macos) 12 * 1024 * 1024 * 1024 else 0),
        .root_module = antfly_test_mod,
        .filters = &.{
            "api table reads reject stale doc identity before multigroup fanout",
            "distributed table reads reject stale doc identity before multigroup fanout",
            "api public table query rejects only top-level internal fields",
            "single embeddings index encoder scopes isolated enrichment failure to one index",
            "empty embeddings index status is ready without dense artifact visibility",
            "index encoders report missing and stale topology groups without probing databases",
            "api query contract public parser rejects internal shard doc identity controls",
            "api distributed graph hydrate carries identity generation and clears cross-range ordinals",
            "distributed graph rejects doc identity rebuild before cross-range fanout",
            "distributed graph rejects unstamped result refs before cross-range fanout",
            "api distributed graph preserves per-shard snapshots across result refs expansion and hydration",
            "graph hydrate response wire flattens index identity",
            "distributed graph edge reader routes outgoing and fans out incoming adjacency",
            "distributed graph edges response round trips owned edges",
            "query merge preserves common identity read generation",
            "query merge applies distributed typed sort ordering and cursor paging",
            "match_all index sort uses doc values collector for selective native filters",
            "text index sort uses doc values collector for selective term filters",
            "query merge applies runtime schema to distributed date cursors",
            "query merge rejects sorted shards without complete sort tuples",
            "query merge rejects sorted shards whose id tiebreaker mismatches hit id",
            "query merge rejects sorted shards with mixed sort value domains",
            "query merge rejects score ordered hits without finite scores",
            "query merge orders non score bearing hits by id without requiring scores",
            "query parser records approximate source diagnostic for semantic exact sort",
            "query parser rejects semantic cursor-only pagination as approximate source",
            "query parser rejects semantic search_before pagination as approximate source",
            "query parser rejects semantic score sort as approximate source",
            "query encoder does not expose internal doc ordinals",
            "query builder preflight validates score sort source",
            "query builder preflight validates cursor values against mapped sort field types",
            "query builder preflight reports sort tuple shape diagnostics directly",
            "api query contract serializes sort profile diagnostics",
            "api query contract maps public exact sort rejection diagnostics",
            "api query contract serializes ordered hit sort tuple",
            "api query contract rejects ordered hits without complete sort tuple",
            "api query contract rejects ordered hits with non replayable sort tuple",
            "api query contract defaults cursor pagination without sort to id order",
            "api query contract preflight rejects cursor pagination without sort when cursor is not id arity",
            "create table parser rejects schemas that cannot derive runtime mappings",
            "metadata.schema update rejects schemas that cannot derive runtime mappings",
            "api query contract preflight rejects cursor pagination over approximate vector source",
            "api query contract preflight rejects search_before pagination over approximate vector source",
            "api query contract preflight rejects score sort over approximate vector source",
            "api query contract preflight rejects score sort without score-bearing source",
            "api query contract appends stable id sort tiebreaker for cursors",
            "api query contract rejects cursor width that omits stable id tiebreaker",
            "api query contract records cursor arity diagnostic without sort",
            "api query contract rejects non replayable search_after cursor values",
            "api query contract rejects non replayable search_before cursor values",
            "api query contract rejects ambiguous explicit id sort tiebreaker",
            "graph edge local read rejects stale identity generation",
            "catalog doc identity readiness checks table range health",
            "catalog resolved filter validation accepts preserved split identity domains",
            "metadata merge request validation rejects incompatible doc identity namespaces",
            "metadata merge validation handles rolling mixed-version doc identity status fixtures",
            "metadata split request validation rejects stale doc identity namespace",
            "metadata reconciler does not automatically split ordinal exhausted doc identity",
            "metadata state classifies mixed-version doc identity lifecycle reports",
            "metadata state marks doc identity rebuild required on range namespace mismatch",
            "metadata http server rejects split and merge during active doc identity reassignment before source mutation",
            "metadata http server replaces a table definition through compare-and-swap",
            "metadata http server serves status and filtered admin routes",
            "metadata http server maps source split merge doc identity conflicts",
            "metadata http client preserves split merge doc identity conflicts",
            "metadata http client parses legacy range records without doc identity fields",
            "metadata http client round-trips range doc identity fields",
            "metadata http client round-trips server endpoints",
            "table workflow doc identity guards reject active transition intents",
            "table workflow doc identity lifecycle handles mixed-version transition status",
            "metadata reconciler doc identity guards block new planning during active reassignment",
            "metadata reconciler does not upsert desired split with stale doc identity namespace",
            "metadata reconciler allows explicit merge with doc identity reassignment opt-in",
            "replay batcher tuple map keys preserve embedded delimiters",
            "db chunk cache keys preserve embedded separators",
            "enrichment worker chunk cache keys preserve embedded separators",
            "search request text stats keys preserve embedded separators",
            "merge distributed background text stats keys preserve embedded separators",
            "significant_terms local background stats use postings without stored index source",
            "graph edge local read rejects stale identity namespace",
            "dense metadata keys preserve embedded index separators",
            "dense metadata lookups read legacy textual rows",
            "distributed txn participant ids preserve embedded group markers",
            "distributed join unmatched worker pages group-local right hits",
            "distributed join follow-up pagination requires stamped identity request",
            "distributed join group-local hit pagination reuses structured search generation",
            "distributed right join unmatched tracking uses ordinal identity keys",
            "distributed join unmatched worker prefers local search results over query envelopes",
            "distributed join rejects doc identity rebuild before right-table fanout",
            "distributed join stateful shuffle rejects doc identity rebuild before worker dispatch",
            "internal worker doc identity exchange audit covers every boundary",
            "typed internal HTTP errors preserve conflict semantics",
            "internal transaction HTTP responses prove not-proposed only before decision",
            "internal transaction ingress establishes and validates pre-decision deadline",
            "api http client preserves group doc identity conflicts",
            "aggregation context rejects non-current identity generation",
            "aggregation full-result capture survives a later primary write",
            "aggregation selection and rerun share a read lease without repeating the raft barrier",
            "local query provider returns complete aggregations and preserves the requested hit page",
            "aggregation full-result rerun counts text matches and each vector window without changing ranked page",
            "provisioned single-group queries retain coordinator-owned finalization",
            "provisioned query delegates single-group physical execution to local read source",
            "aggregation full-result rerun can reuse snapped result identity generation",
            "explicit text stats requests preserve identity generation",
            "explicit text stats requests carry resolved doc filters and apply exact projection",
            "explicit text stats requests reject stale identity generation",
            "algebraic partial request fails closed when lifecycle is stale",
            "algebraic partial request accepts current identity generation and rejects stale",
            "provisioned distributed aggregations collect path terms nested cardinality",
            "algebraic distributed planner selects identity-stamped derived join tensor program",
            "algebraic derived join tensor reads subtract identity tombstones at generation",
            "planner rejects rebuild-required schema lifecycle state",
            "algebraic adaptive progress marks rebuild required on schema drift",
            "db vector symbolic filters fail closed when algebraic lifecycle is stale",
            "remote simple vector query uses vector worker route",
            "encode query request serializes internal resolved doc filters with wire context",
            "simple vector shard request carries serializable resolved doc filter",
            "api http server preserves public query availability errors",
            "api http query binding generation races return retryable unavailable",
            "api http server maps retrieval agent doc identity mismatch to unavailable",
            "api http server query builder maps doc identity mismatch to unavailable",
            "api http server surfaces structured doc identity conflicts for transaction commits",
            "distributed graph expand request preserves algebraic semiring planning flag",
            "batch identity metadata delete observes buffered resurrection state",
            "identity validation accepts missing canonical rows but rejects conflicts",
            "identity allocation rejects canonical row conflicts before reserving ordinal",
            "batch identity metadata fails closed at ordinal capacity",
            "identity namespace reassignment preserves snapshot generations and rejects stale writers",
            "near-u32 ordinal pressure preserves sparse high ordinal state through reassignment",
            "db stats flag document identity ordinal capacity exhaustion",
            "db stats expose document identity coverage and tombstones",
            "db allocates final document ordinal with all index families present",
            "db lsm primary compaction preserves doc identity ordinals",
            "db rejects new document writes at ordinal exhaustion for every sync level",
            "db transaction intent writes reject new documents at ordinal exhaustion",
            "db restore snapshot rejects invalid doc identity metadata",
            "db deferred restore rejects strict doc identity namespace mismatch",
            "db explicit restore runtime repair repairs managed chunked dense embeddings once for restored shard",
            "db incomplete deferred restore import recovers before runtime repair",
            "export and import preserves doc identity metadata",
            "import rejects doc identity metadata with invalid canonical ids",
            "import rejects doc identity namespace mismatch unless preserving existing namespace",
            "db resolved doc-set projection honors identity read generation",
            "db doc set planning stats record ordinal bitmap promotion",
            "db search requests default to current identity generation snapshot",
            "db validates internal resolved doc filter wire namespace and generation",
            "db explicit doc-id filter resolution honors identity generation",
            "doc filter wire round-trips ordinal and doc-key filters",
            "doc filter wire rejects old required-field fixtures but tolerates additive fields",
            "doc filter wire rejects invalid ordinal fixtures from mixed-version senders",
            "dense vector id ignores ordinal metadata for a different doc",
            "dense metadata prefetch includes legacy ordinal vector ids",
            "db dense index stores stable vector ids with ordinal filter mappings",
            "db dense artifact rebuild preserves stable vector ids distinct from ordinals",
            "db sparse index uses identity ordinals as physical doc nums for primary docs",
            "db sparse hits resolve doc ordinals through identity not sparse doc nums",
            "native dense constraints fail closed without ordinal vector mapping",
            "native constraints fail closed when resolved ordinals cannot be represented",
            "native sparse constraints fail closed without ordinal doc num mapper",
            "native sparse constraints map resolved ordinals to physical doc nums",
            "match_all candidate ordinal lookup uses identity read generation",
            "match_all consumes resolved ordinal filters without doc id projection",
            "native constraints pass identity generation to doc-set id projection",
            "native constraints pass identity read generation to live doc filtering",
            "native constraints treat resolved all-doc exclusion as empty candidates",
            "native sparse constraints keep explicit doc ids when identity coverage is incomplete",
            "text resolved doc filter projection passes identity generation to live filtering",
            "text native constraints fall back for mixed ordinal sidecar coverage",
            "text native constraints fail closed when resolved ordinals cannot be projected",
            "text native constraints treat resolved all-doc exclusion as empty candidates",
            "sort cursor contract classifies arity separately from type",
            "segment doc ordinal sidecar roundtrip and merge preserve live order",
            "segment doc versions roundtrip and merge carry each live copy version",
            "segment index sort metadata roundtrip",
            "segment merge drops index sort metadata until physical sort is preserved",
            "segment sorted merge normalizes legacy mixed numeric index sort domains",
            "segment sorted merge preserves index sort and remaps doc addressed sections",
            "segment sorted merge rejects non-finite f64 index sort values",
            "match_all sorted segment seek merges sorted segments and applies cursors",
            "match_all sorted segment seek uses cursor seek within each segment",
            "match_all sorted segment seek enforces scan budget",
            "match_all sorted segment seek checks deadline while scanning",
            "match_all sorted segment seek zero limit returns profile without scanning",
            "match_all sorted segment seek rejects cursor when segment bounds are unavailable",
            "match_all projected source load rejects expired deadline before batch load",
            "dense projected source load rejects expired deadline before load",
            "match_all unordered source loads selected hits through projected batch",
            "text projected source load rejects expired deadline before stored load",
            "text projected source batch preserves selection and cleans up failed hydration",
            "native sort zero limit avoids generic collector decoration",
            "text doc values sort zero limit avoids budget and decoration",
            "match_all native candidate sort zero limit avoids decoration",
            "match_all native ordinal doc values zero limit avoids budget and decoration",
            "match_all native stream sort zero limit counts without decoration",
            "match_all id seek zero limit exposes internal sort profile when sampled",
            "match_all id seek zero limit respects cursor bounds exactly",
            "match_all native candidate sort applies cursor before admission",
            "document mapper flushes schema index_sort segments in physical sort order",
            "document mapper validates schema index_sort field capabilities",
            "merge preserves common sorted segment index_sort metadata",
            "db text compaction preserves ordinal filters across reopen",
            "structured ordinal membership reuses sidecars and reapplies primary visibility",
            "ordinal projection preserves mixed native legacy deleted and duplicate ordinal rows",
            "structured filter doc set cache returns owned clones",
            "structured filter doc set cache separates shared namespace generation keys",
            "cache invalidates ownership move prefix without reviving pinned generations",
            "query merge preserves single-result doc ordinals",
            "fuseNamedSets deduplicates aliases by ordinal when complete",
            "graph result_ref fails closed when unbounded resolved doc-set cannot project",
            "graph result_ref uses complete node doc-set when hits are paged",
            "graph query result doc-set resolution receives identity generation",
            "provisioned direct read db opens reject stale identity namespace",
            "provisioned query runtime db rejects stale identity namespace",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const api_transactions_docid_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_transactions_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_transactions_docid_test_mod, true);
    api_transactions_docid_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const fk_validation_transactions = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "foreign key validation", "distributed txn MATCH PARTIAL diagnostic", "distributed txn CHECK activation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const fk_validation_run = addFilteredTestRunArtifact(b, fk_validation_transactions);
    fk_validation_run.addArg("--require-no-skips");
    b.step("antfly-fk-validation-transactions-test", "Verify selected FK validation uses guarded ordinary attachments and durable native transactions")
        .dependOn(&fk_validation_run.step);
    const sql_transaction_lifecycle_tests = b.addTest(.{
        .name = "sql-transaction-lifecycle-tests",
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "SQL prepared transaction", "SQL command scope database", "distributed txn private COMMIT", "distributed txn external coordinator", "distributed txn external session purpose", "distributed txn document revision" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 28 else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_transaction_lifecycle_run = addFilteredTestRunArtifact(b, sql_transaction_lifecycle_tests);
    sql_transaction_lifecycle_run.addArg("--require-no-skips");
    const sql_transaction_lifecycle_inventory = b.addRunArtifact(sql_transaction_lifecycle_tests);
    sql_transaction_lifecycle_inventory.addArg("--list-tests");
    const sql_transaction_lifecycle_audit = b.addSystemCommand(&.{"python3"});
    sql_transaction_lifecycle_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "SQL prepared transaction native visibility receipts retain cold partial progress and terminal repair",
        "SQL prepared transaction named lock participant survives bounded cold handoff and resolution without its source",
        "SQL command scope database holds survive cold snapshots and block rename and drop until retirement",
        "distributed txn private COMMIT visibility adoption is monotone across cold reopen and retains repair proof",
        "distributed txn external coordinator freezes authority and resumes every lost phase reply",
        "distributed txn document revision begin preserves routed adoption and refuses downgrade",
        "distributed txn document revision prepare owns exact routed references and refuses envelope downgrade",
        "distributed txn document revision sessions preserve assignments through clone savepoints and durable recovery",
    }) |required| sql_transaction_lifecycle_audit.addArgs(&.{ "--filter", required });
    sql_transaction_lifecycle_audit.addArg("--inventory");
    sql_transaction_lifecycle_audit.addFileArg2(sql_transaction_lifecycle_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_transaction_lifecycle_run.step.dependOn(&sql_transaction_lifecycle_audit.step);
    b.step("antfly-sql-transaction-lifecycle-test", "Qualify durable SQL commit progress, index repair delivery and database scope retirement")
        .dependOn(&sql_transaction_lifecycle_run.step);
    const api_table_writes_docid_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_table_writes_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, api_table_writes_docid_test_mod);
    api_table_writes_docid_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const write_implementation_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_table_writes_implementation_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    var write_implementation_imports = test_imports;
    write_implementation_imports.runtime = @import("lake_execution_tests.zig").sourceImports(b, antfly_imports);
    write_implementation_imports.configure(b, write_implementation_module, true);
    write_implementation_module.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const mixed_partials = b.addTest(.{
        .root_module = write_implementation_module,
        .filters = &.{"hosted mixed algebraic fallback"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-hosted-partials-fallback-test", "Verify partial-plan fallback, cancellation, and result ownership").dependOn(&b.addRunArtifact(mixed_partials).step);
    const lsm_selection_bench = b.addTest(.{
        .root_module = write_implementation_module,
        .filters = &.{"LSM table maintenance selection compares"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lsm-table-selection-bench", "Compare local LSM maintenance selection and foreground write latency").dependOn(&b.addRunArtifact(lsm_selection_bench).step);
    const native_history_root_tests = b.addTest(.{ .root_module = write_implementation_module, .filters = &.{"provisioned native history root"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("provisioned-native-history-test", "Verify provisioned native history identity, resident leases and writer reopen").dependOn(&b.addRunArtifact(native_history_root_tests).step);
    const ordered_history_tests = b.addTest(.{ .root_module = write_implementation_module, .filters = &.{ "ordered history consumer", "history page wire", "history grant wire" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("ordered-history-consumer-test", "Verify atomic Raft retention outcomes, replay, rejection and reopen").dependOn(&b.addRunArtifact(ordered_history_tests).step);
    const artifact_policy_local_filters = &.{ "enrichment shorthand local PUT", "privacy reprocess continuations", "privacy reprocess transport", "artifact replay defers" };
    const artifact_policy_local_tests = b.addTest(.{
        .root_module = write_implementation_module,
        .filters = artifact_policy_local_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-artifact-execution-policy-local-api-test", "Verify native producer PUT normalization and policy cursor transport")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, artifact_policy_local_tests, artifact_policy_local_filters).step);

    const api_table_reads_docid_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_table_reads_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, api_table_reads_docid_test_mod);
    api_table_reads_docid_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const fanout_benchmark = @import("linked_tests.zig").add(b, .{
        .name = "distributed-fanout-memory-benchmark",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{"benchmark distributed fanout retained bytes"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-distributed-fanout-benchmark", "Measure shard scratch and search merge memory and latency").dependOn(&fanout_benchmark.run(b).step);
    const index_alias_tests = @import("linked_tests.zig").add(b, .{
        .name = "index-alias-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{"index alias"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-index-alias-test", "Verify alias admission, SQL graph binding, query pinning and HTTP registration").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, index_alias_tests.executable, &.{"index alias"}).step);
    const api_public_table_http_docid_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_public_table_http_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_public_table_http_docid_test_mod, true);
    api_public_table_http_docid_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const raft_transition_runtime_docid_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_transition_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_transition_runtime_docid_test_mod, true);
    raft_transition_runtime_docid_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const statement_admission = b.step("antfly-statement-admission-test", "Verify the installed routing epoch and ordered transaction completion");
    // Transaction implementation and consumer tests have distinct owners.
    inline for (.{
        api_table_reads_docid_test_mod,
        write_implementation_module,
        api_transactions_docid_test_mod,
    }, .{
        &[_][]const u8{
            "authoritative write routing pins keys and identity",
            "decision dispatch uses an epoch-bound candidate",
            "retained read client search cohort requires a bound ordered statement envelope",
        },
        &[_][]const u8{ "distributed txn acknowledgement windows", "routed statement abort preserves coordinator", "pre-decision group admission releases", "statement proposal admission distinguishes retained delivery", "retained read client search cohort ordinary status keeps one deadline" },
        &[_][]const u8{
            "participant resolution separates admission from ambiguous delivery",
            "internal transaction operations preserve pre-decision leader unavailability",
            "hosted participant rediscovery retries only pre-decision leader unavailability",
            "hosted participant confirms only the same pending ordinary coordinator BEGIN",
            "hosted participant bulk acknowledgements preserve delivery errors without renegotiation",
            "api http client transports txn resolve cancellation and visibility reason",
            "distributed txn metadata recovery uses the same decision and deadline on surviving voters",
            "distributed txn propagates one absolute deadline through ambiguous decision recovery",
            "distributed txn retries an ambiguous coordinator decision under the same id",
            "distributed txn bounds unresolved coordinator decision retries",
        },
    }) |admission_module, admission_filters| {
        const focused = b.addTest(.{
            .root_module = admission_module,
            .filters = admission_filters,
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        statement_admission.dependOn(&addFilteredTestRunArtifact(b, focused).step);
    }
    // The descriptor deadline regression calls the real owner write source
    // and needs its ABI. Keep the archive off unrelated HTTP closures.
    const owner_admission = @import("linked_tests.zig").add(b, .{
        .name = "statement-owner-admission-tests",
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{
            "internal transaction HTTP responses prove not-proposed only before decision",
            "source owner visibility wait bounds descriptor acquisition",
            "owner descriptor admission verifies installed timelines",
            "owner descriptor admission reads journal proof only for a projection barrier",
            "retained read client search cohort distinguishes initial prefix loss from an ambiguous pin",
            "retained read client search cohort bounds completed prefix refresh to one Raft mount",
            "retained read client search cohort keeps one pin when its completed prefix advances",
            "retained read client search cohort drains a statement owner",
        },
    });
    statement_admission.dependOn(&owner_admission.run(b).step);
    const api_transactions_docid_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{
            "transaction request parsers reject invalid unsigned integers and accept legacy epochs",
            "transaction read snapshot map keys preserve embedded delimiters",
            "transaction session commit response includes retry hints for doc identity availability conflicts",
            "hosted participant attempt deadline preserves the server outcome window",
            "hosted participant confirms only the same pending ordinary coordinator BEGIN within its original budget",
            "hosted participant rediscovery retries only pre-decision leader unavailability",
            "distributed txn coordinator aborts only participants that may have begun",
            "distributed txn coordinator groups by range and commits all participants",
            "DistributedEntitySink deletes an old pinned copy while moving a key",
            "DistributedEntitySink live replay preserves curator redirects and alias union",
            "DistributedEntitySink upserts a merge transform per entity",
            "DistributedEntitySink overwrites the redirect for a merged tombstone",
            "DistributedEntitySink records a cross-table redirect",
            "DistributedEntitySink atomic promotion batch prefers stateless batch commit",
            "DistributedEntitySink keeps a rejected scoped promotion out of ordinary commit",
            "DistributedEntitySink commits a re-key across pinned physical tables atomically",
            "DistributedEntitySink batch commit remains compatible with transaction-only sources",
            "DistributedEntitySink atomic mode fails closed when unsupported",
            "api http client preserves retryable group transaction unavailability",
            "internal transaction operations preserve pre-decision leader unavailability",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const api_table_writes_docid_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-table-write-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = selectTestFilters(b, &.{
            "auto bulk group writes release leases so idle finish can publish",
            "provisioned table write source has a finite worker ceiling",
            "provisioned native storage metrics bypass an empty busy write cache",
            "provisioned table write source rejects stale doc identity namespace before write",
            "writer identity resolution rejects stale eventual routes",
            "replicated split destination seeds inherited doc identity before range publication",
            "internal batch parser rejects mixed split transition commands",
            "internal batch parser requires source acknowledgements to be metadata-only",
            "internal batch codec preserves timestamps and rejects public injection",
            "internal batch topology control preserves binary fences and refuses public injection",
            "internal batch split identity round trips the full u64 id space",
            "internal batch codec round trips replicated transaction phases",
            "txn resolve codec preserves sync level and accepts legacy requests",
            "distributed txn classifies local and transported visibility outcomes identically",
            "distributed txn coordinator groups by range and commits all participants",
            "distributed txn external recovery pass retains a sendable hosted budget",
            "distributed txn external coordinator freezes authority and resumes every lost phase reply",
            "distributed txn private COMMIT visibility adoption is monotone across cold reopen and retains repair proof",
            "SQL prepared transaction native visibility receipts retain cold partial progress and terminal repair",
            "SQL prepared transaction named lock participant survives bounded cold handoff and resolution without its source",
            "SQL command scope database holds survive cold snapshots and block rename and drop until retirement",
            "stable distributed transaction retry resumes a durable commit decision",
            "distributed txn retries an ambiguous coordinator decision under the same id",
            "distributed txn bounds unresolved coordinator decision retries",
            "distributed txn propagates one absolute deadline through ambiguous decision recovery",
            "distributed txn participant fanout is bounded and concurrent",
            "distributed txn scoped follower redelivery",
            "distributed txn acknowledgement windows release parallel delivery slots after a lost reply",
            "distributed txn acknowledgement windows batch only proven followers and preserve recovery debt",
            "distributed txn acknowledgement windows preserve the abort routing hint only for ordinary aborts",
            "hosted participant bulk acknowledgements",
            "distributed txn bulk acknowledgement codec owns bounded participant identities and restore authority",
            "distributed txn coordinator abort retries only a confirmed pending decision within one deadline",
            "distributed txn abort fanout preserves durable ordering contact evidence and bounded recovery",
            "distributed txn coordinator never aborts after durable commit decision",
            "distributed txn coordinator never restarts a transaction id on topology change",
            "db transaction recovery runtime resolves table-group participants through distributed txn resolver",
            "compiled table write boundary never discards pre-decision fences in legacy fallback",
            "compiled table write boundary transports cancellation and committed failure identity",
            "pre-decision context deadline has typed admission provenance",
            "bound stable single-group transaction retry does not reapply transforms",
            "bound source admission survives receipt eviction and restart without repeating transforms",
            "bound single-group batch reports prepared intent conflicts",
            "provisioned predicate-only batch validates matching and stale versions",
            "provisioned single-group commit preserves transaction graph transform contract",
            "raft single-group fast path retains ordinary graph transforms and rejects protected effects",
            "single group write cancels inside catalog capture",
            "resident writer repair state distinguishes clean and metadata-pending writers",
            "api http client preserves group doc identity conflicts",
            "api http client transports txn resolve cancellation and visibility reason",
            "participant resolution separates admission from ambiguous delivery",
            "resolve group routes uses one router-owned snapshot callback for fanout",
            "system catalog parallel hosted candidate fanout sends only owned keys",
            "api http client preserves public batch retry safety classifications",
            "api http client forwards bounded raft batch routing context without allocation",
            "api http client preserves committed visibility outcomes for forwarded raft batches",
            "api http client rejects unsupported routed batch protocol without legacy replay",
            "api http client requires explicit not-proposed marker and tracks delivery phase",
            "online merge catalog rejection requires a not-proposed receipt before cancellation",
            "raft batch aggregation makes failures after an accepted group non-retryable",
            "prepared raft apply reclassifies every transient pre-mutation writer conflict",
            "stateless batch retries are bounded and exclude explicit OCC",
            "provisioned stateless batch retries definite aborts to the production bound",
            "bound table write source backs up and restores a local table",
            "bound table write source backs up and restores a portable local table",
            "provisioned table write source backs up and restores a local table",
            "provisioned table write source backs up a portable local table",
            "provisioned table write source backs up and restores a local table",
            "provisioned native backup restore repeats through shared read and write owners",
            "provisioned table restore rejects multi-range manifests before opening storage",
            "provisioned table restore rejects mismatched doc identity namespace",
            "provisioned table write source path invalidation clears shared vector read cache",
            "provisioned table restore retry repairs exact incomplete restore state through active writer",
            "provisioned restore repair source deinit cancels sleeping retry worker",
            "provisioned restore repair worker retries transient step failures to completion",
            "provisioned table write source restore repair completion retires cached vector read state",
            "provisioned restore repair open rejects stale doc identity namespace",
            "write cache blocks same-root generation replacement while stale lease stays live",
            "provisioned transition writer fences exact supplied table metadata",
            "provisioned create index enqueues target-fenced cached-writer activation",
            "write cache metadata refresh preserves inactive adoptable seed",
            "write cache adopts active just-created db across generation bump",
            "write cache local mutation reuses live stale-generation writer",
            "write cache structural local mutation finishes auto bulk before reuse",
            "write cache local mutation preempts stale startup writer",
            "hosted runtime status reads owner snapshot without inspecting live writer",
            "HA seed preflight drains writer released after promotion cache clear before capture freeze",
            "runtime status collection leaves active stale write lease live",
            "resident DB lease adopts seeded write cache across visible generation bump",
            "provisioned write cache close detaches promotion leadership callback before stats",
            "provisioned table write source coalesces same-group waiters",
            "provisioned table write coalescer hands off after owner completes",
            "provisioned table write source preserves same-key delete then write across coalesced waiters",
            "provisioned table write coalescer isolates invalid waiter on same-key overlap",
            "provisioned table write coalescer isolates failed waiters",
            "provisioned table write source consistent visibility hook does not block on busy apply lock",
            "provisioned table write source consistent visibility refreshes stale dense status",
            "provisioned table write source visibility hook defers status sampling to runtime owner",
            "provisioned table write source status visibility does not invalidate read cache",
            "provisioned table write source metrics serve cached snapshot while write cache lock is busy",
            "provisioned table restore lifecycle reserves forwarded owner and caller sources",
            "provisioned startup catch-up enters through forwarded write owner",
            "provisioned runtime status inspection remains available during structural transition",
            "provisioned read admission enters through forwarded write owner",
            "provisioned table write source drop table waits for active read cache lease",
            "provisioned table write source drop table closes schema-bearing cached writer once",
            "provisioned table write source backup releases read cache exclusive before native snapshot copy",
            "live managed repair leaves resident replay and status reads nonblocking",
            "managed startup catch-up open constructs bounded enrichment runtime without workers",
            "provisioned group storage wires remote content to writer caches",
            "startup runtime status snapshot publishes live db when active cache is empty",
            "best effort startup runtime status publishes live db when cache is empty",
            "idle startup runtime status publish is live when startup flag is still set",
            "idle startup completion cannot downgrade a superseding live index status",
            "managed startup catch-up quarantines repeated zero progress with bounded backoff",
            "managed startup catch-up uses provided indexes json without catalog fetch",
            "managed startup catch-up marks FileNotFound index open terminal degraded",
            "managed startup catch-up preserves restore repair debt while index load is terminal",
            "managed startup catch-up defers while shared bulk ingest state is active",
            "clean generated startup inspection does not retain a resident writer",
            "table runtime snapshot cache clones stored status",
            "table runtime snapshot cache rejects a late stale live observation",
            "table runtime snapshot cache replacement preserves a newer live observation",
            "structural reconcile reconfigures retained writer before managed dense writes",
            "provisioned managed replay tails converge and publish without later traffic",
            "provisioned owner publication advances exact index replay target",
            "provisioned owner publication fills cold dense visibility",
            "provisioned owner publication clears ambiguous replay-only backfill",
            "provisioned owner publication replaces stale cached backfill",
            "managed source status-only open drains stale pending close before retry",
            "hosted status-only open drains stale pending close before retry",
            "write cache HA gate clear drains inactive pending closes before returning",
            "write cache retires shared HA generation stale entries before reuse",
        }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const api_table_reads_linked_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-table-read-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{
            "distributed txn native read-index absence",
            "global lists rebuild",
            "remote group query",
            "requiresCoordinatorFusion gates",
            "graphRetrieverFusionRequest widens",
            "union requests keep the coordinator window",
            "distributed reachable",
            "retained read owner",
            "retained read RPC",
            "algebraic partial response base64",
            "retained read client",
            "privacy source vtables retain static lifetime",
            "certified graph point cohorts",
            "graph coordinator base request",
            "api http client preserves public batch retry safety classifications",
            "relational row query response budget",
            "relational statement retries unavailable capture and releases fences before pages or deadline",
            "relational statement retries unavailable capture with fresh remote ownership before evaluation",
            "relational row query full-key index proof requires every routed owner",
            "partially applied two-owner decision cannot enter retained SQL cut",
            "relational row query executes typed projection",
            "owner-local delayed statement scans",
            "relational row query retained owner holds admission and releases failed opens",
            "table reads translate request deadlines into the routing clock",
            "api query contract graph evaluation preserves base hit paging and shard windows",
            "distributed reranking widens retrieval and stays coordinator owned",
            "retained single-carrier window moves short and empty cursor pages without merging",
            "hosted retained local and remote carriers finalize short cursor windows once",
            "reranker candidate and output windows have distinct bounds",
            "reranker paging preserves the underlying retrieval total",
            "coordinator prunes the final score domain before paging",
            "profiled composed dense query preserves exact route telemetry",
            "aggregation completeness requires exact total relation",
            "aggregation-only collection preserves controls and clears only internal hits",
            "aggregation full-result rerun includes newly published text documents at the same identity generation",
            "aggregation full-result rerun preserves the graph reranked hit page",
            "aggregation context rejects non-current identity generation",
            "aggregation full-result capture survives a later primary write",
            "aggregation selection and rerun share a read lease without repeating the raft barrier",
            "local query provider returns complete aggregations and preserves the requested hit page",
            "aggregation full-result rerun counts text matches and each vector window without changing ranked page",
            "provisioned single-group queries retain coordinator-owned finalization",
            "provisioned query delegates single-group physical execution to local read source",
            "aggregation text analysis selects the named full text index",
            "collect significant terms field requests gathers unique field terms from hits",
            "distributed grouped hierarchy expands only the globally merged page",
            "distributed grouped unit expansion rejects a cross-revision result",
            "distributed grouped unit expansion rejects a missing selected group",
            "distributed query shard request preserves sorted cursor contract",
            "distributed unit grouping round trips deferred shard hydration",
            "distributed unit group hydration routes selected units and deduplicates sources",
            "distributed unit hydration preserves exclusion-only projections",
            "distributed unit group hydration rejects a cross-revision unit payload",
            "identity-only distributed unit groups consume envelopes without routed reads",
            "hosted distributed grouped hierarchy expands the globally selected shard page",
            "hosted hierarchy navigation routes projection-safe hydration and advances cursors",
            "query merge treats hierarchy navigation positions as opaque cursor values",
            "query merge treats conflicting hierarchy navigation plans as retryable",
            "query merge treats malformed hierarchy navigation shard tuples as retryable",
            "query merge releases hierarchy navigation candidates once at the global budget",
            "query merge globally coalesces hierarchy unit groups and bounded chunks",
            "query merge treats conflicting hierarchy unit identities as retryable",
            "query merge treats malformed hierarchy unit shard ranking as retryable",
            "query merge reports an honest lower bound for a partial hierarchy unit union",
            "query merge rejects exact sorting for hierarchy unit groups",
            "query merge bounds hierarchy unit selection by page instead of shard fanout",
            "encode query request preserves hierarchy unit navigation contract",
            "hierarchy navigation validates revisions without building a tree for every coordinate",
            "hierarchy navigation hydration validates the planned unit fingerprint",
            "hosted hierarchy navigation routes projection-safe hydration and advances cursors",
            "routed read waves stop fallback on a late refusal or cancellation",
            "routed internal reads require an explicit peer fence acknowledgement",
            "generation handoff receipt local forwarding certifies the strict read index before admission",
            "routing sessions reserve authoritative snapshots for cross-table plans",
            "encode query request preserves unit grouping ancestor projections",
            "parseRemoteSearchResult",
            "remote query returns the shard-selected identity generation",
            "remote simple vector query uses vector worker route",
            "remote scan fails closed without streaming and honors cancellation before transport",
            "remote scan prefers one snapshot-stable streaming request",
            "simple vector shard request lowers to vector worker envelope",
            "simple vector shard keeps snapshot, index and scoring constraints on the full route",
            "vector worker preflight annotation tracks eligibility and symbolic filters",
            "api http client forwards internal query controls and maps remote timeout",
            "api http client encodes lookup route and query components",
            "remote credential-filtered lookup requires owner acknowledgement",
            "api http client preserves remote storage read contention",
            "api http client preserves stale hierarchy cursor conflicts",
            "api http client preserves storage read contention across group read endpoints",
            "typed internal group reads preserve retryable resident storage failures",
            "typed internal group reads discard a manifest list",
            "typed routed batch preserves forwarding cancellation and identity conflicts",
            "typed internal query workers preserve identity generation validation",
            "remote shard query phases propagate deadline and request cancellation",
            "provisioned table read cache has a finite worker ceiling",
            "provisioned read cache invalidates repeated ownership moves with pinned leases",
            "provisioned read cache exclusive access drains active read leases",
            "provisioned read cache group exclusive drains only the published group",
            "provisioned storage inspection uses table read admission",
            "provisioned distributed aggregations collect path terms nested cardinality",
            "distributed significant terms candidates use configured analyzers and bounded memory",
            "api query contract serializes derived hierarchy ancestry",
            "api query contract preserves the internal grouped unit revision envelope",
            "api query contract serializes hydrated unit ancestor for direct unit hits",
            "table read distributed sorted merge uses catalog runtime schema and rejects incomplete shard windows",
            "provisioned standby read gate permits stale reads and routes non-stale reads to primary",
            "graph projection routes",
            "graph retrievers use the coordinator",
            "artifact graph expansion preserves a fusion denial",
            "provisioned routed searches",
            "provisioned searches and scans never weaken failed read index to stale",
            "provisioned local query reuses resident generation without readonly open",
            "provisioned auxiliary reads publish resident databases outside read admission",
            "provisioned graph hydrate completes consistency before resident read admission",
            "provisioned consistency read reroutes after topology changes before admission",
            "route-pinned catalog prevents a stale admin namespace from replacing routing identity",
            "routing session validates a pinned selection against current topology",
            "route projection preserves order and remains bounded after capture",
            "routing topology epoch fences identity-only changes",
            "authoritative write routing pins keys and identity in one compact snapshot",
            "catalog route fence dispatch is strict and fail closed",
            "provisioned stale read admits before routing without a redundant catalog validation",
            "distributed graph source read rejects topology change before aggregation",
            "hosted cross-range graph query expands explicit local start keys",
            "hosted cross-range graph start set follows final reranking",
            "provisioned reads reject a group removed from the table topology",
            "provisioned table read source rejects uncertified point reads and permits explicit stale reads",
            "catalog backed router",
            "resolve group routes uses one router-owned snapshot callback for fanout",
            "system catalog parallel hosted candidate fanout sends only owned keys",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const api_public_table_http_docid_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{
            "public artifact enrichment",
            "seed planning",
            "enrichment counts",
            "public table batch handler maps doc identity unavailable errors",
            "public table batch handler maps write unavailable errors",
            "public table batch handler exposes pending HA durability without claiming rollback",
            "public table batch handler returns accepted for durable pending commits",
            "public table batch handler preserves ambiguous write outcomes",
            "public table batch handler maps HA write gate errors",
            "public table batch handler returns concise dense repair backpressure",
            "public table batch handler returns actionable descriptor pressure",
            "public table api carries borrowed cancellation into batch execution",
            "public create index exposes retryable storage descriptor exhaustion",
            "public create index exposes unsupported deployment capability",
            "public create index returns normalized created resource",
            "public table query handler maps doc identity unavailable errors",
            "public table query reports the selected reranker candidate ceiling",
            "public table query handler maps exact graph execution failures",
            "graph path weight error body fails closed without its diagnostic",
            "public table query handler preserves structured filter and hierarchy diagnostics",
            "public table query handler preserves retryable failure status",
            "public table query handler maps HA read gate errors",
            "public table query handler rejects unknown sort tuple properties before dispatch",
            "public table query handler maps candidate budget exhaustion",
            "public table query handler maps unsupported exact sort",
            "public table query handler exposes stable count-only sort rejection reason",
            "public table query handler surfaces exact sort rejection diagnostics",
            "public table query view handler maps doc identity unavailable errors",
            "public table backup handler accepts portable format",
            "public table backup handler exposes non-retryable fenced outcomes",
            "public table restore handler maps unsupported multi-range error",
            "public table restore handler reports artifact integrity failures",
            "public table restore handler reports committed durability pending",
            "public table restore handler reports confirmed durability",
            "public table query view handler maps HA read gate errors",
            "public document artifact manifest handlers map HA read gate errors",
            "public document artifact manifest handler returns summary and raw state",
            "public document artifact reprocess handler returns accepted",
            "public document artifact range reprocess handler returns bounded summary",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const raft_transition_runtime_docid_tests = b.addTest(.{
        .root_module = raft_transition_runtime_docid_test_mod,
        .filters = &.{
            "transition runtime fails closed when doc identity reassignment callback is missing",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const lib_serverless_docid_runtime_filters = &.{
        "serverless query module compiles",
        "search plan rejects internal doc identity controls",
        "serverless graph plans reject internal doc identity controls",
    };
    const lib_serverless_docid_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"serverless module compiles"}, lib_serverless_docid_runtime_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_docid_tests = addFilteredTestRunArtifact(b, lib_api_docid_tests);
    b.step("antfly-api-docid-test", "Run public API document identity and restore contracts").dependOn(&run_lib_api_docid_tests.step);
    const lib_api_graph_snapshot_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, &.{
            "api distributed graph preserves per-shard snapshots across result refs expansion and hydration",
            "distributed graph edge reader routes outgoing and fans out incoming adjacency",
            "distributed graph edges response round trips owned edges",
            "distributed graph retries once on topology change and succeeds",
            "distributed K path identity preserves same type fact ids",
            "distributed graph identity hashing",
            "distributed weighted fact paths",
            "distributed graph expand request preserves algebraic semiring planning flag",
            "canonical relationship predicates",
            "projected graph endpoint routing recognizes every source form",
            "distributed graph edge reader finds fact owners outside the source endpoint shard",
            "distributed min-hop paths stream bounded pages and admit each vertex once",
            "distributed min-hop pages preserve",
            "distributed traversal qualifies incoming direct edges",
            "distributed min-hop page ownership",
            "api http graph operator limits",
            "distributed graph edges response round trips owned edges",
            "internal batch parser owns and round trips graph mutations",
            "internal batch graph endpoint cleanup command",
            "graph cleanup owner replay afterimages",
            "Yen scratch reservations fail before allocation and release exactly",
            "graph workers report retired ranges as topology unavailability",
            "distributed graph incoming probe expands only positive source shards",
            "graph hydrate incoming probe wire carries pinned clock and physical allowance",
            "incoming graph route cache is exact and generation fenced",
            "incoming graph route durable hint coalescer is byte bounded",
            "incoming graph route durable writes leave the query path",
            "incoming graph route durable persistence retries without request traffic",
            "incoming graph route durable failures retry boundedly and retain accepted hints",
            "incoming graph route directory survives cache restart and replaces stale fences",
            "distributed graph per-key authoritative incoming routes avoid shard probes",
            "distributed graph root probe retires resolved keys between shard waves",
            "distributed graph supports cross-range traverse target selectors",
            "distributed graph traverse routes cross-table frontier by table generation",
            "distributed graph metrics reject personalized reads before transport",
            "distributed path queries reject metric clauses before path search",
            "graph expansion wire requires a pinned clock and physical scan budget",
            "graph expand remote rejects downgrade in one RPC",
            "graph hydrate wire requires metric fields in both directions",
            "graph edges wire requires a pinned clock and physical scan budget",
            "graph edge reads distinguish direct and contributor indexes",
            "graph hydrate and edges remote reject downgrade in one RPC",
            "graph edges remote preserves failed decode observations",
            "distributed metric postprocessing enforces the complete candidate ceiling",
        }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_graph_snapshot_tests = addFilteredTestRunArtifact(b, lib_api_graph_snapshot_tests);
    const lib_api_graph_snapshot_test_step = b.step("antfly-api-graph-snapshot-test", "Run distributed graph snapshot-vector regression tests");
    lib_api_graph_snapshot_test_step.dependOn(&run_lib_api_graph_snapshot_tests.step);
    const shortest_path_scale_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, &.{"shortest path production reader scans 122K"}),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-shortest-path-scale-test", "Run the real-reader 10K-node shortest-path budget regression")
        .dependOn(&addFilteredTestRunArtifact(b, shortest_path_scale_tests).step);
    const lib_api_graph_wire_runtime_filters = &.{"graph hydrate response wire flattens index identity"};
    const lib_api_graph_wire_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, lib_api_graph_wire_runtime_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_graph_wire_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_api_graph_wire_tests,
        lib_api_graph_wire_runtime_filters,
    );
    const lib_api_graph_wire_test_step = b.step("lib-api-graph-wire-test", "Run canonical internal graph wire-contract regressions");
    lib_api_graph_wire_test_step.dependOn(&run_lib_api_graph_wire_tests.step);
    const lib_api_distributed_query_availability_runtime_filters = &.{
        "distributed fanout stops after cancellation",
        "distributed fanout scratch honors",
        "distributed partial fallback preserves",
        "distributed preflight releases",
        "time series temporal owner fanout bounds waves",
        "external lake native reader pool amortizes",
        "distributed join retries only rejected admission",
        "distributed join rejects delivery when the request ends during retained snapshot release",
        "distributed join finalizer refuses to replace",
        "distributed join binding preserves deadline",
        "distributed query reacquires authoritative routing",
        "distributed query rejects a stale physical range",
        "distributed query transport failures become one retryable availability condition",
        "truncated upstream reads are unavailable",
        "peer routing only penalizes endpoint transport failures",
        "remote lookup transport failures preserve read availability without retrying",
        "remote group query",
        "public graph metric borrowed wire document authority rejects missing capability",
        "captured control reads on a metadata voter require the selected authenticated owner",
    };
    const lib_api_distributed_query_availability_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-distributed-query-availability-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = lib_api_distributed_query_availability_runtime_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_distributed_query_availability_tests = lib_api_distributed_query_availability_tests.run(b);
    const lib_api_distributed_query_availability_test_step = b.step(
        "lib-api-distributed-query-availability-test",
        "Run retryable distributed-query transport classification regressions",
    );
    lib_api_distributed_query_availability_test_step.dependOn(&run_lib_api_distributed_query_availability_tests.step);
    const api_internal_read_availability_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-internal-read-availability-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{
            "typed internal group reads preserve retryable resident storage failures",
            "typed internal group reads discard a manifest list",
            "api http client model rotation observes manifest absence",
            "api http client preserves remote storage read contention",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    b.step("antfly-api-internal-read-availability-test", "Run internal scan leadership availability and wire classification regressions").dependOn(&api_internal_read_availability_tests.run(b).step);
    const cypher_cohort_tests = @import("linked_tests.zig").add(b, .{
        .name = "cypher-cohort-domain-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{"certified graph point cohorts"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-cohort-domain-test", "Verify certified graph routing before read-index admission").dependOn(&cypher_cohort_tests.run(b).step);
    const api_internal_routed_batch_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-internal-routed-batch-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{"typed routed batch preserves forwarding cancellation and identity conflicts"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-internal-routed-batch-test", "Run exact private batch routing and rollback authority regressions").dependOn(&api_internal_routed_batch_tests.run(b).step);
    const api_internal_batch_outcome_tests = @import("linked_tests.zig").add(b, .{
        .name = "api-internal-batch-outcome-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "api http client requires explicit not-proposed marker and tracks delivery phase",
            "identified forwarding escapes a literal table",
            "unrecognized routing responses never authorize a second identified proposal",
            "api http client preserves committed visibility outcomes for forwarded raft batches",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-internal-batch-outcome-test", "Run forwarded batch outcome and admission classification regressions")
        .dependOn(&api_internal_batch_outcome_tests.run(b).step);
    const api_aborted_prepare_unavailability_tests = b.addTest(.{
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "distributed txn coordinator aborts only participants that may have begun",
            "distributed txn coordinator never aborts after durable commit decision",
            "distributed txn coordinator abort retries only",
            "distributed txn scoped follower redelivery",
            "distributed txn placement handoff",
            "distributed txn abort fanout preserves",
            "distributed txn acknowledgement windows",
            "hosted participant bulk acknowledgements",
            "distributed txn bulk acknowledgement codec",
            "distributed txn metadata recovery uses the same decision",
            "distributed txn retries an ambiguous coordinator decision",
            "distributed txn bounds unresolved coordinator decision",
            "distributed txn propagates one absolute deadline",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-aborted-prepare-unavailability-test", "Run durable-abort retryability classification regression")
        .dependOn(&addFilteredTestRunArtifact(b, api_aborted_prepare_unavailability_tests).step);
    const api_derived_coverage_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_derived_coverage_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_derived_coverage_test_mod, true);
    api_derived_coverage_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lib_api_derived_coverage_tests = b.addTest(.{
        .name = "api-derived-coverage-tests",
        .root_module = api_derived_coverage_test_mod,
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("api-derived-coverage-tests", b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 13 else 7) * 1024 * 1024 * 1024),
        .filters = selectTestFilters(b, &.{
            "full-text queryability is independent of source extraction coverage",
            "artifact replacement repairs obsolete inline extraction",
            "artifact replacement preserves inherited inline embedding producers",
            "live repair admission supersedes cached vector serviceability",
            // Own the complete status contract suite; table-write integration
            // borrows these contracts without collecting them a second time.
            "api.runtime_status.consumerTests.Suite.test.",
            "coverage policy accepts only the public embeddings contract",
            "embeddings coverage policy agrees for public and translated storage sources",
            "index configs receive persistent private incarnations across index kinds",
            "create table parser preserves supported metadata fields",
            "create table rejects caller-managed schema versions",
            "metadata.schema update versions only the active primary full-text index with a fresh incarnation",
            "restore manifest preserves trusted coverage incarnation metadata",
            "public index config encoders redact coverage incarnation",
            "public index config encoders redact nested credentials",
            "public index config encoders preserve enrichment objects on read",
            "public index config encoders omit root write-only producer documents",
            "created index configs normalize single-source input forms",
            "table contract rejects unknown fields for every public index variant",
            "identical index mutation retries preserve coverage incarnation",
            "derived coverage evaluation is policy exact and observation gated",
            "settled terminal enrichment debt is degraded rather than rebuilding",
            "derived coverage source totals ignore derived index fan out",
            "dense publication target requires every expected shard observation",
            "derived coverage aggregation rejects mixed config observations",
            "derived coverage embedding activity aggregation is order independent and phase authoritative",
            "derived coverage ready full text status reports complete progress",
            "derived coverage artifact projections use source readiness without vector counters",
            "readiness observation completion requires convergence and full topology",
            "late source target notification cannot revoke an already observed target",
            "late exact index notification preserves completed observation and reduction authority",
            "late source notification cannot reuse an observation from before a catalog fence",
            "readiness evaluation cannot complete while convergence work remains",
            "readiness completion fences include every observation dimension",
            "chunked dense completion follows the physical publication target",
            "runtime status best effort overlay cannot clear readiness under apply contention",
            "db source commit publishes exact target observation sequence",
            "db generated downstream indexes are exact convergence targets at source commit",
            "db chunked dense enrichment skips unchanged chunks and deletes stale chunk artifacts",
            "db chunk deletion replay targets only matching vector sources",
            "db chunk retirement removes dense and sparse members from generated and artifact projections",
            "db reopened chunked dense HBC deletes stale vectors through artifact loader",
            "embedding artifact replay deletes only the consuming vector projection",
            "collectManagedSyncTargets includes graph index for graph artifact journal changes",
            "visibility targets include graph replay blocked by a missing dependency",
            "index status exposes compact repair state without internal diagnostics",
            "index status aggregation preserves actionable repair diagnostics for the requested incarnation",
            "rebuild quarantine remains an explicit failed public index status",
            "index repair aggregation exposes a waiting shard over rebuilding shards",
            "derived coverage aggregation rejects stale index incarnations",
            "derived coverage reasons expose counter mismatch",
            "derived coverage rejects unknown freshness for aggregate and shard views",
            "cached all-skipped coverage observation is a runtime fact",
            "live writer artifact regression keeps authoritative source deletions",
            "same owner stale serving revision cannot regress an exact incarnation",
            "owner replacement cannot regress serving facts at the same accepted source target",
            "owner replacement cannot regress serving facts but a new non-vector incarnation may reset them",
            "irrelevant broad replay cursor cannot regress exact index serving or coverage facts",
            "exact additive target advance preserves serving facts while delete authority permits reduction",
            "publication stamps order revisions and require recovery across owners",
            "db vector status revalidates stale repair admission without a query",
            "owner publication stamps order all index kinds independently of counts and callbacks",
            "source coverage observation is independent of artifact replay progress",
            "retained source coverage is fenced after every publication merge",
            "target and reducing watermarks commute across every callback permutation",
            "runtime status group batches reject duplicate group ids before publication",
            "table runtime snapshot cache clones stored status",
            "projection continuity preserves lifecycle classification as one bundle",
            "table runtime snapshot cache summarizes replay debt",
            "table runtime snapshot cache batch publication is table epoch atomic",
            "table runtime snapshot cache publication fence preserves the last snapshot",
            "targeted publication fence preserves only untouched siblings during catch up",
            "new targeted transition supersedes delayed controls from an older owner",
            "targeted catch up hands off same incarnation serving authority",
            "target authority settles only after every group acknowledges the exact incarnation",
            "target authority uses bound catalog groups instead of cached group count",
            "resident serving acknowledgement hands off a separate coordinator cache",
            "failed exact handoff accepts identity without fabricating serving authority",
            "targeted publication rejects a completed stale incarnation until structural acknowledgement",
            "settled target authority preserves the accepted incarnation against late publishers",
            "accepted authority requires identity containment not equal cardinality",
            "accepted group identity survives late predecessor before global handoff",
            "catalog identity rejects a wrong first structural observation",
            "exact target advances fence only their index incarnation",
            "exact target advance before first status remains index scoped",
            "exact target advance allocation failure remains fail closed",
            "batched target advance stops after fallback invalidates cached state",
            "per-index delta merge stays bounded across many accepted authorities",
            "bulk target handoff reduces per-group acknowledgements linearly",
            "incremental group acknowledgement sync is linear with one global handoff",
            "multi-group delta allocation failure is atomic and leak free",
            "multi-group commit uses preflight group capacity without allocation",
            "prepared index delta commit performs no allocation",
            "targeted authority binding is monotonic under reversed publication order",
            "wholly stale targeted publication cannot bind unknown authority",
            "targeted deletion hands off only after authoritative absence",
            "synthetic refresh cannot outrank targeted structural owner observation",
            "background refresh completes exact multi-group target handoff incrementally",
            "background refresh exact target allocation failure is atomic and leak free",
            "background refresh completes absent multi-group target handoff incrementally",
            "synthetic refresh preserves post-fence target facts before serving handoff",
            "table runtime snapshot cache lifecycle transition replaces and fences observations",
            "table runtime snapshot cache batch preserves newer group observations",
            "consistent boundary publication supersedes later-reserved stale observation",
            "table runtime snapshot cache missed refresh retains counts without renewing freshness",
            "runtime status cache stable absence removal retires the old table epoch",
            "runtime status snapshots never wait for mutable cache ownership",
            "group read payload preparation and retirement stay off the global cache mutex",
            "blocked read payload preparation does not convoy an unrelated table",
            "blocked table refresh preparation does not convoy unrelated publication",
            "activation failure projection preserves every stable failure code",
            "terminal activation failure precedes and binds its exact catalog row",
            "terminal drop failure never acknowledges absence and remains actionable",
            "terminal failure result distinguishes supersession and reserved storage",
            "target invalidation retires only its table read view",
            "lifecycle mirror failure cannot expose the retired generation",
            "partial coverage embeddings readiness counts skipped source units",
            "partial coverage embeddings readiness does not mask pending enrichment",
            "complete partial embeddings coverage is ready after active generation proof",
            "runnable repair owns its load error without becoming a terminal aggregate failure",
            "actionable repair remains visible while retained generation stays queryable",
            "serviceable full text replacement remains queryable while rebuilding",
            "progressive embeddings readiness exposes a queryable partial generation",
            "missing target observation preserves serving snapshot and blocks only completion",
            "stale in-place status preserves an incarnation-scoped serviceability proof",
            "identity-proven embeddings stay current during sibling startup catch-up",
            "opening embeddings observation requires explicit serviceability authority",
            "cached owner observation preserves serving authority without convergence authority",
            "index-local convergence fence does not revoke a completed sibling",
            "accepted target observation survives late snapshots but not new commit fences",
            "single group synthetic publication preserves owner runtime authority",
            "target-scoped stale full text observation cannot publish old readiness",
            "targeted full text sibling remains authoritative during table catch up",
            "managed embedder preserves atomic publication policy",
            "derived coverage reasons deduplicate overlapping freshness signals",
            "managed embeddings readiness ignores finalizing catch-up after rate-limit recovery",
            "single embeddings index encoder keeps retrying coverage gaps catch-up coherent",
            "single embeddings index encoder scopes isolated enrichment failure to one index",
            "published embeddings snapshot remains queryable after isolated source failure",
            "embedding enrichment replacement retains ownership through allocation failures",
            "multi-source embedding enrichments receive a shared semantic producer identity",
            "transcriber enrichment shorthand expands into a document extraction producer",
            "asset enrichment may consume another asset artifact",
            "source readiness isolates terminal enrichment failures",
            "source readiness distinguishes durable repair debt from runtime enrichment failure",
            "managed embeddings skipped terminal sources complete backfill without fabricating replay debt",
            "repair-free embeddings aggregate retains live dense catch-up",
            "serviceable repair preserves sibling shard dense catch-up",
            "serviceable repair cannot mask sibling shard load failure",
            "index encoders preserve sibling replay debt during serviceable repair",
            "enrichment aggregation preserves telemetry and fences mixed checkpoint identity",
            "table storage status indexes one distributed snapshot by table and owner",
            "distributed join uses row estimates when byte statistics are unavailable",
            "distributed join preserves no-stat strategy when one side is unknown",
            "api http server join planner uses complete fresh local stats before metadata publication",
            "external embeddings index readiness does not require table doc coverage",
            "api http server preserves public query availability errors",
            "api http query binding generation races return retryable unavailable",
            "api http maps missing physical index only for rebuilding lifecycle",
            "api http classifies catalog-to-serving index convergence without runtime status",
            "remote rebuild quarantine preserves its source and index failure",
            "DAG activation observations override index milestones",
            "api http server create index installs exact visible config and defers lagging projection",
            "api http server create index expands schema-derived algebraic config",
            "hosted index lifecycle callback hands exact target to persistent control plane",
            "committed activation receipt rejects delayed drop after newer create",
            "committed activation receipt rejects delayed create after newer drop and coalesces exact duplicate",
            "committed activation watermark stays bounded across completed scope churn",
            "index activation client preserves progress and transport classifications",
            "resident activation journal rejects a delayed lower metadata epoch",
            "resident activation requeue cannot displace a newer queued epoch",
            "activation scheduler key includes complete storage identity",
            "whole table reconcile cannot absorb exact resident activation",
            "active structural key coalesces duplicate and requeues allocation free",
            "all structural workers retain allocation-free requeue capacity during admission bursts",
            "structural scheduler burst uses keyed coalescing and FIFO deadlines",
            "structural scheduler capacity includes active ownership",
            "yielded structural work advances under sustained new admission",
            "exact activation dual worker admission failure leaves no orphan",
            "duplicate activation cannot observe accepted before admission commits",
            "completed activation ring evicts oldest and records completion once",
            "discard retires unreferenced scope revisions under churn",
            "newer completed activation makes retained older result stale",
            "discarded newer activation cannot resurrect an older terminal result",
            "activation progress preserves every terminal failure class",
            "hosted index lifecycle owner retries transient activation failure",
            "structural activation dispatch does not convoy unrelated groups",
            "hosted index lifecycle backs off repeated stale resident observation",
            "hosted activation revalidates topology after final resident RPC",
            "hosted index lifecycle durable wake repairs worker admission failure",
            "structural reconcile retains ordered constant-time repair wake membership across plan resets",
            "startup configured indexes separate physical indexes from reserved metadata",
        }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_api_derived_coverage_tests = addFilteredTestRunArtifact(b, lib_api_derived_coverage_tests);
    run_lib_api_derived_coverage_tests.step.dependOn(&openapi_root_check.step);
    const lib_api_derived_coverage_test_step = b.step("antfly-api-derived-coverage-test", "Run focused public derived coverage tests");
    lib_api_derived_coverage_test_step.dependOn(&run_lib_api_derived_coverage_tests.step);
    const run_lib_serverless_docid_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_serverless_docid_tests,
        lib_serverless_docid_runtime_filters,
    );
    const run_api_transactions_docid_tests = addFilteredTestRunArtifact(b, api_transactions_docid_tests);
    b.step("antfly-api-transaction-commit-test", "Run routed transaction commit and entity promotion contracts").dependOn(&run_api_transactions_docid_tests.step);
    // Keep the two-owner regression runnable without compiling every
    // distributed writer and all storage test implementations.
    const hourly_filters = &.{"hourly statement phase benchmark"};
    const hourly_tests = b.addTest(.{
        .name = "api-hourly-statement-bench",
        .root_module = write_implementation_module,
        .filters = hourly_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hourly_run = addFilteredTestRunArtifactWithRuntimeFilters(b, hourly_tests, hourly_filters);
    hourly_run.setEnvironmentVariable("ANTFLY_HOURLY_BENCH", "1");
    hourly_run.has_side_effects = true;
    b.step("antfly-api-hourly-bench", "Measure local statement acquisition and pinned histogram work").dependOn(&hourly_run.step);

    // Keep the reachable consumer in the table-read root. The full linked
    // suite audits both inventories and each test must have a single owner.
    const ranked_cohort_step = b.step("antfly-api-ranked-cohort-test", "Verify pinned statistics, aggregation and paging across resident owners");
    const reachable_filters = &.{"distributed reachable pins owner pages"};
    const reachable_tests = b.addTest(.{
        .name = "api-ranked-reachable-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = reachable_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    ranked_cohort_step.dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, reachable_tests, reachable_filters).step);
    const ranked_cohort_filters = &.{ "owner-local delayed statement scans", "retained read registry", "retained read snapshot renewal", "protected owner-local statement pins", "metadata.query filtered member counts", "metadata.query routing preserves explicit text", "ranked relation aggregates keep full ordered input", "distributed txn acknowledgement windows reject misdirected", "distributed txn acknowledgement windows bind cross-table", "distributed txn acknowledgement windows enforce direct proof authority", "distributed txn acknowledgement windows reject compact", "graph admission reserves SQL", "execution separates queue", "flight recorder", "operation metrics bound series", "catalog route fence preserves legacy bytes", "retained read client search cohort", "aggregation completeness over pinned ranked rows", "aggregation completeness preserves global ranked", "api query contract published consistency", "external lake streamed column delivery", "retained page contributions", "api query contract empty fields", "api query contract ordered aggregates retain hidden inputs", "retained relation aggregates use private rows", "external lake native split cover" };
    const ranked_cohort_tests = b.addTest(.{
        .name = "api-ranked-cohort-tests",
        .root_module = write_implementation_module,
        .filters = ranked_cohort_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    ranked_cohort_step.dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, ranked_cohort_tests, ranked_cohort_filters).step);

    const write_implementation_tests = b.addTest(.{
        .name = "api-table-write-implementation-tests",
        // The ELF source-owner partition uses LLVM for Lite's 128-bit atomics.
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .root_module = write_implementation_module,
        .filters = &.{"api.table_reads.implementationTests."},
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("api-table-write-implementation-tests", b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 12 else 8) * 1024 * 1024 * 1024),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // The local partition peaked at 6.58 GB. Keep its own 8 GiB floor
    // independent of the larger LLVM consumer.
    if (target.result.os.tag == .linux and target.result.cpu.arch == .x86_64 and optimize == .debug)
        @import("../../../build_support/antfly/test_partitions.zig").setAuthoredMaxRss(b, write_implementation_tests, 8 * 1024 * 1024 * 1024);
    const alias_hierarchy_run = b.addRunArtifact(write_implementation_tests);
    @import("../../../build_support/antfly/test_support.zig").configureTestRun(alias_hierarchy_run);
    alias_hierarchy_run.addArgs(&.{ "--test-filter", "hosted distributed grouped hierarchy expands the globally selected shard page" });
    b.step("antfly-index-alias-hierarchy-test", "Verify grouped member provenance across shard and coordinator shaping")
        .dependOn(&alias_hierarchy_run.step);
    const evaluation_graph_step = b.step("inference-evaluation-graph-test", "Verify final-ranked graph starts in public and cross-range queries");
    const evaluation_public_graph = b.addRunArtifact(if (focused_public_api_compile) public_api_parity_tests else public_api_integration.executable);
    evaluation_public_graph.addArgs(&.{ "--test-filter", "public api integration supports hybrid query pruner and reranker" });
    const evaluation_distributed_graph = b.addRunArtifact(write_implementation_tests);
    evaluation_distributed_graph.addArgs(&.{ "--test-filter", "hosted cross-range graph start set follows final reranking" });
    @import("../../../build_support/antfly/test_support.zig").configureTestRun(evaluation_public_graph);
    @import("../../../build_support/antfly/test_support.zig").configureTestRun(evaluation_distributed_graph);
    evaluation_graph_step.dependOn(&evaluation_public_graph.step);
    evaluation_graph_step.dependOn(&evaluation_distributed_graph.step);
    const run_api_table_writes_docid_tests = @import("linked_tests.zig").runPair(b, api_table_writes_docid_tests, write_implementation_tests);
    const follower_recovery_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_writes_docid_tests.executable, &.{
        "distributed txn scoped follower redelivery",
        "distributed txn abort fanout",
        "distributed txn acknowledgement windows",
        "hosted participant bulk acknowledgements",
        "distributed txn bulk acknowledgement codec",
        "distributed txn coordinator never aborts after durable commit decision",
    });
    follower_recovery_run.addArg("--require-no-skips");
    b.step("antfly-api-follower-recovery-test", "Check participant decision delivery and durable recovery obligations").dependOn(&follower_recovery_run.step);
    const graph_atomic_lane_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_writes_docid_tests.executable, &.{ "raft single-group fast path retains ordinary graph transforms and rejects protected effects", "single group write cancels inside catalog capture" });
    graph_atomic_lane_run.addArg("--require-no-skips");
    b.step("antfly-api-graph-atomic-lane-test", "Qualify captured-owner atomic graph dispatch and protected-effect guards").dependOn(&graph_atomic_lane_run.step);
    const run_api_table_reads_docid_tests = @import("linked_tests.zig").runPairWithConsumerContracts(b, api_table_reads_linked_tests, write_implementation_tests, &.{
        "^api.table_reads.test.retained read client search cohort",
        "^api.table_catalog.test.retained read client search cohort",
        "^api.distributed_txn.test.retained read client search cohort",
        "^api.search_cohort.test.retained read client search cohort",
        "^api.statement_fusion.test.retained read client search cohort",
        "^api.retained_read_rpc.test.retained read client search cohort",
    });
    b.step("antfly-api-table-read-test", "Run table-read routing and internal group contracts").dependOn(&run_api_table_reads_docid_tests.step);
    const graph_scope_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_reads_linked_tests.executable, &.{ "distributed reachable", "retained read client admission retries", "retained read owner owns controls", "routed read waves stop fallback" });
    graph_scope_run.addArg("--require-no-skips");
    b.step("antfly-api-graph-scope-test", "Verify pinned graph scope admission and owner binding").dependOn(&graph_scope_run.step);
    const normalization_transport_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_reads_linked_tests.executable, &.{"retained read client"});
    normalization_transport_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-normalization-transport-test", "Verify exact normalization errors, owned pages and non-replayable retained-read failures")
        .dependOn(&normalization_transport_run.step);
    const owner_auth_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_reads_linked_tests.executable, &.{"remote credential-filtered lookup requires owner acknowledgement"});
    owner_auth_run.addArg("--require-no-skips");
    b.step("antfly-api-owner-authorization-test", "Verify filtered projection acknowledgement at the remote owner").dependOn(&owner_auth_run.step);
    // The consumer owns relational cursors and the catalog router. The
    // implementation-only cohort test root deliberately omits these suites.
    const retained_snapshot_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_reads_linked_tests.executable, &.{
        "hosted retained local and remote carriers finalize",                      "retained single-carrier window moves",
        "retained read client",                                                    "retained read owner",
        "relational statement retries unavailable capture",                        "catalog backed router",
        "resolve group routes uses one router-owned snapshot callback for fanout",
    });
    retained_snapshot_run.addArg("--require-no-skips");
    b.step("antfly-api-retained-snapshot-test", "Verify retained snapshot lifetimes, authenticated renewal and ambiguous transport cleanup")
        .dependOn(&retained_snapshot_run.step);
    const snapshot_cohort_run = addFilteredTestRunArtifactWithRuntimeFilters(b, api_table_reads_linked_tests.executable, &.{"relational row query full-key index proof requires every routed owner"});
    snapshot_cohort_run.addArg("--require-no-skips");
    b.step("antfly-api-snapshot-cohort-test", "Verify snapshot capture retry, proof cleanup and point-owner pruning").dependOn(&snapshot_cohort_run.step);
    const statement_capture_retry_run = b.addRunArtifact(api_table_reads_linked_tests.executable);
    @import("../../../build_support/antfly/test_support.zig").configureTestRun(statement_capture_retry_run);
    statement_capture_retry_run.addArgs(&.{ "--test-filter", "relational statement retries unavailable capture" });
    b.step("antfly-api-statement-capture-retry-test", "Run bounded SQL statement capture retry regression")
        .dependOn(&statement_capture_retry_run.step);
    const api_aggregation_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-aggregation-tests",
        .root_module = api_table_reads_docid_test_mod,
        .filters = &.{ "aggregation-only collection", "aggregation completeness", "aggregation context", "aggregation full-result rerun", "encode vector-only query does not create a match-all text component", "api query contract keeps filter carriers out of vector fusion" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-aggregation-test", "Run captured aggregation collection, completeness and generation regressions").dependOn(&api_aggregation_tests.run(b).step);
    const parity = b.step("operation-parity-test", "Check the same ranked pages on local, multi-owner and serverless readers");
    parity.dependOn(&b.top_level_steps.get("antfly-api-aggregation-test").?.step);
    parity.dependOn(&b.top_level_steps.get("antfly-serverless-ranking-test").?.step);
    // Pure domain tests have one small compiler owner, shared by manual API
    // gates and the normal unit aggregate instead of repeated API roots.
    inline for (.{ "antfly-api-aggregation-test", "antfly-api-table-read-test" }) |name|
        b.top_level_steps.get(name).?.step.dependOn(&b.top_level_steps.get("aggregation-plan-test").?.step);
    const rewrite_admission_contract_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "distributed txn rewrite admission", "relational integrity restore staging rewrite intent", "SQL TRUNCATE derives fresh document timelines" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-rewrite-admission-contract-test", "Verify scoped rewrite admission and durable intent binding")
        .dependOn(&addFilteredTestRunArtifact(b, rewrite_admission_contract_tests).step);
    const row_semantics_codec_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "distributed txn prepare preserves JSON null", "distributed txn prepare JSON null", "internal batch JSON null", "distributed txn range guard wire", "distributed txn prepare preserves exact content observations" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-row-semantics-codec-test", "Verify fail-closed row semantics envelopes and allocation failure cleanup")
        .dependOn(&addFilteredTestRunArtifact(b, row_semantics_codec_tests).step);
    const cypher_transaction_contract_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "transaction graph effects", "Cypher write releases retained owner reads", "api index status" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-transaction-contract-test", "Verify graph transaction staging, receipts and principal identity").dependOn(&addFilteredTestRunArtifact(b, cypher_transaction_contract_tests).step);
    const api_transaction_contract_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "distributed txn", "hosted participant", "stable distributed transaction retry", "internal batch parser owns binary staged restore controls", "merge page internal codec", "online merge private", "durable SQL session rejects duplicate savepoint ids", "durable SQL session restores generation after child rollback", "SQL transaction options update only the untouched owner session", "SQL session metadata", "replicated session" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-transactions-test", "Run transaction coordinator and participant contracts").dependOn(&addFilteredTestRunArtifact(b, api_transaction_contract_tests).step);
    const sql_generation_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{ "durable SQL session restores generation after child rollback", "SQL relation lifetime background pending controls rejoin only the current live TEMP owner", "SQL generation intents frozen births", "SQL generation intents frozen schema", "SQL generation intents private rows", "SQL generation intents preparation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_generation_run = addFilteredTestRunArtifact(b, sql_generation_tests);
    sql_generation_run.addArg("--require-no-skips");
    b.step("antfly-sql-generation-session-test", "Verify transaction-owned relation generation custody and savepoint recovery").dependOn(&sql_generation_run.step);
    const domain_cascade_tests = b.addTest(.{
        .root_module = api_transactions_docid_test_mod,
        .filters = &.{"distributed txn domain cascade"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const domain_cascade_run = addFilteredTestRunArtifact(b, domain_cascade_tests);
    domain_cascade_run.addArg("--require-no-skips");
    b.step("antfly-api-domain-cascade-test", "Verify domain provenance and defaults through distributed cascade commits").dependOn(&domain_cascade_run.step);
    const run_api_public_table_http_docid_tests = addFilteredTestRunArtifact(b, api_public_table_http_docid_tests);
    b.step("antfly-api-public-table-http-test", "Run public table HTTP response contracts").dependOn(&run_api_public_table_http_docid_tests.step);
    const api_relational_row_contract_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{ "relational mutation", "relational row query", "relational declarations", "ordinary schema update rejects unacknowledged FK generation", "FK generation publication coordinator", "FK initial create coordinator", "SQL TRUNCATE" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-relational-rows-test", "Run generated relational row and schema boundary contracts").dependOn(&addFilteredTestRunArtifact(b, api_relational_row_contract_tests).step);
    b.step("antfly-schema-expression-test", "Run durable expression semantics and bounded preparation contracts")
        .dependOn(&addCuratedTestRunArtifact(b, api_relational_row_contract_tests, &.{"relational declarations"}).step);
    const restore_lookup_authority_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{ "private restore lookup plan identity", "compiled lookup wire preserves binary scope", "owner wire preserves the absence of text", "ancestors-only hierarchy survives the internal wire re-encode without a stray group_by" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-restore-lookup-authority-test", "Run private restore lookup authority parsing and compiled wire regressions").dependOn(&addFilteredTestRunArtifact(b, restore_lookup_authority_tests).step);
    const api_index_maintenance_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{ "index maintenance", "hot-standby mutation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-index-maintenance-test", "Run generation-fenced index maintenance admission and recovery contracts").dependOn(&addFilteredTestRunArtifact(b, api_index_maintenance_tests).step);
    const api_storage_capability_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{"serverless capabilities"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-storage-capabilities-test", "Run backend relational capability admission contracts").dependOn(&addFilteredTestRunArtifact(b, api_storage_capability_tests).step);
    const api_relational_index_status_tests = b.addTest(.{
        .root_module = api_public_table_http_docid_test_mod,
        .filters = &.{"relational index status"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-relational-index-status-test", "Run unified relational index readiness and owner coverage contracts").dependOn(&addFilteredTestRunArtifact(b, api_relational_index_status_tests).step);
    const api_relational_topology_contract_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-relational-topology-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{ "internal batch topology control", "relational backup cohort" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-relational-topology-test", "Run private lifecycle control and backup cohort contracts").dependOn(&api_relational_topology_contract_tests.run(b).step);
    const run_raft_transition_runtime_docid_tests = addFilteredTestRunArtifact(b, raft_transition_runtime_docid_tests);
    const api_table_writes_production_regression_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-table-write-lifecycle-tests",
        .root_module = api_table_writes_docid_test_mod,
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 12 else 7) * 1024 * 1024 * 1024,
        .filters = &.{
            "restore staging private provisioning",
            "provisioned native history root",
            "ordered history consumer",
            "provisioned table write source drop table",
            "provisioned table drop cache drain",
            "provisioned writer cache starts DB workers after stable entry installation",
            "writer cache rejects invalid context topology before publishing a replicated owner",
            "table write source restore acquires lifecycle unless caller reserves it",
            "provisioned native backup restore repeats through shared read and write owners",
            "native backup coordinator quiescence retry is bounded",
            "native backup reclaims crash-left snapshot attempts from durable markers",
            "native backup reclaims a crash marker before snapshot root creation",
            "native backup never reclaims an old attempt with a live lease",
            "provisioned table write source create table provisions local indexes and schema",
            "provisioned create succeeds when post-commit runtime status is fenced",
            "provisioned create retries a retired cache lease before structural publication",
            "provisioned create reuses a generation opened by startup reconciliation",
            "provisioned owner clone snapshot preserves retired runtime counters",
            "provisioned create installs managed enrichment despite a matching stale fingerprint",
            "provisioned create index enqueues target-fenced cached-writer activation",
            "cached runtime status is independent of writer lock and target observation",
            "provisioned table write source runtime status serves cached snapshot during active same-table work",
            "provisioned table write source runtime status still serves unrelated table snapshot while source mutex is busy",
            "provisioned table write source best effort publish does not advertise lock contention as an empty table",
            "artifact repair shard run request",
            "hosted repair defers work without draining replay on a resumed page",
            "hosted repair observes a real terminal shard without dispatching it",
            "hosted repair dispatch reaches a later shard with document replay parked",
            "hosted backup forwarding preserves external io authority",
            "backup storage resolution rejects a reused table name from another incarnation",
            "provisioned table restore retry repairs exact incomplete restore state through active writer",
            "provisioned table restore preparation blocks writes and competing structural mutation",
            "provisioned table restore preparation blocks writes while allowing reads",
            "resident group write releases queued reads before remote completion",
            "provisioned table transition activity excludes writers but preserves reads",
            "provisioned table transition waiter queues ahead of later writers",
            "provisioned table transition waiter queues ahead of later readers",
            "provisioned table write source read request permits replicated apply activity",
            "provisioned table write source merge finalize hands admission only to its committed entry",
            "provisioned table group operation waiter queues ahead of later readers",
            "provisioned table write source drop table cancels index repair before structural admission",
            "dropped table quarantine path keeps valid API names in one portable component",
            "malformed recovery intent is durably removed from the active queue and counted",
            "transient recovery intent read failure retains active work and retries successfully",
            "dropped table recovery drains a wake coalesced during the active scan",
            "dropped table recovery watchdog repairs a failed durable enqueue",
            "provisioned table drop persists cleanup intent before filesystem failure and recovers after restart",
            "provisioned table drop retains repair intent until catalog ownership clears",
            "replica retirement journal distinguishes active retained and committed removal",
            "replica retirement journal batches preserve every group phase",
            "replica retirement batch identity is canonical and rejects duplicate groups",
            "retired repair intent formats",
            "replica retirement recovery discards a prepared orphan whose catalog removal aborted",
            "hosted source publication recovers durable dropped-table intent",
            "hosted background writes carry the selected catalog fence through routed Raft admission",
            "provisioned table write source drop table retires old publication authority",
            "provisioned table write source drop table does not hold local db mutex during background delete",
            "provisioned table write request queues structural reconcile ahead of later writes",
            "structural reconcile reservation defers metadata group refresh without blocking admitted work",
            "queued structural reconcile reserves write admission before its worker starts",
            "queued index catch-up does not reserve table write admission",
            "targeted index reconciliation stales only the named cached index",
            "targeted repair visibility edge preserves exact sibling cache authority",
            "unrelated repair visibility edge invalidates during targeted reconciliation",
            "repair edge after target release retains target authority until handoff",
            "initial build edge after target authority release preserves runtime observation",
            "fenced blocking status publication preserves accepted serving snapshot",
            "ownerless blocking publication preserves serving facts and fences convergence",
            "targeted index cache update retains the published sibling snapshot through handoff",
            "index reconciliation request enqueues a catalog-deleted target without create admission",
            "structural reconcile retry backoff is bounded",
            "structural reconcile productive quantum yields immediately while blocked work backs off",
            "structural reconcile retries a transient worker failure",
            "db structural mutation autonomously retries transient maintenance restart failures",
            "structural reconcile returns a bounded pending quantum while a group is busy",
            "structural reconcile publishes durable index repair debt once per group",
            "structural repair handoff keeps status fenced through final shard visibility",
            "repair handoff status settles after authoritative cached publication",
            "live repair final audit excludes concurrent group mutation through publication",
            "live repair validates resident writer against current catalog not queued metadata",
            "terminal repair publication settles handoff or retains one fenced retry",
            "managed create publication handoff releases on converged owner publication",
            "managed dense publication handoff releases when its incarnation is superseded",
            "hosted index lifecycle callback hands exact target to persistent control plane",
            "committed activation receipt rejects delayed drop after newer create",
            "committed activation receipt rejects delayed create after newer drop and coalesces exact duplicate",
            "committed activation watermark stays bounded across completed scope churn",
            "resident activation journal rejects a delayed lower metadata epoch",
            "resident activation requeue cannot displace a newer queued epoch",
            "activation scheduler key includes complete storage identity",
            "whole table reconcile cannot absorb exact resident activation",
            "active structural key coalesces duplicate and requeues allocation free",
            "structural scheduler burst uses keyed coalescing and FIFO deadlines",
            "structural scheduler capacity includes active ownership",
            "yielded structural work advances under sustained new admission",
            "exact activation dual worker admission failure leaves no orphan",
            "duplicate activation cannot observe accepted before admission commits",
            "completed activation ring evicts oldest and records completion once",
            "discard retires unreferenced scope revisions under churn",
            "newer completed activation makes retained older result stale",
            "discarded newer activation cannot resurrect an older terminal result",
            "activation progress preserves every terminal failure class",
            "hosted index lifecycle owner retries transient activation failure",
            "structural activation dispatch does not convoy unrelated groups",
            "hosted index lifecycle backs off repeated stale resident observation",
            "hosted activation revalidates topology after final resident RPC",
            "hosted index lifecycle durable wake repairs worker admission failure",
            "structural reconcile retains ordered constant-time repair wake membership across plan resets",
            "resident DB retry preparation waits outside admission for writer publication",
            "resident DB retry preparation does not block a borrowed std.Io scheduler",
            "write cache pending closes yield to the borrowed scheduler",
            "admitted resident DB lease never waits for an in-flight writer publication",
            "write cache local mutation preempts stale startup writer",
            "structural reconcile pending set never revisits completed groups",
            "structural reconcile completion rejects ranges added after contract capture",
            "structural reconcile production topology fence rejects ranges added after capture",
            "structural reconcile production catalog fails closed without table publication fence",
            "structural reconcile fences incarnation initialization and discards empty topology",
            "provisioned structural reconcile blocks table write admission",
            "provisioned source quiesce closes cleanup admission and drains accepted owner jobs",
            "provisioned source quiesce retains activity until borrowed transaction callbacks drain",
            "provisioned schema reconcile keeps reads and status available",
            "busy startup open preserves fresh writer runtime status",
            "managed startup catch-up marks FileNotFound index open terminal degraded",
            "managed startup catch-up preserves restore repair debt while index load is terminal",
            "managed startup catch-up defers while shared bulk ingest state is active",
            "clean generated startup inspection does not retain a resident writer",
            "managed startup catch-up retains resolver-only recovery after reopen",
            "managed startup catch-up retains cursor-only resolver recovery on workerless reopen",
            "managed startup catch-up allocation failure preserves bounded retry",
            "managed startup catch-up quarantines repeated zero progress with bounded backoff",
            "standby HA replay reconciles managed indexes without opening the public write gate",
            "cold replicated apply preserves declared full text projection across retained reopen",
            "managed structural catch-up delegates durable generation repair without rebuilding inline",
            "managed structural catch-up leaves pending enrichment with the asynchronous owner",
            "managed structural catch-up does not delegate an empty producer handoff",
            "standalone managed structural catch-up owns admitted enrichment progress",
            "managed catch-up reaches durable generation repair when dense replay needs an artifact rebuild",
            "managed create publication handoff ignores unrelated index debt",
            "db managed vector admission captures writes while durable repair is pending",
            "db managed repair scheduler defers canonical worker until shadow activation",
            "index repair inspection window is bounded and rotates fairly",
            "resident index repair scheduler skips deferred prefixes with bounded fair quanta",
            "resident index repair scheduler maintains exact aggregate wake precedence",
            "resident index repair progress waits are revision scoped and event driven",
            "index repair intent string replacement is allocation failure safe",
            "quarantine binding reconciliation serializes with terminal transition",
            "rollback predecessor retry policy preserves automatic recovery boundaries",
            "db missing activation certification rolls back to serviceable dense predecessor",
            "db missing activation certification exposes predecessor action required",
            "db failed activated dense generation rolls back to retained predecessor",
            "repair admission revisions stay fail closed and reject delayed publishers",
            "db progressive managed admission serves a checkpointed partial generation",
            "db completed managed admission emits an initial build clear edge",
            "db removing one repair pin preserves pressure gate for another index",
            "db dense replay failure upgrades a preflight validation intent",
            "db durable repair classification emits exact admission and action edges",
            "db managed algebraic admission builds and reopens",
            "db algebraic generation build yields and resumes from its durable source cursor",
            "db forced algebraic repair persists an operator generation intent before execution",
            "db algebraic post-commit activation crash recovers through generation repair",
            "table provisioner admits algebraic index on a non-empty table through generation repair",
            "structural reconcile reconfigures retained writer before managed dense writes",
            "target index reconciliation never mutates sibling indexes",
            "target index reconciliation does not wait for sibling storage maintenance",
            "target index reconciliation retires orphaned inline enrichments after deletion retry",
            "replica root reconcile enqueues newly admitted managed full text repair",
            "managed repair visibility edges retire cached readers and runtime status",
            "repair visibility progress does not churn readers without an admission edge",
            "table runtime snapshot cache invalidation fences a stale observed publisher",
            "maintenance runtime status preserves source observation without inventing targets",
            "targeted structural publication cannot regress an untouched sibling generation",
            "runtime status hook orders completed observation without crossing invalidation",
            "provisioned owner publication advances exact index replay target",
            "structural repair publication advances the table lifecycle epoch",
            "targeted repair publication preserves sibling authority fence",
            "status publication fence does not suppress structural work re-drive",
            "table runtime snapshot cache live publication does not starve structural refresh",
            "runtime owner retirement preserves serving snapshot and fences convergence",
            "failed exact handoff accepts identity without fabricating serving authority",
            "target authority uses bound catalog groups instead of cached group count",
            "synthetic refresh preserves post-fence target facts before serving handoff",
            "read mirror allocation failure cannot attach replacement authority to predecessor identity",
            "background refresh completes exact multi-group target handoff incrementally",
            "background refresh exact target allocation failure is atomic and leak free",
            "background refresh completes absent multi-group target handoff incrementally",
            "table runtime snapshot cache preserves live completion over regressing persisted projection",
            "catching up observation preserves same-incarnation published visibility",
            "catching up observation cannot preserve a same-config replacement incarnation",
            "catching up observation cannot preserve across an lsm root change",
            "unpublished embeddings incarnation cannot mint catch up serviceability",
            "empty embeddings incarnation preserves serviceability during catch up",
            "synthetic relabel cannot reuse cached catch up serviceability",
            "all-skipped embeddings incarnation preserves logical publication during catch up",
            "table runtime snapshot cache table fences isolate unrelated invalidations",
            "runtime status cache publishes unaffected tables and retries only invalidated tables",
            "runtime status cache stable absence removal retires the old table epoch",
            "group read payload preparation and retirement stay off the global cache mutex",
            "blocked read payload preparation does not convoy an unrelated table",
            "blocked table refresh preparation does not convoy unrelated publication",
            "activation failure projection preserves every stable failure code",
            "terminal activation failure precedes and binds its exact catalog row",
            "terminal drop failure never acknowledges absence and remains actionable",
            "terminal failure result distinguishes supersession and reserved storage",
            "incremental group acknowledgement sync is linear with one global handoff",
            "provisioned named index repair keeps group queued for aggregate debt audit",
            "dirty table tracking stays bounded to writer cache ownership",
            "writer cache eviction retires dirty ownership after the last cache owner",
            "persistent descriptor exhaustion is a retryable writer-open conflict",
            "prepared writer open evicts an inactive sibling group before retrying descriptor pressure",
            "prepared writer open reclaims descriptor capacity from startup cache",
            "forwarded write sources use the local writer owner dirty lifecycle",
            "writer cache distinguishes borrowed publisher callbacks and synchronization",
            "HA ownership transition invalidates cached visibility and dirty identities",
            "HA ownership transition serializes with active writer cache mutation",
            "HA seed request admission drains accepted writes and closes the preflight race",
            "startup cache clear retires dirty identity without a serving owner",
            "dirty auto bulk writer publishes runtime status without closing the cached writer",
            "auto bulk max-window request waits for idle finish",
            "split transition auto bulk publication retries while a writer lease is active",
            "median key lookup reuses startup writer instead of reopening its root",
            "write cache retirement is allocation-free after entry installation",
            "write cache transition locks use stable cache roles instead of addresses",
            "provider shutdown barrier closes cached dbs and remains idempotent",
            "provider shutdown barrier joins an in-flight generated embedding call",
            "writer cache metric pin batch release compacts retired entries once",
            "writer cache bulk transition fences only its table",
            "db runtime relabel cannot reuse cached index serviceability",
            "provisioned read cache retirement is allocation-free after entry installation",
            "provisioned group storage prunes stale visible root generations",
            "provisioned Raft snapshot install retains the right side during an active split",
            "provisioned Raft snapshot install publishes a fenced group generation",
            "provisioned Raft snapshot install rejects a changed catalog contract",
            "prepared generation publication rolls back before serving admission",
            "prepared generation reconciliation rolls back an exchanged candidate",
            "prepared first generation reconciliation removes an unvalidated candidate",
            "committed generation reconciliation preserves the validated candidate",
            "generation publication marker parsing preserves allocator exhaustion",
            "manual generation runtime uses an explicit filesystem io authority",
            "provisioned table write source borrows runtime IO without native fallback",
        },
    }, write_implementation_tests);
    const run_api_table_writes_production_regression_tests = api_table_writes_production_regression_tests.run(b);
    const source_admission_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-source-admission-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{ "bound source admission", "bound stable single-group transaction retry" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("source-admission-test", "Verify durable source receipts through native transaction admission").dependOn(&source_admission_tests.run(b).step);
    const native_source_plan_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "native-source-plan-control-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{"native source plan control"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("native-source-plan-control-test", "Verify source artifact commands through the actual native engine boundary").dependOn(&native_source_plan_tests.run(b).step);
    const native_history_consumer_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "native-history-consumer-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{"native history consumer control"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("native-history-consumer-test", "Verify durable root consumer control through the native engine boundary")
        .dependOn(&native_history_consumer_tests.run(b).step);
    const restore_provisioning_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-restore-provisioning-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{"restore staging private provisioning"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-restore-provisioning-test", "Run private hidden owner reservation and writer-cache admission").dependOn(&restore_provisioning_tests.run(b).step);
    const enrichment_provisioning_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-enrichment-provisioning-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{ "provisioning detects", "provisioning does not require" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-enrichment-provisioning-test", "Run asset-producer provisioning detection for enrichment configs").dependOn(&enrichment_provisioning_tests.run(b).step);
    const hosted_batch_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-hosted-batch-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "provisioned recovery routes the final acknowledgement to an unmounted coordinator",
            "hosted remote batch prefers routed Raft protocol with safe legacy fallback",
            "range tracking activation uses a fenced owner-routed Raft command",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-hosted-batch-test", "Run hosted batch forwarding authority and canonical wire regressions").dependOn(&hosted_batch_tests.run(b).step);
    const run_api_table_writes_production_regression_unit_tests = api_table_writes_production_regression_tests.run(b);
    // These stateful suites each open several DB/index runtimes. Keep their
    // aggregate-gate runs on one lane so bounded CI hosts do not convert
    // aggregate memory pressure into allocator failures. Focused aliases use
    // the independent run artifacts above.
    run_api_table_writes_production_regression_unit_tests.step.dependOn(public_api_parity_test_step);
    const api_table_writes_production_regression_step = b.step("antfly-api-table-writes-lifecycle-test", "Run focused restore and writer-cache lifecycle regressions");
    api_table_writes_production_regression_step.dependOn(&run_api_table_writes_production_regression_tests.step);
    const replica_retirement_batch_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-replica-retirement-batch-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "replica retirement journal batches preserve every group phase",
            "replica retirement journal distinguishes active retained and committed removal",
            "retired repair intent formats",
            "replica retirement recovery discards a prepared orphan",
            "malformed recovery intent is durably removed",
            "provisioned table drop retains repair intent",
            "private initial child retirement requires canceled local publication",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }, write_implementation_tests);
    b.step("antfly-api-replica-retirement-batch-test", "Run the durable replica-retirement batch decoder regression").dependOn(&replica_retirement_batch_tests.run(b).step);
    const api_create_structural_retry_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-table-create-retry-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "provisioned table write source create table provisions local indexes and schema",
            "provisioned create retries a retired cache lease before structural publication",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    }, write_implementation_tests);
    const run_api_create_structural_retry_tests = api_create_structural_retry_tests.run(b);
    const api_create_structural_retry_step = b.step(
        "antfly-api-create-structural-retry-test",
        "Run isolated create metadata and structural-publication regressions",
    );
    api_create_structural_retry_step.dependOn(&run_api_create_structural_retry_tests.step);
    const api_table_writes_restore_repeat_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-table-restore-repeat-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "provisioned native backup restore repeats through shared read and write owners",
            "provisioned table restore retry repairs exact incomplete restore state through active writer",
            "managed native restore repair retains target backend admission for staged open",
            "native backup reclaims crash-left snapshot attempts from durable markers",
            "native backup reclaims a crash marker before snapshot root creation",
            "native backup never reclaims an old attempt with a live lease",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    }, write_implementation_tests);
    const run_api_table_writes_restore_repeat_tests = api_table_writes_restore_repeat_tests.run(b);
    const api_table_writes_restore_repeat_step = b.step("antfly-api-table-writes-restore-repeat-test", "Run focused native restore identity and shared-owner regressions");
    api_table_writes_restore_repeat_step.dependOn(&run_api_table_writes_restore_repeat_tests.step);
    const lib_docid_lifecycle_runtime_filters: []const []const u8 = &.{
        "metadata reconciler does not automatically split ordinal exhausted doc identity",
        "metadata state classifies mixed-version doc identity lifecycle reports",
        "metadata state marks doc identity rebuild required on range namespace mismatch",
        "metadata merge validation handles rolling mixed-version doc identity status fixtures",
        "metadata split request validation rejects stale doc identity namespace",
        "metadata http server rejects split and merge during active doc identity reassignment before source mutation",
        "table workflow doc identity guards reject active transition intents",
        "metadata reconciler doc identity guards block new planning during active reassignment",
        "metadata reconciler does not upsert desired split with stale doc identity namespace",
        "metadata reconciler allows explicit merge with doc identity reassignment opt-in",
        "distributed join follow-up pagination requires stamped identity request",
        "distributed join group-local hit pagination reuses structured search generation",
        "distributed join rejects doc identity rebuild before right-table fanout",
        "distributed join stateful shuffle rejects doc identity rebuild before worker dispatch",
        "distributed graph rejects doc identity rebuild before cross-range fanout",
        "distributed graph rejects unstamped result refs before cross-range fanout",
        "api distributed graph hydrate carries identity generation and clears cross-range ordinals",
        "internal worker doc identity exchange audit covers every boundary",
        "aggregation context rejects non-current identity generation",
        "aggregation full-result rerun can reuse snapped result identity generation",
        "explicit text stats requests preserve identity generation",
        "explicit text stats requests reject stale identity generation",
        "structured filter doc set cache separates shared namespace generation keys",
        "cache invalidates ownership move prefix without reviving pinned generations",
        "db text compaction preserves ordinal filters across reopen",
        "db lsm primary compaction preserves doc identity ordinals",
        "db allocates final document ordinal with all index families present",
        "identity namespace reassignment preserves snapshot generations and rejects stale writers",
        "near-u32 ordinal pressure preserves sparse high ordinal state through reassignment",
        "index manager split handoff preserves interleaved write and query summaries",
        "db stats flag document identity ordinal capacity exhaustion",
        "db rejects new document writes at ordinal exhaustion for every sync level",
        "db transaction intent writes reject new documents at ordinal exhaustion",
        "db search requests default to current identity generation snapshot",
        "db validates internal resolved doc filter wire namespace and generation",
        "db resolved doc-set projection honors identity read generation",
        "doc filter wire rejects old required-field fixtures but tolerates additive fields",
        "doc filter wire rejects invalid ordinal fixtures from mixed-version senders",
    };
    const lib_docid_lifecycle_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        // The API anchor exposes lazily imported join and table-read tests.
        // Keep it compile-only so the lifecycle selection remains unchanged.
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, lib_docid_lifecycle_runtime_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_docid_lifecycle_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_docid_lifecycle_tests,
        lib_docid_lifecycle_runtime_filters,
    );

    const api_backup_restore_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_backup_restore_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.antfly_test_mod.strip,
    });
    test_imports.configure(b, api_backup_restore_test_mod, true);
    api_backup_restore_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const atomic_row_preparation_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "distributed txn UUID defaults materialize once before integrity traversal", "system catalog validates writes against table-specific extension data shapes" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-atomic-row-preparation-test", "Verify owned UUID defaults and independent extension shape enforcement")
        .dependOn(&addFilteredTestRunArtifact(b, atomic_row_preparation_tests).step);
    const hosted_fk_placement_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"hosted relational parent placement opens a real Raft owner"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-fk-placement-test", "Run mounted metadata and relational parent owner placement regression")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_fk_placement_tests).step);
    const sql_rewrite_receipt_tests = @import("linked_tests.zig").add(b, .{
        .name = "sql-rewrite-receipt-tests",
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "SQL catalog DDL readiness", "SQL rewrite response retains admitted and uncertain restore handles", "SQL DDL receipt status distinguishes unknown admission", "SQL UUID prepared CREATE TABLE commits and replays catalog topology only on execute", "relational UUID preparation canonicalizes before durable row and index extraction", "relational UUID ingress shares canonical typed bytes and semantic hash", "initial foreign-key create distinguishes unknown admission from accepted work", "primary key schema lowering retains deferred timing and rejects empty keys", "relational primary keys retain deferred enforcement timing", "restore immutable rewrite failures are terminal but transport pressure is retryable", "httpx restore owner accepts bounded rewrite source chunks above legacy control limit" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-sql-rewrite-receipt-test", "Run SQL rewrite receipt and unknown-admission response regression")
        .dependOn(&sql_rewrite_receipt_tests.run(b).step);
    // This physical-owner suite has no linked storage-kernel archive to own
    // compiler/UBSan support. An external native link must own those runtimes
    // explicitly, just like the production C API archive does.
    const sql_test_runtime_mod = b.createModule(.{
        .root_source_file = b.addWriteFiles().add("sql-test-runtime.zig", ""),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const sql_test_runtime = b.addLibrary(.{ .name = "sql-test-runtime", .root_module = sql_test_runtime_mod, .use_llvm = true });
    sql_test_runtime.bundle_compiler_rt = true;
    sql_test_runtime.bundle_ubsan_rt = true;
    sql_rewrite_receipt_tests.executable.root_module.linkLibrary(sql_test_runtime);
    const sql_uuid_catalog_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"SQL UUID prepared CREATE TABLE commits and replays catalog topology only on execute"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-sql-uuid-catalog-test", "Run prepared SQL UUID catalog and owner publication regression")
        .dependOn(&addFilteredTestRunArtifact(b, sql_uuid_catalog_tests).step);
    const pk_failure_abi_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/runtime_failure_abi.zig"),
        .target = target,
        .optimize = optimize,
    });
    const pk_failure_identity_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/runtime_failure_identity.zig"),
        .target = target,
        .optimize = optimize,
    });
    pk_failure_identity_mod.addImport("runtime_failure_abi", pk_failure_abi_mod);
    const pk_failure_identity_tests = b.addTest(.{
        .root_module = pk_failure_identity_mod,
        .filters = &.{ "registered storage-kernel errors are unique and round trip without losing identity", "privacy committed Raft contention survives the active storage owner ABI" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const pk_failure_identity_run = addFilteredTestRunArtifact(b, pk_failure_identity_tests);
    b.step("antfly-api-pk-restore-error-identity-test", "Run exact native invalid-row restore error identity regression")
        .dependOn(&pk_failure_identity_run.step);
    privacy_step.dependOn(&pk_failure_identity_run.step);
    const probe = b.addModule("operation_sql_probe", .{ .root_source_file = b.path("tools/operation_sql.zig"), .target = target, .optimize = optimize });
    probe.addImport("grammar", b.modules.get("antfly_sql_grammar").?);
    probe.addImport("antfly_platform", antfly_imports.platform);
    const operation_sql_requests = b.addModule("operation_sql_requests", .{
        .strip = options.antfly_test_mod.strip,
        .root_source_file = b.path("pkg/antfly/src/operation_sql_requests.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, operation_sql_requests);
    operation_sql_requests.addImport("quepaxa", antfly_imports.quepaxa);
    operation_sql_requests.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    operation_sql_requests.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    operation_sql_requests.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const operation_sql_requests_storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    operation_sql_requests_storage.addImport("antfly_root", operation_sql_requests);
    operation_sql_requests_storage.addImport("antfly_platform", antfly_imports.platform);
    operation_sql_requests.addImport("usermgr_storage", operation_sql_requests_storage);
    operation_sql_requests.addImport("antfly_sql_grammar", probe);
    const operation_sql_lite = b.addModule("operation_sql_lite", .{
        .strip = options.antfly_test_mod.strip,
        .root_source_file = b.path("pkg/antfly/src/operation_sql_lite.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, operation_sql_lite, true);
    operation_sql_lite.addImport("quepaxa", antfly_imports.quepaxa);
    operation_sql_lite.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    operation_sql_lite.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    operation_sql_lite.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const operation_sql_lite_storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    operation_sql_lite_storage.addImport("antfly_root", operation_sql_lite);
    operation_sql_lite_storage.addImport("antfly_platform", antfly_imports.platform);
    operation_sql_lite.addImport("usermgr_storage", operation_sql_lite_storage);
    const lite_options = b.addOptions();
    lite_options.addOption(bool, "linked_storage", false);
    operation_sql_lite.addOptions("capi_build_options", lite_options);
    operation_sql_lite.addImport("antfly_storage_root", operation_sql_lite);
    operation_sql_lite.addImport("antfly_sql_grammar", probe);

    const requests_bench = b.step("operation-sql-bench", "Compare complete SQL requests with the original parser");
    const request_tests = operationRequestTests(b, operation_sql_requests, "operation_sql_requests");
    const lite_tests = operationRequestTests(b, operation_sql_lite, "operation_sql_lite");
    const rootBenchmark = @import("../../../build_support/antfly/test_partitions.zig").addRootBenchmark;
    requests_bench.dependOn(&rootBenchmark(b, request_tests, &.{
        "operation SQL request standalone", "operation SQL request distributed",
    }).step);
    requests_bench.dependOn(&rootBenchmark(b, lite_tests, &.{"operation SQL request Lite"}).step);

    const qualification = b.step("operation-qualification", "Run full-request SQL, ranked reader parity and historical restore checks");
    qualification.dependOn(requests_bench);
    qualification.dependOn(parity);
    qualification.dependOn(&b.top_level_steps.get("operation-restore-test").?.step);

    const sql_owner_lifecycle_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_sql_owner_lifecycle_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, sql_owner_lifecycle_test_mod);
    sql_owner_lifecycle_test_mod.addImport("quepaxa", antfly_imports.quepaxa);
    sql_owner_lifecycle_test_mod.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    sql_owner_lifecycle_test_mod.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    sql_owner_lifecycle_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const sql_owner_usermgr_storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    sql_owner_usermgr_storage.addImport("antfly_root", sql_owner_lifecycle_test_mod);
    sql_owner_usermgr_storage.addImport("antfly_platform", antfly_imports.platform);
    sql_owner_lifecycle_test_mod.addImport("usermgr_storage", sql_owner_usermgr_storage);
    const graph_trigger_public_filters: []const []const u8 = &.{ "mounted PostgreSQL original trigger attachment replacement and retirement preserve default statement semantics across native cold restart", "mounted PostgreSQL original ordinary trigger supersessions preserve events predicates arguments and cold activation", "mounted ordinary single owner graph transforms remain available without trigger state or preparation grants across cold restart", "mounted raw trigger transforms FK cascades and graph effects share RLS constraints one atomic decision and cold no refire", "mounted coordinated graph rows use genuine trigger absence RLS atomicity lost replies and cold prepared image replay", "mounted default dynamic document graph transactions coalesce once enforce credential filters and recover exact cold images", "mounted trigger logical relation identity survives TRUNCATE cold restart and fresh same-name CREATE gets a new identity", "mounted SQL original canonical MATCH", "mounted SQL graph joined hits" };
    const native_explicit_pk_filters: []const []const u8 = &.{ "mounted native explicit primary key command stages unique admission after real activation and preserves rollback and cold commit", "SQL relation lifetime native frozen lock delivery reaches the receiving owner before ABORT fallback" };
    const extension_original_filters: []const []const u8 = &.{ "postgres executor registration map failure preserves caller ownership and frees allocated wrapper", "API owned foreign registry publishes one complete lazy factory and releases every failed allocation", "API concurrent foreign registry initialization shares one process owner", "SQL extension native adapter preserves control rejection identities and owned cold receipts", "mounted SQL extension originals own real WASM members and retain exact lifecycle outcomes across cold restart", "SQL WASM statement shares actual immutable modules across exports and retains one bounded reservation", "SQL WASM typed callable JSON preserves null exact numbers arrays temporal and range domains", "wasmtime SQL statement retains verified compiled pure module and rejects artifact import and type substitutions", "wasmtime SQL statement releases valid result buffers on copy failure" };
    // The step selects these at runtime, so the binary must also compile them.
    const preparation_authority_filters: []const []const u8 = &.{ "dedicated SQL preparation", "default auth disabled SQL owner grants", "restored and created trigger functions", "SQL temporary creation requires preparation authority", "SQL owner minter selection" };
    const mounted_trigger_restore_filters: []const []const u8 = &.{"mounted public independent and cohort trigger restores cross genuine metadata realms through explicit immutable function mappings and cold restart"};
    const trigger_restore_contract_filters: []const []const u8 = &.{ "public table and cluster restore own explicit routine identity mappings", "restore routine mappings survive retries takeover and bind idempotency", "restore trigger actor incarnation", "restore routine mapping preserves", "staged trigger handoff", "restore trigger user authorization", "SQL table trigger restore and backup", "trigger restore callable leases", "UNLOGGED schema only", "native artifact restore admission" };
    // Compile the expensive linked-control owner once; each gate selects its
    // own runtime campaign and independently requires no skips.
    const sql_owner_lifecycle_tests = b.addTest(.{
        .name = "api-sql-owner-lifecycle-tests",
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = compileFiltersWithAnchors(b, std.mem.concat(b.allocator, []const u8, &.{ graph_trigger_public_filters, native_explicit_pk_filters, extension_original_filters, trigger_restore_contract_filters, mounted_trigger_restore_filters, preparation_authority_filters }) catch @panic("OOM"), selectTestFilters(b, &.{
            "mounted SQL SECURITY LABEL originals retain real provider policy identity authorization and cold labels",
            "mounted SQL LIKE declaration copies retain grants constraints isolation and cold owners",
            "mounted SQL LIKE full ownership lifetime retires borrowed defaults and fresh identities through cold owners",
            "mounted SQL original prepared transactions retain multi-owner intents across complete cold restart",
            // Runtime native-lifetime gates audit these exact compiled tests.
            "mounted SQL original native TEMP and UNLOGGED lifetimes preserve owner isolation population rollback and clean restart",
            "SQL catalog ordinary connectionless generated constraints use native namespace name admission",
            "metadata runtime retries authority loss from control rounds",
            "API kernel ABI rejects mismatched context and function-table prefixes",
            "SQL command producer native ingress discovers one database enrolls exact owners and never reissues a body",
            "SQL relation lifetime background pending controls rejoin only the current live TEMP owner",
            "SQL command producer native shutdown drains only current issuer and retains unknown custody across cold reopen",
            "API kernel SQL shutdown validates deadline authority before handle access and forwards the exact lifecycle",
            "API kernel combined privacy profile rejects34 and mismatched types before borrowed inputs",
            "SQL shutdown joins main pgwire ingress before source retirement and backend teardown",
            "SQL relation lifetime scoped cleanup drives only an admitted exact child and rejects substituted custody before owner effects",
            "SQL relation lifetime standalone cleanup keeps metadata leadership and exact retained TEMP ancestor authority",
            "SQL relation lifetime retirement capture rejects stale reserved heads before manifest selection",
            "SQL relation lifetime retirement capture binds bounded catalog bytes descriptor namespace and exact request",
            "SQL relation lifetime reserved native planner captures once without generic reads or live connection owner",
            "SQL relation lifetime retirement capture metadata cache releases many owner catalogs with an arena caller",
            "SQL relation lifetime retirement delivery preserves the exact captured native owner and range without fresh Raft lookup",
            "SQL relation lifetime captured retirement delivery selects exact native store without Raft rediscovery",
            "SQL relation lifetime table retirement preparation requires exact private authority before owner capture",
            "httpx private schema preparation retirement alternative binds service authority scope and budget",
            "table retirement preparation transport reuses strict private schema route without replay",
            "mounted SQL original advisory locks",
            "mounted SQL original table and row locks",
            "mounted SQL original joins",
            "mounted SQL original notifications",
            "pgwire notifications",
            "mounted SQL native sync controls",
            "pgwire native sync controls",
            "pgwire transaction preparation",
            "mounted SQL original maintenance preserves all owners rows authorization and cold progress",
            "SQL statistics cache cannot start owner work after native read admission",
            "mounted SQL original authorization preserves PostgreSQL matrices credential caps filtered mutations and cold revocation",
            "SQL role admission observes a lost reply once and never replays a proven rejection",
            "SQL privileges staged intent survives private recovery without public injection or native authority loss",
            "SQL privileges commit cuts fence revocation credential caps incarnations and physical identity without native grants",
            "SQL privileges integrity normalization preserves admitted intent and discovered native participants",
            "SQL privileges integrity proof caches remain bound to their admission authority",
            "SQL privileges legacy policy owners require a matching forward identity",
            "mounted SQL original role defaults retain old logins admit future defaults and recover cold connections",
            "mounted SQL original database defaults",
            "SQL database defaults read authority",
            "mounted SQL connection command admission",
            "HTTP role default timeout retains hard limits and includes connection lookup time",
            "mounted SQL ADD PRIMARY KEY publishes only validated fresh generation",
            "mounted SQL original nullability validates staged generations and preserves relaxation across restart",
            "mounted SQL original validation publication",
            "mounted SQL original foreign key validation",
            "mounted SQL original nullability relaxation preserves UUID rows through lost replies and cold recovery",
            "httpx SQL original nullability relaxation preserves ambiguous metadata results across cold authority recovery",
            "mounted SQL original schema lifecycles preserve postimages enforcement and cold owners",
            "mounted SQL original constraint rename preserves validation and cold enforcement",
            "mounted SQL object comment renames preserve CHECK UNIQUE backing index and FK identities through cold publication",
            "mounted SQL original covering constraints publish atomic native payloads and cold enforcement",
            "mounted SQL named FK and CHECK timing preserves schema epochs",
            "mounted SQL original transaction characteristics retain snapshots and savepoint modes",
            "mounted SQL transaction cohort pins unseen tables document roots savepoints and rejects cold recapture",
            "mounted SQL original document CREATE shares native schemas writes and cold recovery",
            "mounted SQL original tablespace names preserve bound owners deletion guards and restart",
            "mounted SQL original tablespace creation shares native placement identity refusals and cold owners",
            "mounted SQL table placement and name evolution follows captured search path through cold recovery",
            "SQL catalog name DDL pins first search path owner without fetching schema or replaying admission",
            "SQL catalog captured name mutations retain exact owners across forwarding",
            "distributed txn SQL search paths retain local committed savepoint and recovery state",
            "SQL durable search paths encode compact names own decoded bytes and reject invalid state",
            "SQL catalog DDL authorizes before lookup and handles atomic conditional outcomes",
            "SQL statement read admission calls native capture once without write authority",
            "SQL statement read admission distinguishes availability from corruption and unknown outcomes",
            "SQL implicit lock cleanup",
            "native metadata job state projections",
            "SQL drop retirement",
            "relational row query primary digest transport preserves snapshot proof and rejects missing or invalid headers",
            "httpx SQL policy observation rejects public capabilities even in legacy internal mode",
            "FK historical reference coverage",
            "mounted SQL constrained table drops",
            "mounted SQL CASCADE retirement",

            "distributed txn SQL characteristics survive faults reopen and savepoint rollback",
            "distributed txn SQL recovery decodes into the registry allocator without adopting store memory",
            "distributed txn SQL retained cut survives candidates and savepoints but never durable recovery",
            "SQL retained snapshots retire outside registry locks and close exactly once",
            "SQL retained snapshot certification preserves capture fences and accepts completed history",
            "distributed txn terminal constraint abort survives durable reopen and failed persistence",
            "distributed txn session timing observations preserve borrowed staged row ownership",
            "SQL session observations retry only pure active reads without mutation outcomes",
            "mounted SQL deferred uniqueness permits repaired transient conflicts with isolated observers and restart",
            "mounted SQL original FK schema lifecycles preserve parent references and cold owners",
            "mounted SQL original NOT VALID FK preserves orphan coverage future enforcement and cold owners",
            "mounted SQL original USING conversions transform historical rows preserve future writes and recover cold owners",
            "mounted SQL original column rename preserves dependencies literals and cold postimages",
            "SQL parity timestamp comparison preserves nanoseconds and timezone offsets rather than textual spelling",
            "SQL rewrite response retains admitted and uncertain restore handles",
            "mounted SQL original row policies publish default denial compose filters and recover owner enforcement",
            "system catalog active policy edits atomically enqueue immutable generations and reject forged owner cuts",
            "mounted SQL original indexed mutations publish UUID owners and preserve predicate membership across restart",
            "mounted SQL original named arbiters distinguish constraints from indexes and retain cold enforcement",
            "SQL catalog lifecycle retries only explicit definite DDL nonadmission",
            "DDL relation lookup respects implicit and explicit temporary namespace order",
            "SQL sequence intent cannot fall back to physical resource creation before activation",
            "SQL sequence intent producer",
            "mounted SQL original sequence declarations preserve allocated counters ownership and all cold rows",
            "mounted SQL original serial and identity declarations preserve PostgreSQL writes and cold owners",
            "SQL owned sequence handoff",
            "mounted SQL original document multi table and CASCADE truncate publish atomic cohorts and recover cold rows",
            "mounted SQL sequence effects",
            "SQL sequence cache",
            "HTTP sequence sessions",
            "SQL sequence allocator",
            "SQL sequence durable",
            "SQL catalog recovery",
            "mounted SQL original transaction controls preserve independent visibility savepoints and cold postimages",
            "mounted SQL original unique indexes enforce exact postimages across owner restart",
            "SQL catalog regular UNIQUE admits an owned private build",
            "mounted SQL original native full-text indexes share API lifecycle across cold restart",
            "mounted SQL original GIN indexes",
            "mounted SQL original views preserve identity dependencies and postimages across owner restart",
            "mounted SQL original document views preserve real paths typed arrays and lateral reads across owner restart",
            "mounted SQL original exact text predicates preserve residuals lateral reads and cold owners",
            "mounted SQL original document aliases preserve physical JSON authorization and cold mutations",
            "mounted SQL original document producers preserve generated domains row filters and cold postimages",
            "mounted SQL original document array views preserve typed expansion and empty aggregates across owner restart",
            "mounted SQL original document MERGE retains native session fences postimages and cold versions",
            "mounted SQL original document identities enforce create only conflicts returning versions and cold postimages",
            "mounted SQL document revision contract retains reserved and committed versions across cold recovery",
            "mounted SQL original self source document identity preserves empty returning duplicate refusal and cold rows",
            "mounted SQL original document integrity rejects invalid images and assignment indirection across cold owners",
            "SQL assignment target domains",
            "mounted SQL original source mutations preserve constrained postimages errors defaults and cold identities",
            "mounted SQL original writable CTE preserves PostgreSQL rollback and cold identities",
            "mounted SQL writable CTE PostgreSQL cohort preserves typed effects and cold owners",
            "mounted SQL original prepared CTE sources preserve deferral exact protocol results and cold identities",
            "mounted SQL original table comment preserves schema rows privileges and all cold owners",
            "mounted SQL original resource comments preserve identities authorization and cold owners",
            "mounted SQL original calendar intervals preserve typed results and cold rows",
            "mounted SQL original temporal bins and transaction dates preserve typed writes and cold postimages",
            "mounted SQL original UUID mutation domains",
            "mounted SQL original binary cursor preserves PostgreSQL scroll hold formats and cold owners",
            "mounted SQL original COPY input preserves PostgreSQL atomic batches constraints and cold owners",
            "mounted SQL original server COPY",
            "mounted SQL scope retirement capture",
            "mounted SQL document view guards",
            "mounted SQL original CLUSTER",
            "mounted SQL partition declaration",
            "SQL partition parent routing",
            "partition family composition",
            "partition family expansion",
            "mounted SQL original required-index document view",
            "mounted SQL original canonical MATCH",
            "mounted SQL graph joined hits",
            "retained graph",
            "SQL policy publication",
            "SQL relation lifetime",
            "volatile source failed close retains its owner and bounds foreground and drain retries",
            "SQL scope retirement schema",
            "trigger native preparation fences user authority owner body preimages and no-refire ordered replay",
            "trigger native v3 wire owns receipt program and proof and forbids public or downgraded admission",
            "trigger native integrity-only FK participants retain no row receipts and uncaptured effects fail closed",
            "trigger native TRUNCATE metadata transport binds empty generation cohort custody and unknown admission",
            "SQL trigger demanded division retains its native client error and PostgreSQL diagnostic",
            "SQL trigger adoption retains JSON null markers after producer page reuse",
            "SQL native graph",
            "SQL scope retirement population",
            "sequence catalog HTTP grants bind exact bodies",
            "system catalog binds foreign keys once and authorizes cascades by current logical names",
            "SQL pgwire retained mutation preparation",
            "mounted SQL temporal originals and mutation assignments preserve diagnostics precise kinds and cold postimages",
            "mounted SQL temporal view domains survive nested replacement and cold owners",
            "mounted SQL original routine declarations preserve typed calls overloads mutations receipts and cold owners",
            "mounted SQL original planner SUPPORT rejects absent internal signatures without publication across cold owners",
            "SQL planner SUPPORT",
            "mounted SQL original trigger-function definitions preserve authenticated durable lifecycle and context guards",
            "SQL prepared routine manifests",
            "mounted SQL original procedures preserve demanded calls notices errors and cold ownership",
            "pgwire procedure notices",
            "mounted SQL original operators preserve typed overloads stable function identities and cold dependency retirement",
            "mounted SQL original database casts preserve conversion contexts prepared witnesses and cold dependency retirement",
            "mounted SQL named enum catalog publication preserves ordered symbols scoped names and cold outcomes",
            "mounted SQL named enum schema binding prepares public typed writes and retains cold projections",
            "SQL named enum schema ingress authorizes one catalog cut and preserves ordinary escaped schemas",
            "SQL named type completion",
            "mounted SQL domain catalog",
            "mounted SQL domain rows",
            "SQL domain session handoffs",
            "SQL domain distributed prepare",
            "mounted SQL original aggregates preserve typed transitions bounded states and cold dependency retirement",
            "mounted SQL ordinary aggregates preserve PostgreSQL ordering distinct filters and cold rows",
            "mounted SQL EXPLAIN original reads and options preserve full execution RLS and cold owners",
            "mounted SQL original document identity assignment rejects before commit and preserves cold versions",
            "SQL view catalog",
            "SQL view filters",
            "mounted SQL range values preserve native bytes typed results and cold owners",
            "mounted SQL original temporal keys enforce intervals and retain all cold owners",
            "mounted SQL original temporal conflict upsert preserves typed rejection and cold rows",
            "api http client temporal probes use bounded bodies and preserve constraint rejection",
            "httpx temporal probes require service authority unambiguous controls and bounded bodies",
            "SQL mutation classification preserves wrapped definite conflicts and constraints",
            "mounted SQL original column comment preserves stable identities rows privileges and cold owners",
            "mounted SQL original index and constraint comments preserve schemas rows authorization and cold object identities",
            "transaction read preflight preserves physical unique absence without relabeling optimistic conflicts",
            "transaction commit version retains nanoseconds and rejects overflow",
            "SQL session overlay staged versions retain original fences through projection and cursor release",
            "mounted SQL original expression indexes build maintain partial keys and recover owners",
            "mounted SQL original partial column indexes maintain NULL covering and conditional contracts across restart",
            "SQL concurrent index",
            "relational index status requires complete",
            "relational index status batches",
            "mounted SQL original nonunique expression indexes preserve keys mutations and cold owners",
            "retained read page validates tagged cell extensions before serialization",
            "mounted SQL unsupported atomic index owner preserves definite nonadmission across restart",
            "SQL schema cache",
            "system catalog index prepare unsupported owner returns after one request",
            "relational index publication unsupported owner has definite transport identity",
            "mounted SQL regular unique index build failure is atomic",
            "mounted SQL original secondary index drop retires enforcement and permits name reuse across restart",
            "mounted SQL original concurrent index drop retires enforcement and permits name reuse across restart",
            "mounted SQL original column defaults preserve old rows and recover future mutation semantics",
            "schema publication acknowledgement accepts only exact deterministic finalization",
            "SQL catalog ALTER submits native schema CAS without client generations",
            "table definition stamp distinguishes rejection from post-admission ambiguity",
            "SQL unknown mutation keeps native reconciliation receipt without allocation",
            "SQL default lifecycle retries only definite read admission",
            "mounted SQL ICU collation catalog originals",
            "mounted SQL disconnected subscription original",
            "mounted SQL publication originals",
            "mounted SQL original generated and casted tables own creation enforcement and restart",
            "mounted SQL original combined table contract preserves defaults constraints arrays UUID evolution and cold ownership",
            "raft batch round trips",
            "raft protocol barrier",
            "relation publication fence",
            "relation reconciliation worker",
            "system catalog restore reconciliation authenticates source phases and canonical physical aliases",
            "system catalog relation namespace transaction occupancy restore authenticates typed memberships across native fault paths",
            "system catalog relation namespace transaction standby independently adopts publications resumes after restart and rejects forged effects",
        })),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        // The SQL/WASM Debug owner peaked at 22,713,909,248 bytes locally.
        // Reserve at least 25% headroom for macOS Debug compilation;
        // release/Linux bounds retain their independently measured profiles.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 27 else 12) else 7) * 1024 * 1024 * 1024,
    });
    const notification_journal_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{ "SQL notification journal", "SQL notifications share", "SQL notifications fence", "SQL notifications maintenance" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const notification_journal_run = addFilteredTestRunArtifact(b, notification_journal_tests);
    notification_journal_run.addArg("--require-no-skips");
    b.step("antfly-sql-notification-journal-test", "Qualify notification reservation visibility pagination and bounded recovery").dependOn(&notification_journal_run.step);
    @import("../../../build_support/antfly/test_support.zig").addTestCheckStep(b, sql_owner_lifecycle_tests, "antfly-api-sql-owner-check", "Type-check the owning SQL lifecycle tests without emitting their binary");

    const graph_preparation_contract = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "graph preparation raw writes resolve released catalog bindings", "graph preparation service observes retained decisions before new readiness and never replays an ambiguous proposal", "catalog graph preparation vote requires native capability without an admin snapshot fallback", "graph preparation private projection selectors fail closed against strict older owner readers", "graph preparation calls separate readonly vote authority from independent admission submission", "graph preparation vote preserves", "SQL native graph", "retained graph" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_preparation_contract_run = addFilteredTestRunArtifact(b, graph_preparation_contract);
    graph_preparation_contract_run.addArg("--require-no-skips");
    const graph_vote_inventory = b.addRunArtifact(graph_preparation_contract);
    graph_vote_inventory.addArg("--list-tests");
    const graph_vote_audit = b.addSystemCommand(&.{"python3"});
    graph_vote_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    graph_vote_audit.addArgs(&.{ "--filter", "graph preparation vote preserves ordinary atomic graph batches while new prepared effects fail closed without a witness", "--inventory" });
    graph_vote_audit.addFileArg2(graph_vote_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    graph_preparation_contract_run.step.dependOn(&graph_vote_audit.step);
    b.step("antfly-api-graph-preparation-contract-test", "Qualify shared graph transaction and trigger contracts").dependOn(&graph_preparation_contract_run.step);

    const implicit_abort_tests = b.addTest(.{
        .root_module = options.api_http_runtime_test_mod,
        .filters = &.{ "SQL implicit abort rejoins exact owned terminal abort", "SQL native lock enrollment rejoins", "SQL native lock cleanup rejoins only the exact canonically retired enrollment", "SQL persisted assignment validation contextualizes unknown range and UUID defaults", "SQL implicit lock cleanup preserves uncertain receipts", "SQL implicit lock cleanup population read completion excludes demanded and retained transaction effects", "SQL command producer native population read cancellation retains the parent command through cold and lost replies", "SQL native lock observation retains captured group", "SQL native lock lookup transports captured route", "SQL relation lifetime private lock read dispatch rejects mixed row selectors and route substitution" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const implicit_abort_run = addFilteredTestRunArtifact(b, implicit_abort_tests);
    implicit_abort_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-implicit-abort-test", "Verify owned terminal abort reconciliation preserves uncertain and committed decisions").dependOn(&implicit_abort_run.step);

    // Both exact gates audit the same linked inventory before execution.
    const public_native_inventory = b.addRunArtifact(sql_owner_lifecycle_tests);
    public_native_inventory.addArg("--list-tests");
    const public_native_inventory_file = public_native_inventory.captureStdErr(.{});
    const public_graph_audit = b.addSystemCommand(&.{"python3"});
    public_graph_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (graph_trigger_public_filters) |required| public_graph_audit.addArgs(&.{ "--filter", required });
    public_graph_audit.addArg("--inventory");
    public_graph_audit.addFileArg2(public_native_inventory_file, .{ .make_absolute = true });
    const native_pk_audit = b.addSystemCommand(&.{"python3"});
    native_pk_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (native_explicit_pk_filters) |required| native_pk_audit.addArgs(&.{ "--filter", required });
    native_pk_audit.addArg("--inventory");
    native_pk_audit.addFileArg2(public_native_inventory_file, .{ .make_absolute = true });
    const native_explicit_pk_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, native_explicit_pk_filters);
    native_explicit_pk_run.addArg("--require-no-skips");
    native_explicit_pk_run.step.dependOn(&native_pk_audit.step);
    b.step("antfly-api-sql-native-explicit-pk-test", "Verify explicit native PK staging, rollback, commit and cold ownership").dependOn(&native_explicit_pk_run.step);

    const graph_legacy_public = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{"mounted ordinary single owner graph transforms remain available without trigger state or preparation grants across cold restart"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_legacy_public_run = addFilteredTestRunArtifact(b, graph_legacy_public);
    graph_legacy_public_run.addArg("--require-no-skips");
    b.step("antfly-api-graph-legacy-public-test", "Qualify shared graph transaction and trigger contracts").dependOn(&graph_legacy_public_run.step);

    const graph_trigger_public_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, graph_trigger_public_filters);
    graph_trigger_public_run.addArg("--require-no-skips");
    graph_trigger_public_run.step.dependOn(&public_graph_audit.step);
    b.step("antfly-api-trigger-graph-public-test", "Qualify shared graph transaction and trigger contracts").dependOn(&graph_trigger_public_run.step);
    const trigger_originals_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted PostgreSQL original trigger attachment replacement and retirement preserve default statement semantics across native cold restart", "mounted PostgreSQL original ordinary trigger supersessions preserve events predicates arguments and cold activation" });
    trigger_originals_run.addArg("--require-no-skips");
    trigger_originals_run.step.dependOn(&public_graph_audit.step);
    b.step("antfly-api-sql-trigger-originals-test", "Verify original trigger creation, replacement, retirement and cold statement semantics").dependOn(&trigger_originals_run.step);

    const extension_originals_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, extension_original_filters);
    extension_originals_run.addArg("--require-no-skips");
    const extension_originals_audit = b.addSystemCommand(&.{"python3"});
    extension_originals_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (extension_original_filters) |required| extension_originals_audit.addArgs(&.{ "--filter", required });
    extension_originals_audit.addArg("--inventory");
    extension_originals_audit.addFileArg2(public_native_inventory_file, .{ .make_absolute = true });
    extension_originals_run.step.dependOn(&extension_originals_audit.step);
    b.step("antfly-api-sql-extension-originals-test", "Verify configured WASM extension lifecycle originals and native atomic outcomes").dependOn(&extension_originals_run.step);

    const sql_notification_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original notifications", "pgwire notifications" });
    sql_notification_run.addArg("--require-no-skips");
    const notification_inventory = b.addRunArtifact(sql_owner_lifecycle_tests);
    notification_inventory.addArg("--list-tests");
    const notification_audit = b.addSystemCommand(&.{"python3"});
    notification_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    notification_audit.addArgs(&.{ "--filter", "mounted SQL original notifications preserve transactional registration ordered delivery savepoints replay and cold recovery", "--inventory" });
    notification_audit.addFileArg2(notification_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_notification_run.step.dependOn(&notification_audit.step);
    b.step("antfly-api-sql-notifications-test", "Qualify notification originals through authenticated connections and cold native owners").dependOn(&sql_notification_run.step);
    const sql_join_read_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original joins"});
    sql_join_read_run.addArg("--require-no-skips");
    const sql_join_inventory = b.addRunArtifact(sql_owner_lifecycle_tests);
    sql_join_inventory.addArg("--list-tests");
    const sql_join_audit = b.addSystemCommand(&.{"python3"});
    sql_join_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    sql_join_audit.addArgs(&.{ "--filter", "mounted SQL original joins preserve catalog cuts policies null padding and peer pagination across restart", "--inventory" });
    sql_join_audit.addFileArg2(sql_join_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_join_read_run.step.dependOn(&sql_join_audit.step);
    b.step("antfly-api-sql-join-read-test", "Qualify original joins through native catalog cuts, policy filters and cold owners").dependOn(&sql_join_read_run.step);
    const sql_locking_tests = b.addTest(.{
        .name = "api-sql-locking-tests",
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "mounted SQL original advisory locks", "mounted SQL original table and row locks", "mounted SQL native sync controls", "mounted SQL original prepared transactions", "pgwire transaction preparation", "SQL statement read admission distinguishes availability from corruption and unknown outcomes", "SQL implicit lock cleanup" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 21 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_locking_run = addFilteredTestRunArtifact(b, sql_locking_tests);
    sql_locking_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-locking-test", "Verify public SQL locking contention and native session/transaction lifetimes").dependOn(&sql_locking_run.step);
    const sql_sync_control_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "mounted SQL native sync controls", "pgwire native sync controls" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 21 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_sync_control_run = addFilteredTestRunArtifact(b, sql_sync_control_tests);
    sql_sync_control_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sync-control-test", "Verify native SQL sync settings through public lifetimes and durable multi-owner commits").dependOn(&sql_sync_control_run.step);
    const sql_prepared_transaction_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "mounted SQL original prepared transactions", "pgwire transaction preparation" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 21 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_prepared_transaction_run = addFilteredTestRunArtifact(b, sql_prepared_transaction_tests);
    sql_prepared_transaction_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-prepared-transaction-test", "Verify SQL GID preparation resolution and complete cold multi-owner recovery")
        .dependOn(&sql_prepared_transaction_run.step);
    const sql_domain_rows_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL domain rows"});
    sql_domain_rows_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-domain-row-test", "Verify original domain declarations through typed SQL writes queries and cold owners").dependOn(&sql_domain_rows_run.step);
    const sql_domain_handoff_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "SQL domain session handoffs", "SQL domain distributed prepare" });
    sql_domain_handoff_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-domain-handoff-test", "Verify private domain preparation across session recovery and distributed prepare").dependOn(&sql_domain_handoff_run.step);
    const sql_enum_catalog_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL named enum catalog publication preserves ordered symbols scoped names and cold outcomes", "mounted SQL named enum schema binding prepares public typed writes and retains cold projections", "SQL named enum schema ingress authorizes one catalog cut and preserves ordinary escaped schemas", "SQL named type completion", "mounted SQL domain catalog" });
    sql_enum_catalog_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-enum-catalog-test", "Verify enum catalog scope, original DDL and cold outcome transport").dependOn(&sql_enum_catalog_run.step);
    const sql_cast_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original database casts preserve conversion contexts prepared witnesses and cold dependency retirement"});
    sql_cast_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-cast-test", "Run native database cast execution, prepared witnesses and cold retirement").dependOn(&sql_cast_run.step);
    const sql_aggregate_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original aggregates preserve typed transitions bounded states and cold dependency retirement"});
    sql_aggregate_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-aggregate-test", "Run native aggregate state execution, finalization and cold dependency retirement").dependOn(&sql_aggregate_run.step);
    const sql_operator_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original operators preserve typed overloads stable function identities and cold dependency retirement"});
    sql_operator_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-operator-test", "Run native operator identity, typed execution and cold dependency retirement").dependOn(&sql_operator_run.step);
    const sql_procedure_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original procedures preserve demanded calls notices errors and cold ownership", "pgwire procedure notices" });
    sql_procedure_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-procedure-test", "Run original procedures, lazy SQL steps, notices and cold catalog ownership").dependOn(&sql_procedure_run.step);
    const source_mutation_domain_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original UUID mutation domains"});
    source_mutation_domain_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-source-mutation-domain-test", "Verify original UUID mutation domains, exact PostgreSQL diagnostics and cold native state").dependOn(&source_mutation_domain_run.step);
    const sql_trigger_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original trigger-function definitions preserve authenticated durable lifecycle and context guards"});
    sql_trigger_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-trigger-test", "Verify original trigger-function catalog lifecycle and cold context boundaries").dependOn(&sql_trigger_run.step);
    const sql_routine_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original routine declarations preserve typed calls overloads mutations receipts and cold owners", "mounted SQL original planner SUPPORT rejects absent internal signatures without publication across cold owners", "SQL planner SUPPORT", "SQL prepared routine manifests" });
    sql_routine_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-routine-test", "Run original callable DDL, typed calls, overloads and cold native recovery").dependOn(&sql_routine_run.step);
    const sql_authorization_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original authorization preserves PostgreSQL matrices credential caps filtered mutations and cold revocation", "SQL role admission observes a lost reply once and never replays a proven rejection" });
    sql_authorization_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-authorization-test", "Run original SQL authorization through native HTTP and cold catalog recovery").dependOn(&sql_authorization_run.step);
    const sql_privileges_runtime_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "SQL privileges staged intent survives private recovery without public injection or native authority loss", "SQL privileges commit cuts fence revocation credential caps incarnations and physical identity without native grants", "SQL privileges integrity normalization preserves admitted intent and discovered native participants", "SQL privileges integrity proof caches remain bound to their admission authority", "SQL privileges legacy policy owners require a matching forward identity" });
    sql_privileges_runtime_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-privileges-runtime-test", "Verify SQL authorization staging and private recovery contracts").dependOn(&sql_privileges_runtime_run.step);
    const sql_maintenance_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original maintenance preserves all owners rows authorization and cold progress", "SQL statistics cache cannot start owner work after native read admission" });
    sql_maintenance_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-maintenance-test", "Run original SQL maintenance across native owners and restart").dependOn(&sql_maintenance_run.step);
    const sql_connection_admission_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL connection command admission"});
    sql_connection_admission_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-connection-admission-test", "Verify public SQL rejects overlapping connection commands before mutating their owners").dependOn(&sql_connection_admission_run.step);
    const role_default_filters = [_][]const u8{ "mounted SQL original role defaults retain old logins admit future defaults and recover cold connections", "HTTP role default timeout retains hard limits and includes connection lookup time" };
    const sql_role_defaults_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &role_default_filters);
    sql_role_defaults_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-role-defaults-test", "Run original role default DDL with login baselines and cold metadata/session recovery").dependOn(&sql_role_defaults_run.step);
    const sql_setting_defaults_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &(role_default_filters ++ [_][]const u8{ "mounted SQL original database defaults", "SQL database defaults read authority" }));
    sql_setting_defaults_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-setting-defaults-test", "Verify shared role and database defaults through public login, reset and cold recovery boundaries").dependOn(&sql_setting_defaults_run.step);
    const sql_primary_key_rewrite_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL ADD PRIMARY KEY publishes only validated fresh generation"});
    sql_primary_key_rewrite_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-primary-key-rewrite-test", "Run mounted SQL primary-key rewrite publication and failure cases")
        .dependOn(&sql_primary_key_rewrite_run.step);
    const sql_constraint_rename_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original constraint rename preserves validation and cold enforcement"});
    sql_constraint_rename_run.addArg("--require-no-skips");
    const timing_filter = "mounted SQL deferred uniqueness permits repaired transient conflicts with isolated observers and restart";
    const abort_filter = "distributed txn terminal constraint abort survives durable reopen and failed persistence";
    const timing_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ timing_filter, abort_filter, "distributed txn session timing observations preserve borrowed staged row ownership", "SQL session observations retry only pure active reads without mutation outcomes" });
    timing_run.addArg("--require-no-skips");
    const named_timing_filter = "mounted SQL named FK and CHECK timing preserves schema epochs";
    const tablespace_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original tablespace names preserve bound owners deletion guards and restart", "mounted SQL table placement and name evolution follows captured search path through cold recovery", "SQL catalog name DDL pins first search path owner without fetching schema or replaying admission", "SQL catalog captured name mutations retain exact owners across forwarding", "distributed txn SQL search paths retain local committed savepoint and recovery state", "SQL durable search paths encode compact names own decoded bytes and reject invalid state" });
    const drop_retirement_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "native metadata job state projections", "SQL statement read admission calls native capture once without write authority", "SQL drop retirement", "FK historical reference coverage", "mounted SQL constrained table drops", "mounted SQL CASCADE retirement", "SQL catalog DDL authorizes before lookup and handles atomic conditional outcomes", "relational row query primary digest transport preserves snapshot proof and rejects missing or invalid headers", "httpx SQL policy observation rejects public capabilities even in legacy internal mode" });
    drop_retirement_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-drop-retirement-test", "Verify durable SQL deletion through native constraint retirement and cold owners").dependOn(&drop_retirement_run.step);
    tablespace_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-tablespace-lifecycle-test", "Run original tablespace names through bound native owners and cold recovery").dependOn(&tablespace_run.step);
    const tablespace_create = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original tablespace creation shares native placement identity refusals and cold owners"});
    tablespace_create.addArg("--require-no-skips");
    b.step("antfly-api-sql-tablespace-create-test", "Qualify the original PostgreSQL tablespace creation lifecycle").dependOn(&tablespace_create.step);
    const characteristics_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{
        "mounted SQL original transaction characteristics retain snapshots and savepoint modes",
        "mounted SQL transaction cohort pins unseen tables document roots savepoints and rejects cold recapture",
        "distributed txn SQL characteristics survive faults reopen and savepoint rollback",
        "distributed txn SQL recovery decodes into the registry allocator without adopting store memory",
        "distributed txn SQL retained cut survives candidates and savepoints but never durable recovery",
        "SQL retained snapshots retire outside registry locks and close exactly once",
        "SQL retained snapshot certification preserves capture fences and accepts completed history",
    });
    const characteristics_unit_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{
        "distributed txn SQL characteristics survive faults reopen and savepoint rollback",
        "distributed txn SQL recovery decodes into the registry allocator without adopting store memory",
        "distributed txn SQL retained cut survives candidates and savepoints but never durable recovery",
        "SQL retained snapshots retire outside registry locks and close exactly once",
        "SQL retained snapshot certification preserves capture fences and accepts completed history",
    });
    characteristics_unit_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-transaction-characteristics-unit-test", "Verify durable characteristic fences, recovery allocators and safe-snapshot nonadmission").dependOn(&characteristics_unit_run.step);
    characteristics_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-transaction-characteristics-test", "Run original transaction characteristics, retained snapshots and savepoint modes").dependOn(&characteristics_run.step);
    const document_ddl_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{
        "mounted SQL original document CREATE shares native schemas writes and cold recovery",
    });
    document_ddl_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-ddl-test", "Verify original native document CREATE through SQL and cold owner recovery").dependOn(&document_ddl_run.step);
    const named_timing_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{named_timing_filter});
    named_timing_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-named-constraint-timing-test", "Run named FK/CHECK timing through schema publication")
        .dependOn(&named_timing_run.step);
    b.step("antfly-api-sql-constraint-timing-test", "Test deferred UNIQUE lifecycle")
        .dependOn(&timing_run.step);
    b.step("antfly-api-sql-constraint-rename-test", "Run original constraint rename through native publication, enforcement and restart")
        .dependOn(&sql_constraint_rename_run.step);
    const sql_schema_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original schema lifecycles preserve postimages enforcement and cold owners"});
    const sql_covering_constraint_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original covering constraints publish atomic native payloads and cold enforcement"});
    sql_covering_constraint_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-covering-constraint-test", "Run covering PRIMARY KEY and UNIQUE through native publication, payloads, enforcement and restart")
        .dependOn(&sql_covering_constraint_run.step);
    const sql_policy_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original row policies publish default denial compose filters and recover owner enforcement", "system catalog active policy edits atomically enqueue immutable generations and reject forged owner cuts" });
    sql_policy_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-policy-lifecycle-test", "Run exact policy DDL through native owner publication, write checks, mandatory filters and recovery")
        .dependOn(&sql_policy_lifecycle_run.step);
    sql_schema_lifecycle_run.addArg("--require-no-skips");
    const sql_indexed_mutation_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original indexed mutations publish UUID owners and preserve predicate membership across restart"});
    sql_indexed_mutation_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-indexed-mutation-lifecycle-test", "Run exact indexed mutations after public native UUID index-owner activation and through cold recovery")
        .dependOn(&sql_indexed_mutation_lifecycle_run.step);
    const sql_document_integrity_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original document integrity rejects invalid images and assignment indirection across cold owners", "SQL assignment target domains" });
    sql_document_integrity_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-integrity-test", "Verify original invalid document images and INSERT indirection, atomic batch rejection and cold metadata/data owners").dependOn(&sql_document_integrity_run.step);
    const sql_document_merge_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document MERGE retains native session fences postimages and cold versions"});
    sql_document_merge_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-merge-lifecycle-test", "Run document MERGE with native serializable sessions and cold owner recovery")
        .dependOn(&sql_document_merge_run.step);
    const sql_collation_catalog_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL ICU collation catalog originals"});
    b.step("antfly-api-sql-collation-catalog-test", "Verify journaled SQL collation declarations across cold restart").dependOn(&sql_collation_catalog_run.step);
    const replication_catalog_filters = &.{ "mounted SQL disconnected subscription original", "mounted SQL publication originals" };
    const sql_replication_catalog_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = replication_catalog_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_replication_catalog_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_replication_catalog_tests, replication_catalog_filters);
    sql_replication_catalog_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-replication-catalog-test", "Verify authenticated publication and disconnected subscription DDL across cold recovery").dependOn(&sql_replication_catalog_run.step);
    const connected_subscription_filters = &.{"mounted SQL connected subscription originals"};
    const connected_subscription_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = connected_subscription_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const connected_subscription_run = addFilteredTestRunArtifactWithRuntimeFilters(b, connected_subscription_tests, connected_subscription_filters);
    connected_subscription_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-connected-subscription-test", "Run the original connected subscription lifecycle against a disposable PostgreSQL publisher").dependOn(&connected_subscription_run.step);

    const sql_security_labels_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL SECURITY LABEL originals retain real provider policy identity authorization and cold labels"});
    sql_security_labels_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-security-label-test", "Verify mounted SECURITY LABEL authorization and cold identity preservation").dependOn(&sql_security_labels_run.step);
    // The broad SQL owner includes unrelated test anchors. Compile only
    // this campaign for the cross-host gate, with the same production module.
    const sql_selinux_live_tests = b.addTest(.{
        .name = "antfly-sql-selinux-test",
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{"mounted SQL SECURITY LABEL originals retain real provider policy identity authorization and cold labels"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        // The focused Linux ARM64 Debug compile measured 12.58 GB peak.
        .max_rss = if (target.result.os.tag == .linux and target.result.cpu.arch == .aarch64 and optimize == .debug)
            14 * 1024 * 1024 * 1024
        else
            sql_owner_lifecycle_tests.step.max_rss,
    });
    if (target.result.os.tag == .linux and target.result.cpu.arch == .aarch64) {
        // Keep inter-function branches relocatable so the ELF linker can
        // insert veneers for this large Debug executable.
        sql_selinux_live_tests.link_function_sections = true;
    }
    const sql_selinux_live_run = addFilteredTestRunArtifact(b, sql_selinux_live_tests);
    sql_selinux_live_run.addArg("--require-no-skips");
    sql_selinux_live_run.setEnvironmentVariable("ANTFLY_TEST_SELINUX_REQUIRED", "1");
    b.step("antfly-api-sql-selinux-live-test", "Require mounted SQL relabel authorization on an enforcing SELinux kernel").dependOn(&sql_selinux_live_run.step);
    const sql_selinux_live_install = b.addInstallArtifact(sql_selinux_live_tests, .{});
    b.step("antfly-api-sql-selinux-live-build", "Build the mounted SELinux test executable for transfer to its target host").dependOn(&sql_selinux_live_install.step);
    const sql_document_identity_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original document identities enforce create only conflicts returning versions and cold postimages", "transaction read preflight preserves physical unique absence without relabeling optimistic conflicts", "transaction commit version retains nanoseconds and rejects overflow", "SQL schema cache separates document TTL from relational prepared versions through owner release", "SQL session overlay staged versions retain original fences through projection and cursor release" });
    sql_document_identity_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-identity-lifecycle-test", "Verify create-only document identities, conflict results and native RETURNING versions across restart")
        .dependOn(&sql_document_identity_run.step);
    const sql_document_revision_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL document revision contract retains reserved and committed versions across cold recovery", "mounted SQL original self source document identity preserves empty returning duplicate refusal and cold rows", "SQL schema cache separates document TTL from relational prepared versions through owner release", "SQL session overlay staged versions retain original fences through projection and cursor release" });
    sql_document_revision_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-revision-contract-test", "Verify reserved and committed document revisions, independent self-source SQL and cold owners").dependOn(&sql_document_revision_run.step);
    const sql_source_mutation_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original source mutations preserve constrained postimages errors defaults and cold identities"});
    sql_source_mutation_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-source-mutation-lifecycle-test", "Verify original source mutations with constrained owners and complete cold postimages").dependOn(&sql_source_mutation_run.step);
    const sql_writable_cte_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original writable CTE preserves PostgreSQL rollback and cold identities"});
    sql_writable_cte_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-writable-cte-lifecycle-test", "Verify original writable CTE rollback, authenticated native sessions, unique enforcement and cold identities")
        .dependOn(&sql_writable_cte_run.step);
    const sql_writable_cte_cohort_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL writable CTE PostgreSQL cohort preserves typed effects and cold owners"});
    sql_writable_cte_cohort_run.addArg("--require-no-skips");
    const sql_writable_cte_cohort_step = b.step("antfly-api-sql-writable-cte-cohort-test", "Verify all PostgreSQL writable CTE profiles against isolated native owners and cold recovery");
    sql_writable_cte_cohort_step.dependOn(&sql_writable_cte_run.step);
    sql_writable_cte_cohort_step.dependOn(&sql_writable_cte_cohort_run.step);
    const sql_prepared_source_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original prepared CTE sources preserve deferral exact protocol results and cold identities"});
    sql_prepared_source_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-prepared-source-lifecycle-test", "Verify original PREPARE EXECUTE deferral and complete constrained source postimages through cold recovery")
        .dependOn(&sql_prepared_source_run.step);
    const sql_sequence_intent_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"SQL sequence intent cannot fall back to physical resource creation before activation"});
    sql_sequence_intent_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sequence-intent-test", "Verify parsed sequence intent cannot create an ordinary resource before authoritative activation")
        .dependOn(&sql_sequence_intent_run.step);
    const sql_sequence_admission_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"SQL sequence intent producer"});
    sql_sequence_admission_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sequence-admission-test", "Verify typed sequence admission and exact nonce outcome observation without mutation replay")
        .dependOn(&sql_sequence_admission_run.step);
    const document_truncate_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document multi table and CASCADE truncate publish atomic cohorts and recover cold rows"});
    document_truncate_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-truncate-lifecycle-test", "Verify original multi-table and CASCADE document TRUNCATE publication, authorization and cold postimages")
        .dependOn(&document_truncate_run.step);
    const sql_sequence_effects_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL sequence effects", "SQL sequence cache", "HTTP sequence sessions", "SQL sequence allocator", "SQL sequence durable" });
    sql_sequence_effects_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sequence-effects-test", "Verify PostgreSQL sequence effects, durable session values and cold cache safety")
        .dependOn(&sql_sequence_effects_run.step);
    const text_predicate_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original exact text predicates preserve residuals lateral reads and cold owners"});
    text_predicate_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-text-predicate-test", "Verify exact native text selection with PostgreSQL residual witnesses and cold document owners").dependOn(&text_predicate_run.step);
    const explain_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL EXPLAIN original reads and options preserve full execution RLS and cold owners"});
    explain_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-explain-lifecycle-test", "Verify PostgreSQL EXPLAIN execution, typed parameters, RLS and cold-owner contracts").dependOn(&explain_run.step);
    const collection_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL ordinary aggregates preserve PostgreSQL ordering distinct filters and cold rows"});
    collection_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-collection-lifecycle-test", "Verify PostgreSQL ordinary aggregates through native columns, views, row filters and cold owners")
        .dependOn(&collection_run.step);
    const view_domain_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL temporal view domains survive nested replacement and cold owners", "mounted SQL original document identity assignment rejects before commit and preserves cold versions", "SQL view catalog", "SQL view filters" });
    view_domain_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-view-domain-lifecycle-test", "Verify exact view domains and immutable envelope identity across owner recovery")
        .dependOn(&view_domain_run.step);
    const copy_input_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original COPY input preserves PostgreSQL atomic batches constraints and cold owners", "SQL pgwire retained mutation preparation", "SQL schema cache COPY validator leases" });
    copy_input_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-copy-input-lifecycle-test", "Verify atomic COPY input through authenticated native transactions and cold owners").dependOn(&copy_input_run.step);
    const trigger_native_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "trigger native preparation fences user authority owner body preimages and no-refire ordered replay", "trigger native v3 wire owns receipt program and proof and forbids public or downgraded admission", "trigger native integrity-only FK participants retain no row receipts and uncaptured effects fail closed", "trigger native TRUNCATE metadata transport binds empty generation cohort custody and unknown admission", "SQL trigger demanded division retains its native client error and PostgreSQL diagnostic", "SQL trigger adoption retains JSON null markers after producer page reuse" });
    trigger_native_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-trigger-native-contract-test", "Verify native trigger receipt and signed preparation admission without replaying logical effects").dependOn(&trigger_native_run.step);
    const lifetime_contract_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "SQL relation lifetime", "volatile source failed close retains its owner and bounds foreground and drain retries" });
    lifetime_contract_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-native-session-contract-test", "Verify captured native lifetime ownership and row-free durable session recovery").dependOn(&lifetime_contract_run.step);
    const lifetime_original_filter = "mounted SQL original native TEMP and UNLOGGED lifetimes preserve owner isolation population rollback and clean restart";
    const lifetime_original_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ lifetime_original_filter, "DDL relation lookup respects implicit and explicit temporary namespace order", "SQL catalog lifecycle retries only explicit definite DDL nonadmission", "SQL catalog ordinary connectionless generated constraints use native namespace name admission", "SQL relation lifetime native fast paths retain owner authority by declining both Raft and local shortcuts", "SQL relation lifetime published native restore control authenticates current CABI image while normal reads remain fenced", "metadata runtime retries authority loss from control rounds", "SQL snapshot cohort owner requires body bound authority and keeps ordinary wire unchanged for SQL relation lifetime", "SQL relation lifetime maintenance captures exact native image route and refuses descriptor substitution", "SQL relation lifetime routed maintenance bounds HTTP timeout by inherited native deadline", "API kernel ABI rejects mismatched context and function-table prefixes", "SQL relation lifetime public participants bind native catalog descriptors before owner signing", "SQL command producer native ingress discovers one database enrolls exact owners and never reissues a body", "SQL relation lifetime background pending controls rejoin only the current live TEMP owner", "SQL command producer native shutdown drains only current issuer and retains unknown custody across cold reopen", "API kernel SQL shutdown validates deadline authority before handle access and forwards the exact lifecycle", "API kernel combined privacy profile rejects34 and mismatched types before borrowed inputs", "SQL shutdown joins main pgwire ingress before source retirement and backend teardown", "SQL relation lifetime scoped cleanup drives only an admitted exact child and rejects substituted custody before owner effects", "SQL relation lifetime standalone cleanup keeps metadata leadership and exact retained TEMP ancestor authority", "SQL relation lifetime retirement capture rejects stale reserved heads before manifest selection", "SQL relation lifetime retirement capture binds bounded catalog bytes descriptor namespace and exact request", "SQL relation lifetime reserved native planner captures once without generic reads or live connection owner", "SQL relation lifetime retirement capture metadata cache releases many owner catalogs with an arena caller", "SQL relation lifetime retirement delivery preserves the exact captured native owner and range without fresh Raft lookup", "SQL relation lifetime captured retirement delivery selects exact native store without Raft rediscovery", "SQL relation lifetime table retirement preparation requires exact private authority before owner capture", "httpx private schema preparation retirement alternative binds service authority scope and budget", "table retirement preparation transport reuses strict private schema route without replay", "SQL relation lifetime native atomic mutation preserves checked intent without a first participant decision", "SQL relation lifetime unconstrained readiness requires actual initialized image and accepts current schema evolution", "SQL relation lifetime remote status reads sign exact captured body and reject foreign owner or generation" });
    lifetime_original_run.addArg("--require-no-skips");
    const lifetime_original_inventory = b.addRunArtifact(sql_owner_lifecycle_tests);
    lifetime_original_inventory.addArg("--list-tests");
    const lifetime_original_audit = b.addSystemCommand(&.{"python3"});
    lifetime_original_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    lifetime_original_audit.addArgs(&.{ "--filter", lifetime_original_filter, "--filter", "DDL relation lookup respects implicit and explicit temporary namespace order", "--filter", "SQL catalog lifecycle retries only explicit definite DDL nonadmission", "--filter", "SQL catalog ordinary connectionless generated constraints use native namespace name admission", "--filter", "SQL relation lifetime native fast paths retain owner authority by declining both Raft and local shortcuts", "--filter", "SQL relation lifetime published native restore control authenticates current CABI image while normal reads remain fenced", "--filter", "metadata runtime retries authority loss from control rounds", "--filter", "SQL snapshot cohort owner requires body bound authority and keeps ordinary wire unchanged for SQL relation lifetime", "--filter", "SQL relation lifetime maintenance captures exact native image route and refuses descriptor substitution", "--filter", "SQL relation lifetime routed maintenance bounds HTTP timeout by inherited native deadline", "--filter", "API kernel ABI rejects mismatched context and function-table prefixes", "--filter", "SQL relation lifetime public participants bind native catalog descriptors before owner signing", "--filter", "SQL command producer native ingress discovers one database enrolls exact owners and never reissues a body", "--filter", "SQL relation lifetime background pending controls rejoin only the current live TEMP owner", "--filter", "SQL command producer native shutdown drains only current issuer and retains unknown custody across cold reopen", "--filter", "API kernel SQL shutdown validates deadline authority before handle access and forwards the exact lifecycle", "--filter", "API kernel combined privacy profile rejects34 and mismatched types before borrowed inputs", "--filter", "SQL shutdown joins main pgwire ingress before source retirement and backend teardown", "--filter", "SQL relation lifetime scoped cleanup drives only an admitted exact child and rejects substituted custody before owner effects", "--filter", "SQL relation lifetime standalone cleanup keeps metadata leadership and exact retained TEMP ancestor authority", "--filter", "SQL relation lifetime retirement capture rejects stale reserved heads before manifest selection", "--filter", "SQL relation lifetime retirement capture binds bounded catalog bytes descriptor namespace and exact request", "--filter", "SQL relation lifetime reserved native planner captures once without generic reads or live connection owner", "--filter", "SQL relation lifetime retirement capture metadata cache releases many owner catalogs with an arena caller", "--filter", "SQL relation lifetime retirement delivery preserves the exact captured native owner and range without fresh Raft lookup", "--filter", "SQL relation lifetime captured retirement delivery selects exact native store without Raft rediscovery", "--filter", "SQL relation lifetime table retirement preparation requires exact private authority before owner capture", "--filter", "httpx private schema preparation retirement alternative binds service authority scope and budget", "--filter", "table retirement preparation transport reuses strict private schema route without replay", "--filter", "SQL relation lifetime native atomic mutation preserves checked intent without a first participant decision", "--filter", "SQL relation lifetime unconstrained readiness requires actual initialized image and accepts current schema evolution", "--filter", "SQL relation lifetime remote status reads sign exact captured body and reject foreign owner or generation", "--inventory" });
    lifetime_original_audit.addFileArg2(lifetime_original_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    lifetime_original_run.step.dependOn(&lifetime_original_audit.step);
    b.step("antfly-api-sql-native-lifetime-test", "Qualify original TEMP and UNLOGGED SQL through authenticated native owners and clean recovery").dependOn(&lifetime_original_run.step);
    const preparation_authority_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, preparation_authority_filters);
    preparation_authority_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-preparation-authority-test", "Verify private SQL authority persistence, native admission and isolation from public and transport authentication").dependOn(&preparation_authority_run.step);
    b.step("antfly-api-sql-trigger-restore-compile", "Type-check mounted trigger and cross-realm restore campaigns before runtime activation").dependOn(&sql_owner_lifecycle_tests.step);
    const mounted_trigger_restore_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, mounted_trigger_restore_filters);
    mounted_trigger_restore_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-trigger-restore-mounted-test", "Run cross-realm trigger restore through native owners and cold restart").dependOn(&mounted_trigger_restore_run.step);
    const trigger_restore_contract_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, trigger_restore_contract_filters);
    trigger_restore_contract_run.addArg("--require-no-skips");
    const trigger_restore_embedded_filters: []const []const u8 = &.{ "SQL trigger staged restore", "SQL trigger restore source directory" };
    const trigger_restore_embedded_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/sql_trigger_restore_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureEmbedded(b, trigger_restore_embedded_mod, true);
    const trigger_restore_embedded_tests = b.addTest(.{
        .root_module = trigger_restore_embedded_mod,
        .filters = trigger_restore_embedded_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const trigger_restore_embedded_run = addFilteredTestRunArtifactWithRuntimeFilters(b, trigger_restore_embedded_tests, trigger_restore_embedded_filters);
    trigger_restore_embedded_run.addArg("--require-no-skips");
    const trigger_restore_contract_step = b.step("antfly-api-sql-trigger-restore-contract-test", "Verify typed routine mapping, native handoff, immutable actor and transactional callable leases");
    trigger_restore_contract_step.dependOn(&trigger_restore_contract_run.step);
    trigger_restore_contract_step.dependOn(&trigger_restore_embedded_run.step);
    const case_cohort_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL document view guards", "mounted SQL original required-index document view", "mounted SQL original canonical MATCH", "mounted SQL graph joined hits", "SQL native graph", "retained graph", "SQL policy publication", "SQL relation lifetime" });
    case_cohort_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-case-cohort-test", "Verify original graph and document view case cohorts across native owners").dependOn(&case_cohort_run.step);
    const partition_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL partition declaration", "SQL partition parent routing", "partition family composition", "partition family expansion" });
    partition_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-partition-test", "Verify native SQL partition declaration and admission").dependOn(&partition_run.step);
    const cluster_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original CLUSTER"});
    cluster_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-cluster-test", "Verify PostgreSQL CLUSTER through mounted physical owners and cold restart").dependOn(&cluster_run.step);
    const required_view_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original required-index document view"});
    required_view_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-required-index-view-test", "Verify typed document view reads, exact index ownership and cold recovery").dependOn(&required_view_run.step);
    const schema_retirement_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL scope retirement capture completes original schema CASCADE", "SQL scope retirement schema" });
    schema_retirement_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-schema-retirement-test", "Verify original schema CASCADE across mixed storage owners and cold receipt recovery").dependOn(&schema_retirement_run.step);
    const database_retirement_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL scope retirement capture completes original database DROP"});
    database_retirement_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-database-retirement-test", "Verify original populated database DROP and FORCE across native custody and cold owners").dependOn(&database_retirement_run.step);
    const scope_retirement_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL scope retirement capture", "SQL scope retirement population", "sequence catalog HTTP grants bind exact bodies", "system catalog binds foreign keys once and authorizes cascades by current logical names" });
    scope_retirement_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-scope-retirement-test", "Verify ancestor retirement capture across the native metadata and storage owner boundary").dependOn(&scope_retirement_run.step);
    const server_copy_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original server COPY"});
    server_copy_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-server-copy-test", "Qualify original server COPY file/program execution and native atomic completion").dependOn(&server_copy_run.step);
    const copy_locking_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original server COPY", "mounted SQL original COPY input preserves PostgreSQL atomic batches constraints and cold owners", "SQL pgwire retained mutation preparation", "SQL schema cache COPY validator leases", "mounted SQL original advisory locks", "mounted SQL original table and row locks", "mounted SQL native sync controls", "mounted SQL original prepared transactions", "pgwire transaction preparation" });
    copy_locking_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-copy-locking-test", "Verify COPY and locking regression cohorts with one native owner artifact").dependOn(&copy_locking_run.step);

    const cursor_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original binary cursor preserves PostgreSQL scroll hold formats and cold owners"});
    cursor_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-cursor-lifecycle-test", "Verify PostgreSQL cursor formats and lifetimes through authenticated cold native owners")
        .dependOn(&cursor_lifecycle_run.step);
    const temporal_domain_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL temporal originals and mutation assignments preserve diagnostics precise kinds and cold postimages"});
    temporal_domain_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-temporal-domain-lifecycle-test", "Verify original temporal source domains and complete native cold mutation postimages")
        .dependOn(&temporal_domain_run.step);
    const temporal_bin_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original temporal bins and transaction dates preserve typed writes and cold postimages"});
    temporal_bin_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-temporal-bin-lifecycle-test", "Verify typed bins and transaction dates across native mutation commits and cold owners")
        .dependOn(&temporal_bin_run.step);
    const document_generated_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document producers preserve generated domains row filters and cold postimages"});
    document_generated_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-generated-lifecycle-test", "Verify document producers and cold generated-column admission through native owners")
        .dependOn(&document_generated_run.step);
    const document_alias_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document aliases preserve physical JSON authorization and cold mutations"});
    document_alias_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-alias-lifecycle-test", "Verify schema-bound document aliases through native mutations and cold owners")
        .dependOn(&document_alias_run.step);
    const sql_identity_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original serial and identity declarations preserve PostgreSQL writes and cold owners", "SQL owned sequence handoff" });
    sql_identity_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-identity-lifecycle-test", "Verify original serial and identity declarations through PostgreSQL lifecycles and native cold owners")
        .dependOn(&sql_identity_lifecycle_run.step);
    const sql_sequence_retirement_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "mounted SQL sequence CASCADE", "schema validation publication sequence snapshot private projection" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 21 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_sequence_retirement_run = addFilteredTestRunArtifact(b, sql_sequence_retirement_tests);
    sql_sequence_retirement_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sequence-retirement-test", "Verify multi-table sequence retirement, cold owner publication and exact catalog outcomes").dependOn(&sql_sequence_retirement_run.step);
    const sql_sequence_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original sequence declarations preserve allocated counters ownership and all cold rows"});
    sql_sequence_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-sequence-lifecycle-test", "Verify original sequence DDL with allocated native counters, PostgreSQL postimages and independent cold owners")
        .dependOn(&sql_sequence_lifecycle_run.step);
    const sql_catalog_recovery_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"SQL catalog recovery"});
    sql_catalog_recovery_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-catalog-recovery-test", "Verify body-bound read-only catalog outcome recovery with current authorization and bounded tokens")
        .dependOn(&sql_catalog_recovery_run.step);
    const sql_table_comment_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original table comment preserves schema rows privileges and all cold owners"});
    sql_table_comment_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-table-comment-lifecycle-test", "Verify existing table-description metadata with stable schemas, primary rows and complete cold recovery")
        .dependOn(&sql_table_comment_run.step);
    const sql_range_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL range values preserve native bytes typed results and cold owners", "retained read page validates tagged cell extensions before serialization" });
    sql_range_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-range-lifecycle-test", "Verify typed range storage, queries and cold catalog/session/data owners")
        .dependOn(&sql_range_run.step);
    const sql_temporal_key_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original temporal keys enforce intervals and retain all cold owners", "mounted SQL original temporal conflict upsert preserves typed rejection and cold rows", "api http client temporal probes use bounded bodies and preserve constraint rejection", "httpx temporal probes require service authority unambiguous controls and bounded bodies", "SQL mutation classification preserves wrapped definite conflicts and constraints" });
    sql_temporal_key_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-temporal-key-lifecycle-test", "Verify original temporal keys through routed integrity commits and complete cold owner recovery")
        .dependOn(&sql_temporal_key_run.step);
    const sql_temporal_arithmetic_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original calendar intervals preserve typed results and cold rows", "SQL parity timestamp comparison preserves nanoseconds and timezone offsets rather than textual spelling" });
    sql_temporal_arithmetic_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-temporal-arithmetic-test", "Verify original calendar interval queries and unchanged rows through cold native owners")
        .dependOn(&sql_temporal_arithmetic_run.step);
    const sql_resource_comment_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original resource comments preserve identities authorization and cold owners"});
    sql_resource_comment_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-resource-comment-lifecycle-test", "Verify original schema/database COMMENT through PostgreSQL witnesses and cold catalog owners")
        .dependOn(&sql_resource_comment_run.step);
    const sql_object_comment_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original index and constraint comments preserve schemas rows authorization and cold object identities", "mounted SQL object comment renames preserve CHECK UNIQUE backing index and FK identities through cold publication" });
    sql_object_comment_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-object-comment-lifecycle-test", "Verify original index/constraint comments through guarded metadata transactions and independent cold owners").dependOn(&sql_object_comment_run.step);
    const sql_column_comment_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original column comment preserves stable identities rows privileges and cold owners"});
    sql_column_comment_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-column-comment-lifecycle-test", "Verify original column COMMENT, stable identities, unchanged rows and cold metadata recovery")
        .dependOn(&sql_column_comment_run.step);
    const sql_owner_admission_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "SQL catalog lifecycle retries only explicit definite DDL nonadmission", "SQL default lifecycle retries only definite read admission" });
    sql_owner_admission_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-owner-admission-test", "Verify SQL owner campaigns never replay admitted or ambiguous writes")
        .dependOn(&sql_owner_admission_run.step);
    const sql_session_control_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original transaction controls preserve independent visibility savepoints and cold postimages"});
    sql_session_control_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-session-control-test", "Run original transaction controls with independent visibility and cold storage postimages")
        .dependOn(&sql_session_control_run.step);
    b.step("antfly-api-sql-schema-lifecycle-test", "Run original schema lifecycle DDL, future-write enforcement, postimages and cold owner recovery")
        .dependOn(&sql_schema_lifecycle_run.step);
    const sql_fk_not_valid_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original NOT VALID FK preserves orphan coverage future enforcement and cold owners"});
    sql_fk_not_valid_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-fk-not-valid-lifecycle-test", "Verify historical orphan coverage, new FK enforcement and cold owners")
        .dependOn(&sql_fk_not_valid_run.step);
    const sql_fk_schema_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original FK schema lifecycles preserve parent references and cold owners"});
    sql_fk_schema_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-fk-schema-lifecycle-test", "Run original FK DDL through parent generation admission, future-write checks and cold recovery")
        .dependOn(&sql_fk_schema_lifecycle_run.step);
    const sql_using_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original USING conversions transform historical rows preserve future writes and recover cold owners", "SQL parity timestamp comparison preserves nanoseconds and timezone offsets rather than textual spelling", "SQL rewrite response retains admitted and uncertain restore handles" });
    sql_using_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-using-lifecycle-test", "Run original USING expressions through atomic snapshot/tail rewrites and cold publication")
        .dependOn(&sql_using_lifecycle_run.step);
    const sql_column_rename_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original column rename preserves dependencies literals and cold postimages"});
    sql_column_rename_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-column-rename-test", "Run column rename through immutable transforms, dependency rebinding and cold publication")
        .dependOn(&sql_column_rename_run.step);
    // Focused iteration need not generate every unrelated lifecycle campaign.
    // The shared CI owner binary above still includes these same declarations.
    const sql_validation_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{ "mounted SQL original nullability validates staged generations and preserves relaxation across restart", "mounted SQL original validation publication", "mounted SQL original foreign key validation" },
        // Native Darwin Debug peaked at 17,398,562,816 bytes after the
        // schema-owner recovery graph grew. Reserve 18 GiB (over 10% headroom)
        // so the scheduler can admit the compiler without changing test scope.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 18 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_nullability_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_validation_tests, &.{"mounted SQL original nullability validates staged generations and preserves relaxation across restart"});
    const sql_relaxation_filters: []const []const u8 = &.{ "mounted SQL original nullability relaxation preserves UUID rows through lost replies and cold recovery", "httpx SQL original nullability relaxation preserves ambiguous metadata results across cold authority recovery" };
    const sql_relaxation_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, sql_relaxation_filters);
    sql_relaxation_run.addArg("--require-no-skips");
    const sql_relaxation_inventory = b.addRunArtifact(sql_owner_lifecycle_tests);
    sql_relaxation_inventory.addArg("--list-tests");
    const sql_relaxation_audit = b.addSystemCommand(&.{"python3"});
    sql_relaxation_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for (sql_relaxation_filters) |required| sql_relaxation_audit.addArgs(&.{ "--filter", required });
    sql_relaxation_audit.addArg("--inventory");
    sql_relaxation_audit.addFileArg2(sql_relaxation_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_relaxation_run.step.dependOn(&sql_relaxation_audit.step);
    b.step("antfly-api-sql-nullability-relaxation-test", "Verify original DROP NOT NULL through nonadmission, lost response, no rewrites and cold authenticated owners")
        .dependOn(&sql_relaxation_run.step);
    sql_nullability_run.addArg("--require-no-skips");
    const sql_fk_validation_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_validation_tests, &.{"mounted SQL original foreign key validation"});
    sql_fk_validation_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-fk-validation-lifecycle-test", "Verify original FK validation with failed history, transaction coverage and cold publication recovery").dependOn(&sql_fk_validation_run.step);
    const sql_validation_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_validation_tests, &.{"mounted SQL original validation publication"});
    sql_validation_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-schema-validation-lifecycle-test", "Verify original SET NOT NULL, retained physical owners and exact durable completion through cold recovery")
        .dependOn(&sql_validation_run.step);
    b.step("antfly-api-sql-nullability-lifecycle-test", "Run original nullability DDL through staged validation, publication, enforcement and cold owner recovery")
        .dependOn(&sql_nullability_run.step);
    const sql_index_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{
        "mounted SQL original unique indexes enforce exact postimages across owner restart",
        "mounted SQL original native full-text indexes share API lifecycle across cold restart",
        "SQL catalog regular UNIQUE admits an owned private build",
    });
    sql_index_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-index-lifecycle-test", "Run exact original index DDL, data-owner enforcement and restart qualification")
        .dependOn(&sql_index_lifecycle_run.step);
    const sql_gin_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original GIN indexes"});
    sql_gin_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-gin-test", "Verify original GIN declarations through native backfill, typed queries and cold owners").dependOn(&sql_gin_run.step);
    const sql_native_index_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original GIN indexes", "mounted SQL original native full-text indexes share API lifecycle across cold restart" });
    sql_native_index_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-native-index-test", "Verify SQL native index methods share publication, backfill, recovery and namespace retirement").dependOn(&sql_native_index_run.step);
    const sql_view_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original views preserve identity dependencies and postimages across owner restart"});
    sql_view_lifecycle_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-view-lifecycle-test", "Run original authenticated view DDL, identity dependencies, remote reads and cold data-owner recovery")
        .dependOn(&sql_view_lifecycle_run.step);
    const sql_document_view_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document views preserve real paths typed arrays and lateral reads across owner restart"});
    sql_document_view_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-view-lifecycle-test", "Run exact original document-view queries with raw JSON, typed arrays, remote owners and cold recovery")
        .dependOn(&sql_document_view_run.step);
    const sql_document_array_view_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original document array views preserve typed expansion and empty aggregates across owner restart"});
    sql_document_array_view_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-document-array-view-test", "Run original document array expansions and empty aggregates through explicit typed views and cold owners")
        .dependOn(&sql_document_array_view_run.step);
    const sql_expression_index_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original expression indexes build maintain partial keys and recover owners"});
    sql_expression_index_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-expression-index-lifecycle-test", "Run original expression/covering/partial indexes through owner builds mutations and cold restart")
        .dependOn(&sql_expression_index_run.step);
    const sql_concurrent_index_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "SQL concurrent index", "relational index status requires complete", "relational index status batches" });
    sql_concurrent_index_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-concurrent-index-admission-test", "Verify uncertain receipts, transaction restrictions, all-owner coverage and stale/failure/cancellation barriers").dependOn(&sql_concurrent_index_run.step);
    const sql_column_index_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original partial column indexes maintain NULL covering and conditional contracts across restart"});
    sql_column_index_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-column-index-lifecycle-test", "Run original partial column/covering/conditional indexes with physical membership, mutations and cold restart")
        .dependOn(&sql_column_index_run.step);
    const sql_named_conflict_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original named arbiters distinguish constraints from indexes and retain cold enforcement"});
    sql_named_conflict_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-named-conflict-lifecycle-test", "Run exact named arbiters against declared constraints, real indexes and cold native owners")
        .dependOn(&sql_named_conflict_run.step);
    const sql_nonunique_index_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original nonunique expression indexes preserve keys mutations and cold owners", "retained read page validates tagged cell extensions before serialization" });
    sql_nonunique_index_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-nonunique-index-lifecycle-test", "Run original nonunique expression indexes through native build, mutation maintenance and cold owner recovery")
        .dependOn(&sql_nonunique_index_run.step);
    const sql_index_unsupported_owner_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL unsupported atomic index owner preserves definite nonadmission across restart", "system catalog index prepare unsupported owner returns after one request", "relational index publication unsupported owner has definite transport identity" });
    sql_index_unsupported_owner_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-index-owner-admission-test", "Run definite unsupported-owner nonadmission across the real compiled metadata boundary and restart")
        .dependOn(&sql_index_unsupported_owner_run.step);
    const sql_index_access_layout_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"SQL schema cache"});
    sql_index_access_layout_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-index-access-layout-test", "Run immutable SQL index access layout admission ownership and cache fallback contracts")
        .dependOn(&sql_index_access_layout_run.step);
    const sql_index_atomicity_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL regular unique index build failure is atomic"});
    sql_index_atomicity_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-index-build-atomicity-test", "Run regular unique-index build rejection and repaired resubmission qualification")
        .dependOn(&sql_index_atomicity_run.step);
    const sql_index_drop_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL original secondary index drop retires enforcement and permits name reuse across restart", "mounted SQL original concurrent index drop retires enforcement and permits name reuse across restart" });
    sql_index_drop_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-index-drop-lifecycle-test", "Run original index DROP, enforcement retirement, name reuse and cold owner recovery")
        .dependOn(&sql_index_drop_run.step);
    const sql_default_lifecycle_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original column defaults preserve old rows and recover future mutation semantics"});
    sql_default_lifecycle_run.addArg("--require-no-skips");
    const sql_default_lifecycle_step = b.step("antfly-api-sql-default-lifecycle-test", "Run original default DDL with real owner propagation, complete postimages and restart");
    sql_default_lifecycle_step.dependOn(&sql_default_lifecycle_run.step);
    const sql_schema_ack_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "schema publication acknowledgement accepts only exact deterministic finalization", "SQL catalog ALTER submits native schema CAS without client generations", "table definition stamp distinguishes rejection from post-admission ambiguity", "SQL unknown mutation keeps native reconciliation receipt without allocation", "SQL default lifecycle retries only definite read admission" });
    sql_schema_ack_run.addArg("--require-no-skips");
    sql_default_lifecycle_step.dependOn(&sql_schema_ack_run.step);
    const sql_table_contract_tests = b.addTest(.{
        .root_module = sql_owner_lifecycle_test_mod,
        .filters = &.{"mounted SQL original combined table contract preserves defaults constraints arrays UUID evolution and cold ownership"},
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 16 else 12) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_table_contract_run = addFilteredTestRunArtifact(b, sql_table_contract_tests);
    sql_table_contract_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-table-contract-test", "Verify the original combined table declaration with typed defaults constraints cascades and cold UUID evolution")
        .dependOn(&sql_table_contract_run.step);
    const sql_definition_copy_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "mounted SQL LIKE declaration copies retain grants constraints isolation and cold owners", "mounted SQL LIKE full ownership lifetime retires borrowed defaults and fresh identities through cold owners" });
    sql_definition_copy_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-definition-copy-test", "Verify immutable LIKE declaration admission, constraint isolation and cold recovery").dependOn(&sql_definition_copy_run.step);
    const sql_table_creation_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{"mounted SQL original generated and casted tables own creation enforcement and restart"});
    sql_table_creation_run.addArg("--require-no-skips");
    const sql_table_creation_step = b.step("antfly-api-sql-table-creation-test", "Run original generated/default table creation, primary-key enforcement and cold owner restart");
    sql_table_creation_step.dependOn(&sql_table_creation_run.step);
    sql_table_creation_step.dependOn(&sql_definition_copy_run.step);
    sql_table_creation_step.dependOn(&sql_schema_ack_run.step);
    const sql_batch_transport_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "raft batch round trips", "raft protocol barrier" });
    sql_batch_transport_run.addArg("--require-no-skips");
    sql_table_creation_step.dependOn(&sql_batch_transport_run.step);
    b.step("antfly-api-sql-batch-transport-test", "Run exact-number Raft envelopes, ownership, allocation failures and protocol barriers")
        .dependOn(&sql_batch_transport_run.step);
    const sql_publication_progress_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_owner_lifecycle_tests, &.{ "relation publication fence", "relation reconciliation worker", "system catalog restore reconciliation authenticates source phases and canonical physical aliases", "system catalog relation namespace transaction occupancy restore authenticates typed memberships across native fault paths", "system catalog relation namespace transaction standby independently adopts publications resumes after restart and rejects forged effects" });
    sql_publication_progress_run.addArg("--require-no-skips");
    sql_table_creation_step.dependOn(&sql_publication_progress_run.step);
    b.step("antfly-api-sql-publication-progress-test", "Run bounded catalog publication under unrelated apply churn with strict mutation and namespace fencing")
        .dependOn(&sql_publication_progress_run.step);
    const hosted_initial_fk_test_mod = hostedTestModule(b, options, "pkg/antfly/src/api_hosted_initial_fk_test_root.zig");
    const hosted_initial_fk_tests = b.addTest(.{
        .root_module = hosted_initial_fk_test_mod,
        .filters = &.{ "FK plan batches", "FK plan table and range descriptors survive snapshot release", "initial FK plan waits for all external parent schema migrations", "mounted initial MATCH PARTIAL publication enforces constraints across restart", "hosted initial FK real services and facade retain all required capabilities" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-initial-fk-test", "Run mounted hosted initial-FK owner publication regression")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_initial_fk_tests).step);
    const hosted_initial_fk_fault_tests = b.addTest(.{
        .root_module = hosted_initial_fk_test_mod,
        .filters = &.{ "mounted initial FK lost replies and cold owner restart before release", "hosted initial FK real services and facade retain all required capabilities" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-initial-fk-fault-test", "Run hosted initial CREATE lost-reply and cold owner release recovery")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_initial_fk_fault_tests).step);
    const hosted_initial_fk_transfer_tests = b.addTest(.{
        .root_module = hosted_initial_fk_test_mod,
        .filters = &.{ "mounted initial FK hidden three voter owner transfers before release", "hosted initial FK real services and facade retain all required capabilities" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_initial_fk_transfer_run = addFilteredTestRunArtifact(b, hosted_initial_fk_transfer_tests);
    hosted_initial_fk_transfer_run.addArg("--require-no-skips");
    b.step("antfly-api-hosted-initial-fk-transfer-test", "Run hidden initial-child three-voter Raft leadership transfer")
        .dependOn(&hosted_initial_fk_transfer_run.step);
    const hosted_initial_fk_offline_tests = b.addTest(.{
        .root_module = hosted_initial_fk_test_mod,
        .filters = &.{ "mounted initial FK canceled offline replica returns and signs exact unlink ACK", "mounted initial FK published obsolete released replica retires without canceling current owner", "hosted initial FK real services and facade retain all required capabilities" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-initial-fk-offline-test", "Run canceled and published obsolete initial-child offline physical retirement")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_initial_fk_offline_tests).step);
    // Recovery selections belong to the native Zig test inventory.
    const hosted_initial_fk_recovery_tests = b.addTest(.{
        .name = "antfly-hosted-initial-fk-recovery",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("antfly-hosted-initial-fk-recovery", b.graph.host.result, target.result, optimize, 0),
        .root_module = hosted_initial_fk_test_mod,
        .filters = &.{ "mounted initial", "hosted initial FK real services and facade retain all required capabilities", "FK plan batches", "FK plan table and range descriptors survive snapshot release", "initial FK plan waits for all external parent schema migrations" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_fk_drop_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_hosted_fk_drop_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = false,
    });
    test_imports.configureConsumer(b, hosted_fk_drop_test_mod);
    hosted_fk_drop_test_mod.addImport("quepaxa", antfly_imports.quepaxa);
    hosted_fk_drop_test_mod.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    hosted_fk_drop_test_mod.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    hosted_fk_drop_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const hosted_fk_drop_usermgr_storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
        .strip = false,
    });
    hosted_fk_drop_usermgr_storage.addImport("antfly_root", hosted_fk_drop_test_mod);
    hosted_fk_drop_usermgr_storage.addImport("antfly_platform", antfly_imports.platform);
    hosted_fk_drop_test_mod.addImport("usermgr_storage", hosted_fk_drop_usermgr_storage);
    const hosted_fk_drop_tests = b.addTest(.{
        .root_module = hosted_fk_drop_test_mod,
        .filters = &.{ "mounted hosted external-parent FK DROP publishes after parent ACK", "mounted hosted external-parent FK TRUNCATE", "owner catalog busy without index debt keeps provisioning retry until full reconciliation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_fk_lifecycle_run = addFilteredTestRunArtifact(b, hosted_fk_drop_tests);
    b.step("antfly-api-hosted-fk-drop-test", "Run mounted external-parent FK DROP retirement and restart")
        .dependOn(&hosted_fk_lifecycle_run.step);
    b.step("antfly-api-hosted-fk-truncate-test", "Run mounted external-parent FK generation retirement and restart")
        .dependOn(&hosted_fk_lifecycle_run.step);
    const hosted_graph_truncate_tests = b.addTest(.{
        .root_module = hosted_fk_drop_test_mod,
        .filters = &.{"mounted hosted graph TRUNCATE"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-graph-truncate-test", "Run public graph TRUNCATE seal and cold-restart recovery")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_graph_truncate_tests).step);
    const hosted_truncate_fk_recovery_tests = b.addTest(.{
        .name = "antfly-hosted-truncate-fk-recovery",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("antfly-hosted-truncate-fk-recovery", b.graph.host.result, target.result, optimize, 0),
        .root_module = hosted_fk_drop_test_mod,
        .filters = &.{ "mounted hosted external-parent FK DROP publishes after parent ACK", "mounted hosted external-parent FK TRUNCATE", "mounted hosted graph TRUNCATE", "owner catalog busy without index debt keeps provisioning retry until full reconciliation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_self_fk_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_hosted_self_fk_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = false,
    });
    test_imports.configureConsumer(b, hosted_self_fk_test_mod);
    hosted_self_fk_test_mod.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    hosted_self_fk_test_mod.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    hosted_self_fk_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const hosted_self_fk_usermgr_storage = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
        .strip = false,
    });
    hosted_self_fk_usermgr_storage.addImport("antfly_root", hosted_self_fk_test_mod);
    hosted_self_fk_usermgr_storage.addImport("antfly_platform", antfly_imports.platform);
    hosted_self_fk_test_mod.addImport("usermgr_storage", hosted_self_fk_usermgr_storage);
    const hosted_self_fk_retry_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{"self-FK retries only a proven durable precommit abort"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-self-fk-retry-test", "Run self-FK proven durable precommit retry regression")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_self_fk_retry_tests).step);
    const hosted_self_fk_diagnostic_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{ "mounted hosted self-FK ADD DROP restart", "SQL unknown mutation keeps native reconciliation receipt without allocation", "SQL catalog lifecycle retries only explicit definite DDL nonadmission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-self-fk-test", "Run mounted public self-FK ADD/DROP/restart")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_self_fk_diagnostic_tests).step);
    const hosted_cte_runtime_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{ "mounted hosted prepared CTE mutations and recursive read retain owner fences", "hosted CTE MERGE retries only proven precommit read unavailability", "SQL pgwire MERGE completion reports committed affected rows", "SQL unknown mutation keeps native reconciliation receipt without allocation", "public table batch handler maps write unavailable errors" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-cte-runtime-test", "Run linked hosted prepared CTE and recursive owner-snapshot regression")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_cte_runtime_tests).step);
    const hosted_self_fk_fault_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{"mounted hosted self-FK publication resumes after lost owner and metadata replies"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-self-fk-fault-test", "Run mounted self-FK publication lost-reply recovery")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_self_fk_fault_tests).step);
    const hosted_self_fk_metadata_restart_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{"mounted hosted self-FK resumes after metadata and owner cold restart at parent ACK"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-self-fk-metadata-restart-test", "Run mounted self-FK metadata and owner cold restart at parent ACK")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_self_fk_metadata_restart_tests).step);
    const hosted_self_fk_leader_transfer_tests = b.addTest(.{
        .root_module = hosted_self_fk_test_mod,
        .filters = &.{"mounted hosted self-FK survives three-voter owner leadership transfer at ADD and DROP ACK"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-hosted-self-fk-leader-transfer-test", "Run mounted three-voter self-FK ADD/DROP owner leadership transfer")
        .dependOn(&addFilteredTestRunArtifact(b, hosted_self_fk_leader_transfer_tests).step);
    const hosted_self_fk_recovery_tests = b.addTest(.{
        .name = "antfly-hosted-self-fk-recovery",
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("antfly-hosted-self-fk-recovery", b.graph.host.result, target.result, optimize, 0),
        .root_module = hosted_self_fk_test_mod,
        // Exact positive proofs: never include the old guard-on assertions.
        .filters = &.{ "mounted hosted self-FK ADD DROP restart", "mounted hosted self-FK publication resumes after lost owner and metadata replies", "mounted hosted self-FK resumes after metadata and owner cold restart at parent ACK", "mounted hosted self-FK survives three-voter owner leadership transfer at ADD and DROP ACK" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hosted_recovery_tests = [_]*std.Build.Step.Compile{ hosted_initial_fk_recovery_tests, hosted_self_fk_recovery_tests, hosted_truncate_fk_recovery_tests };
    const hosted_recovery_step = b.step("antfly-api-hosted-recovery-test", "Run native hosted owner recovery integration tests");
    var previous_recovery: ?*std.Build.Step = null;
    for (hosted_recovery_tests) |tests| {
        const run = @import("../../../build_support/antfly/test_support.zig").addRequiredTestRunArtifact(b, tests, 15 * 60 * 1000);
        if (tests == hosted_initial_fk_recovery_tests)
            b.step("antfly-api-hosted-initial-fk-recovery-test", "Run hosted initial FK publication, transfer, restart and retirement checks").dependOn(&run.step);
        if (previous_recovery) |previous| run.step.dependOn(previous);
        previous_recovery = &run.step;
    }
    hosted_recovery_step.dependOn(previous_recovery.?);
    const lib_api_standalone_backup_restore_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{
            "api http server cluster restore rehydrates extension metadata",
            "public table backup handler exposes non-retryable fenced outcomes",
            "api restore rollback preserves a concurrently replaced table definition",
            "api http server cluster overwrite restores from read-only repository without dropping live table",
            "api http server rejects an empty cluster backup without publishing a manifest",
            "backup manifest validation rejects ambiguous or unbound artifacts",
            "canonical repository file adapter streams blobs and compare-and-swaps refs",
            "remote repository coordinator fences a resumed stale owner",
            "owned cluster manifest rejects takeover and finishes a remote publication decision",
            "remote repository coordinator preserves publication across takeover and lost replies",
            "repository remote verification accepts only full-object SHA-256 proofs",
            "backup manifest cancellation prevents late publication",
            "backup root publication cancellation leaves no visible control record",
            "unpublished table cleanup retains its retry address until writer state retires",
            "unpublished table cleanup preserves its reservation on writer owner mismatch",
            "unpublished table cleanup exposes bounded resumable progress",
            "stale table reclaim reports a concurrently replaced generation",
            "stale table reclaim honors cancellation before storage mutation",
            "table backup collision commit check is bounded and exact",
            "standalone stale reclaim bounds foreground native artifact deletion",
            "table backup retry preserves the retained ambiguous generation",
            "table backup retry reclaims an eligible reservation and admits the new generation",
            "table backup lease conflict retains the retry address and live writer fence",
            "backup maintenance target coalesces exact table reclaim intent",
            "table backup reclaim retry uses exact future eligibility",
            "cluster backup manifest rejects incomplete coverage",
            "restore source identities are bounded and canonical",
            "filesystem backup location returns the canonical authorized identity",
            "portable backup integrity rejects changed staged bytes",
            "native artifact copy observes cancellation between io chunks",
            "native backup directory copy",
            "db explicit restore runtime repair repairs managed chunked dense embeddings once for restored shard",
            "db incomplete deferred restore import recovers before runtime repair",
            "db restore state uses strict structured content identity markers",
            "restore job observation authorizes one replicated record and retries authority loss",
            "restore job list paginates after authorization filtering",
            "restore job list bounds authorization scans with an empty continuation page",
            "restore job ownership failures remain retryable",
            "restore retry wakeup admission failure cannot escape as execution failure",
            "staged restore published metadata wins cancellation only after every owner opens",
            "staged restore native target progress bypasses unrelated catalog reconciliation across cold retry",
            "staged restore worker publishes a dependency complete mixed native cohort",
            "staged restore worker query population",
            "staged restore worker rebuilds a dependency complete mixed portable cohort",
            "staged restore worker rewrites retained acknowledged writes and reopens hidden mixed owners",
            "restore admission unknown response preserves recovery",
            "restore worker authority is ",
            "restore ownership backoff is interruptible without polling",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    // The split metadata/data fixture requires the server's linked statement
    // installer. The other restore drivers use the in-process physical owner.
    const linked_backup_restore = b.addTest(.{
        .name = "api-linked-backup-restore",
        .root_module = options.production_cluster_mod,
        .filters = &.{"public api standalone-like integration backs up drops and restores a table"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-linked-backup-restore-test", "Run public backup, drop and restore with linked Raft owners")
        .dependOn(&test_support.addRequiredTestRunArtifact(b, linked_backup_restore, 180_000).step);
    const sql_population_recovery_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "staged restore worker query population", "restore jobs compound staging persistence", "restore owner SQL population" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-sql-population-recovery-test", "Run query-produced relation job admission, recovery and native publication regressions").dependOn(&addFilteredTestRunArtifact(b, sql_population_recovery_tests).step);
    const staged_restore_driver_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "busy staged restore owner retains its pinned attempt", "restore cutover lost begin reply waits for the same fence to drain", "staged restore published metadata wins cancellation only after every owner opens", "staged restore native target progress bypasses unrelated catalog reconciliation across cold retry", "staged restore worker publishes a dependency complete mixed native cohort", "staged restore worker query population", "staged restore worker rebuilds a dependency complete mixed portable cohort", "staged restore worker recovers lost acknowledgements across owner restart matrix", "staged restore worker preserves generated mixed cohorts across HTTP owner faults", "staged table restore worker uses shared dependency complete cohort", "staged restore worker rejects distributed document migration before reservation", "staged restore worker measures bounded LSM native and portable work" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-staged-restore-driver-test", "Run bounded staged restore publication and cancellation driver regressions").dependOn(&addFilteredTestRunArtifact(b, staged_restore_driver_tests).step);
    const staged_restore_proof_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "staged restore worker rebuilds a dependency complete mixed portable cohort", "staged table restore worker uses shared dependency complete cohort" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-staged-restore-proof-test", "Run portable accepted-generation and table-cohort restore regressions").dependOn(&addFilteredTestRunArtifact(b, staged_restore_proof_tests).step);
    const staged_restore_portable_fk_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"staged restore worker rebuilds a dependency complete mixed portable cohort"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-staged-restore-portable-fk-test", "Run portable accepted-generation restore regression").dependOn(&addFilteredTestRunArtifact(b, staged_restore_portable_fk_tests).step);
    const portable_fk_restore_admission_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "public portable foreign-key restore rejects a new job without losing an exact retry", "portable foreign-key worker guard is terminal and not a corrupt archive" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-portable-fk-restore-admission-test", "Run fail-closed public portable FK restore admission regression").dependOn(&addFilteredTestRunArtifact(b, portable_fk_restore_admission_tests).step);
    const released_restore = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"operation qualification restores released documents"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.top_level_steps.get("operation-restore-test").?.step.dependOn(&addFilteredTestRunArtifact(b, released_restore).step);
    const staged_restore_benchmark_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"staged restore worker measures bounded LSM native and portable work"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-staged-restore-benchmark-test", "Measure bounded native and portable LSM restore work").dependOn(&addFilteredTestRunArtifact(b, staged_restore_benchmark_tests).step);
    const staged_restore_portable_terminal_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"staged portable restore proves terminal correctness with a bounded extended budget"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-staged-restore-portable-terminal-test", "Prove large portable staged restore reaches durable publication").dependOn(&addFilteredTestRunArtifact(b, staged_restore_portable_terminal_tests).step);
    const rewrite_driver_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{ "rewrite shared job", "staged restore native handoff", "staged restore worker rewrites retained acknowledged writes and reopens hidden mixed owners", "restore immutable rewrite failures are terminal", "restore cutover readiness waits without exponential retry" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-rewrite-driver-test", "Run real retained-source rewrite, hidden owner recovery and failed-tail cancellation").dependOn(&addFilteredTestRunArtifact(b, rewrite_driver_tests).step);
    const generated_restore_tests = b.addTest(.{
        .root_module = api_backup_restore_test_mod,
        .filters = &.{"staged restore worker preserves generated mixed cohorts across HTTP owner faults"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-generated-restore-test", "Run generated mixed-table restore through HTTP owner faults").dependOn(&addFilteredTestRunArtifact(b, generated_restore_tests).step);
    const lib_api_standalone_backup_restore_test_step = b.step("antfly-api-standalone-backup-restore-test", "Run the focused standalone-like backup/restore e2e test");
    test_support.addOwnerTestRuns(b, lib_api_standalone_backup_restore_test_step, &.{
        .{ .artifact = linked_backup_restore, .filters = linked_backup_restore.filters },
        .{ .artifact = lib_api_standalone_backup_restore_tests, .filters = lib_api_standalone_backup_restore_tests.filters },
    }, &.{});

    return .{
        .standalone_backup_restore_step = lib_api_standalone_backup_restore_test_step,
        .distributed_query_availability_step = lib_api_distributed_query_availability_test_step,
        .public_api_parity_step = public_api_parity_test_step,
        .run_sql_owner_lifecycle_tests = .{ schema_retirement_run, trigger_native_run, lifetime_contract_run, lifetime_original_run, case_cohort_run, database_retirement_run, sql_gin_run, sql_prepared_transaction_run, sql_domain_rows_run, sql_domain_handoff_run, sql_maintenance_run, sql_enum_catalog_run, sql_cast_run, sql_procedure_run, sql_aggregate_run, sql_operator_run, sql_routine_run, sql_primary_key_rewrite_run, sql_index_lifecycle_run, sql_nullability_run, sql_covering_constraint_run, sql_role_defaults_run, fk_validation_run, sql_resource_comment_run, sql_temporal_arithmetic_run, sql_range_run, sql_temporal_key_run, sql_fk_validation_run, document_alias_run, document_generated_run, temporal_bin_run, temporal_domain_run, view_domain_run, collection_run, explain_run, text_predicate_run, sql_document_integrity_run, cursor_lifecycle_run, copy_input_run, characteristics_run, tablespace_run, drop_retirement_run, sql_writable_cte_run, sql_join_read_run, sql_notification_run, partition_run },
        .run_lib_api_auth_tests = run_lib_api_auth_tests,
        .run_algebraic_dynamic_template_tests = run_algebraic_dynamic_template_tests,
        .run_lib_api_connections_tests = run_lib_api_connections_tests,
        .run_lib_api_storage_authority_tests = run_lib_api_storage_authority_tests,
        .api_table_writes_docid_test_mod = api_table_writes_docid_test_mod,
        .write_implementation_tests = write_implementation_tests,
        .public_api_parity_tests = public_api_parity_tests,
        .api_table_reads_docid_test_mod = api_table_reads_docid_test_mod,
        .run_lib_api_docid_tests = run_lib_api_docid_tests,
        .api_derived_coverage_test_mod = api_derived_coverage_test_mod,
        .run_lib_api_derived_coverage_tests = run_lib_api_derived_coverage_tests,
        .run_lib_serverless_docid_tests = run_lib_serverless_docid_tests,
        .run_api_transactions_docid_tests = run_api_transactions_docid_tests,
        .run_api_table_writes_docid_tests = run_api_table_writes_docid_tests,
        .run_api_table_reads_docid_tests = run_api_table_reads_docid_tests,
        .hosted_recovery_tests = hosted_recovery_tests,
        .hosted_recovery_step = hosted_recovery_step,
        // Alias metadata fixtures exercise native WAL calls just like table reads.
        .linked_consumer_tests = b.allocator.dupe(*std.Build.Step.Compile, &.{ request_tests, owner_admission.executable, public_api_parity_tests, public_api_integration.executable, hosted_public_tests, lib_api_auth_tests, cypher_cohort_tests.executable, index_alias_tests.executable, api_table_reads_linked_tests.executable, lib_api_distributed_query_availability_tests.executable, api_table_writes_docid_tests.executable, api_relational_topology_contract_tests.consumer.executable, api_table_writes_production_regression_tests.consumer.executable, hosted_batch_tests.consumer.executable, replica_retirement_batch_tests.consumer.executable, api_create_structural_retry_tests.consumer.executable, api_table_writes_restore_repeat_tests.consumer.executable, hosted_fk_placement_tests, sql_owner_lifecycle_tests, hosted_initial_fk_tests, hosted_initial_fk_fault_tests, hosted_initial_fk_transfer_tests, hosted_initial_fk_offline_tests, hosted_initial_fk_recovery_tests, hosted_fk_drop_tests, hosted_graph_truncate_tests, hosted_truncate_fk_recovery_tests, hosted_self_fk_retry_tests, hosted_self_fk_diagnostic_tests, hosted_self_fk_fault_tests, hosted_self_fk_metadata_restart_tests, hosted_self_fk_leader_transfer_tests, hosted_self_fk_recovery_tests }) catch @panic("OOM"),
        .run_api_public_table_http_docid_tests = run_api_public_table_http_docid_tests,
        .run_raft_transition_runtime_docid_tests = run_raft_transition_runtime_docid_tests,
        .run_api_table_writes_production_regression_unit_tests = run_api_table_writes_production_regression_unit_tests,
        .run_lib_docid_lifecycle_tests = run_lib_docid_lifecycle_tests,
    };
}

fn operationRequestTests(b: *std.Build, module: *std.Build.Module, name: []const u8) *std.Build.Step.Compile {
    const tests = b.addTest(.{
        .name = name,
        .root_module = module,
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(module.resolved_target.?.result),
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss(name, b.graph.host.result, module.resolved_target.?.result, module.optimize, 0),
        .filters = &.{"operation SQL request"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    tests.stack_size = 32 * 1024 * 1024;
    return tests;
}
