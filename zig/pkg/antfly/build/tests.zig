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
const api_tests = @import("api_tests.zig");
const metadata_tests = @import("metadata_tests.zig");
const db_tests = @import("db_tests.zig");
const data_tests = @import("data_tests.zig");
const build_test_filters = @import("../../../build_test_filters.zig");
pub const chainLabeledRun = @import("../../../build_support/antfly/test_support.zig").chainLabeledRun;
pub const chainLabeledRunStep = @import("../../../build_support/antfly/test_support.zig").chainLabeledRunStep;
pub const chainLabeledFilteredTests = @import("../../../build_support/antfly/test_support.zig").chainLabeledFilteredTests;
pub const selectTestFilters = @import("../../../build_support/antfly/test_support.zig").selectTestFilters;
pub const labelTestRuns = @import("../../../build_support/antfly/test_support.zig").labelTestRuns;
pub const dependOnAll = @import("../../../build_support/antfly/test_support.zig").dependOnAll;
pub const assignDefaultAggregateMaxRss = @import("../../../build_support/antfly/test_support.zig").assignDefaultAggregateMaxRss;
pub const assignDefaultAggregateMaxRssRecursive = @import("../../../build_support/antfly/test_support.zig").assignDefaultAggregateMaxRssRecursive;
pub const addRuntimeTestFilters = @import("../../../build_support/antfly/test_support.zig").addRuntimeTestFilters;
pub const addRuntimeSkipTestFilters = @import("../../../build_support/antfly/test_support.zig").addRuntimeSkipTestFilters;
pub const configureUnitStorageTestRun = @import("../../../build_support/antfly/test_support.zig").configureUnitStorageTestRun;
const hot_standby_test_filters = @import("../../../build_support/antfly/test_support.zig").hot_standby_test_filters;
const hot_standby_protocol_test_filter = @import("../../../build_support/antfly/test_support.zig").hot_standby_protocol_test_filter;
pub const compileFiltersWithAnchors = @import("../../../build_support/antfly/test_support.zig").compileFiltersWithAnchors;
pub const addAntflyTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addAntflyTestRunArtifact;
pub const addFilteredTestRunArtifactWithRuntimeFilters = @import("../../../build_support/antfly/test_support.zig").addFilteredTestRunArtifactWithRuntimeFilters;
pub const addFilteredTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addFilteredTestRunArtifact;
pub const addCuratedTestRunArtifact = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact;
pub const expectQuietSuccess = @import("../../../build_support/antfly/test_support.zig").expectQuietSuccess;
pub const release_scale_test_filters = @import("../../../build_support/antfly/test_support.zig").release_scale_test_filters;
const addSnowballModule = @import("../../../build_support/embedded/snowball.zig").addSnowballModule;
const makeStorageModule = @import("../../../build_support/embedded/storage.zig").makeStorageModule;

const AntflyRootImports = @import("../../../build_support/antfly/imports.zig").AntflyRootImports;

pub const AddTestsOptions = struct {
    quepaxa: *std.Build.Module,
    native_inference: *std.Build.Step.Compile,
    strip: bool,
    inference_enable_cuda: bool,
    apple_bridge: ?std.Build.LazyPath = null,
    vopr: *std.Build.Module,
    consensus_vopr_options: *std.Build.Step.Options,
    optimize: std.lang.Optimize,
    standalone_runtime_build_options: *std.Build.Step.Options,
    openapi_root_check: *std.Build.Step.Run,
    usermgr_mod: *std.Build.Module,
    antfly_imports: AntflyRootImports,
    antfly_mod: *std.Build.Module,
    embedded_mod: *std.Build.Module,
    embedded_api_mod: *std.Build.Module,
    antfly_embedded_pkg_mod: *std.Build.Module,
    antfly_embedded_db_pkg_mod: *std.Build.Module,
    antfly_embedded_api_pkg_mod: *std.Build.Module,
    antfly_client_pkg_mod: *std.Build.Module,
    embedded_db_mod: *std.Build.Module,
    embedded_support_mod: *std.Build.Module,
    capi_root_mod: *std.Build.Module,
    capi_mod: *std.Build.Module,
    run_capi_tests: *std.Build.Step.Run,
    run_raft_library_tests: *std.Build.Step.Run,
};
pub const AddTestsResult = struct {
    native_return_live: [3]*std.Build.Step.Run,
    linked_consumer_tests: []const *std.Build.Step.Compile,
    vopr_storage_modules: [2]*std.Build.Module,
    storage_test_step: *std.Build.Step,
    vopr_soak_test_step: *std.Build.Step,
    storage_workload_soak_step: *std.Build.Step,
    antfly_test_mod: *std.Build.Module,
    run_antfly_embedded_pkg_tests: *std.Build.Step.Run,
    run_lite_native_tests: *std.Build.Step.Run,
    run_lite_cmd_tests: *std.Build.Step.Run,
    run_lib_ha_compat_tests: *std.Build.Step.Run,
    antfly_test_step: *std.Build.Step,
    unit_test_step: *std.Build.Step,
    standalone_runtime_test_step: *std.Build.Step,
    standalone_initial_fk_tests: *std.Build.Step.Compile,
    standalone_policy_ha_tests: *std.Build.Step.Compile,
    lite_cmd_tests: *std.Build.Step.Compile,
    lib_standalone_runtime_tests: *std.Build.Step.Compile,
    public_api_parity_tests: *std.Build.Step.Compile,
    vopr_test_step: *std.Build.Step,
    integration_test_step: *std.Build.Step,
    chaos_test_step: *std.Build.Step,
    compiled_recall_tests: *std.Build.Step.Compile,
};

pub fn addTests(b: *std.Build, options: AddTestsOptions) AddTestsResult {
    const target = options.antfly_imports.platform_target;
    const optimize = options.optimize;
    const production_vopr_compile_max_rss = @import("../../../build_support/antfly/test_support.zig").productionVoprCompileMaxRss(target);
    const build_options = options.antfly_imports.build_options;
    const standalone_runtime_build_options = options.standalone_runtime_build_options;
    const raft_engine_mod = options.antfly_imports.raft_engine;
    const structlog_mod = options.antfly_imports.structlog;
    const openapi_root_check = options.openapi_root_check;
    const platform_mod = options.antfly_imports.platform;
    const bloom_mod = options.antfly_imports.bloom;
    const vector_mod = options.antfly_imports.vector;
    const hash_mod = options.antfly_imports.hash;
    const vectorindex_mod = options.antfly_imports.vectorindex;
    const usermgr_mod = options.usermgr_mod;
    const fst_mod = options.antfly_imports.fst;
    const regex_mod = options.antfly_imports.regex;
    const json_mod = options.antfly_imports.json;
    const reranking_mod = options.antfly_imports.reranking;
    const pdf_mod = options.antfly_imports.pdf;
    const antfly_imports = options.antfly_imports;
    const test_imports = @import("../../../build_support/antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    const postgres_replication_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/postgres_replication_provider_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, postgres_replication_provider_mod, true);
    const postgres_replication_provider_tests = b.addTest(.{
        .root_module = postgres_replication_provider_mod,
        .filters = &.{
            "postgres pgoutput",
            "subscription",
            "postgres libpq parser decodes pgoutput",
            "postgres libpq live logical poll",
            "postgres libpq live prepare replication",
            "postgres libpq prepared replication snapshot",
            "postgres libpq exact cutover authority failure",
            "postgres libpq poll resumes from durable checkpoint",
            "translate filter",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-postgres-replication-provider-test", "Verify PostgreSQL subscription snapshots, transactions and acknowledgement fences")
        .dependOn(&addFilteredTestRunArtifact(b, postgres_replication_provider_tests).step);
    const replication_custody_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replication_source_custody_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, replication_custody_mod, true);
    const replication_custody_tests = b.addTest(.{
        .root_module = replication_custody_mod,
        .filters = &.{ "replication payload", "replication snapshot capture", "subscription capture", "subscription native transaction admission", "Source artifact custody", "Source physical", "Source terminal participant", "native Source streamed", "initialization attestation", "Source READY attestation", "SQL logical replication subscription work" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const replication_custody_run = addFilteredTestRunArtifact(b, replication_custody_tests);
    replication_custody_run.addArg("--require-no-skips");
    b.step("antfly-replication-source-custody-test", "Verify durable subscription discovery and retained Source payload custody").dependOn(&replication_custody_run.step);
    const vopr_mod = options.vopr;
    const casbin_mod = antfly_imports.casbin;
    const antfly_mod = options.antfly_mod;
    const embedded_mod = options.embedded_mod;
    const embedded_api_mod = options.embedded_api_mod;
    const antfly_embedded_pkg_mod = options.antfly_embedded_pkg_mod;
    const antfly_embedded_db_pkg_mod = options.antfly_embedded_db_pkg_mod;
    const antfly_embedded_api_pkg_mod = options.antfly_embedded_api_pkg_mod;
    const antfly_client_pkg_mod = options.antfly_client_pkg_mod;
    const embedded_db_mod = options.embedded_db_mod;
    const embedded_support_mod = options.embedded_support_mod;
    const capi_root_mod = options.capi_root_mod;
    const capi_mod = options.capi_mod;
    const run_capi_tests = options.run_capi_tests;
    const run_raft_library_tests = options.run_raft_library_tests;
    // Tests
    const antfly_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    test_imports.configure(b, antfly_test_mod, true);
    antfly_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const producer_readiness_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/producer_readiness_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, producer_readiness_test_mod, true);
    producer_readiness_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const producer_readiness_tests = b.addTest(.{
        .root_module = producer_readiness_test_mod,
        .filters = &.{ "producer readiness", "source readiness waits", "producer completion uses" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-producer-readiness-test", "Run durable producer completion, source readiness and metadata transport regressions")
        .dependOn(&addFilteredTestRunArtifact(b, producer_readiness_tests).step);
    const apple_provider_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "apple OCR", "document extraction Apple", "Apple generation", "Apple transcription", "Apple native", "Apple strict completion factory" },
    });
    const apple_provider_test_step = b.step("antfly-apple-provider-test", "Run Apple OCR provider and PDF integration tests");
    const run_apple_provider_tests = b.addRunArtifact(apple_provider_tests);
    @import("../../../lib/apple_native/build_support.zig").configureTest(b, run_apple_provider_tests, options.apple_bridge);
    apple_provider_test_step.dependOn(&run_apple_provider_tests.step);
    const apple_local_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/apple_provider_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, apple_local_test_mod, true);
    const apple_local_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = apple_local_test_mod,
        .filters = &.{ "apple OCR", "document extraction Apple", "Apple generation", "Apple transcription", "Apple native", "Apple strict completion factory" },
    });
    const run_apple_local_tests = b.addRunArtifact(apple_local_tests);
    @import("../../../lib/apple_native/build_support.zig").configureTest(b, run_apple_local_tests, options.apple_bridge);
    apple_provider_test_step.dependOn(&run_apple_local_tests.step);
    // The audit embeds library sources outside the Antfly package boundary.

    const replay_allocation_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replay_allocation_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, replay_allocation_mod, true);
    const replay_allocation_tests = b.addTest(.{
        .root_module = replay_allocation_mod,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .filters = &.{ "storage.db.derived.", "storage.db.artifact_ids.", "lookup scratch", "document read scratch", "ordinal batch lookup", "replay batcher", "dense replay preserves", "sparse replay preserves", "graph replay" },
    });
    b.step("replay-allocation-test", "Run replay ownership, scratch retention and window contracts")
        .dependOn(&b.addRunArtifact(replay_allocation_tests).step);
    const lookup_key_bench_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lookup_key_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lookup_key_bench_mod, true);
    const lookup_key_bench = b.addExecutable(.{ .name = "lookup-key-bench", .root_module = lookup_key_bench_mod });
    b.step("lookup-key-bench", "Measure document lookup key preparation with pooled and individual ownership")
        .dependOn(&b.addInstallArtifact(lookup_key_bench, .{}).step);
    const replay_allocation_bench_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replay_allocation_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, replay_allocation_bench_mod, true);
    const replay_allocation_bench = b.addExecutable(.{ .name = "replay-allocation-bench", .root_module = replay_allocation_bench_mod });
    b.step("replay-allocation-bench", "Build the allocation-counted replay benchmark")
        .dependOn(&b.addInstallArtifact(replay_allocation_bench, .{}).step);

    const batch_contract_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/storage_batch_contract_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, batch_contract_mod, true);
    const batch_contract_tests = b.addTest(.{
        .name = "storage-batch-contract-tests",
        .root_module = batch_contract_mod,
        .filters = selectTestFilters(b, &.{ "result collectors", "bounded dense legacy providers", "parallel dense inference preserves order", "ordered artifact inventory chunk vector", "independent receiver evidence", "ordered artifact inventory input capture", "materialized chunk embeddings", "db quarantined dense bootstrap", "db templated dense backfill", "db sequential managed dense backfills", "db online vector publication", "db online vector repair", "privacy progress cannot replace", "privacy scoped readiness", "privacy ordered artifact tombstone", "privacy base vectors", "privacy local source audit", "privacy base vector source updates", "privacy publication callback", "privacy independent roots", "privacy ID scans", "privacy discovery", "public graph metric borrowed wire document scan" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("storage-batch-contract-test", "Verify collector OOM ownership and bounded provider batches without HTTP discovery")
        .dependOn(&addFilteredTestRunArtifact(b, batch_contract_tests).step);

    const protected_generation_tests = b.addTest(.{
        .name = "protected-storage-generation-tests",
        .root_module = batch_contract_mod,
        .filters = selectTestFilters(b, &.{
            "index generation manifest",
            "active repair shadow root validation",
            "repair shadow cleanup",
            "relational index system source staging",
            "relational index system retained source",
            "relational index system rewrite tail",
            "protected LEANN",
            "replicated LEANN shadow retains",
            "encrypted leann shadow staging",
            "private scratch requires a staging decision",
            "scratch storage",
            "encrypted full text scratch",
            "encrypted sparse scratch",
            "vector block scratch-only",
            "enrolled source vector payloads retain scratch-only",
            "protected directory text",
            "cold mapped vector blocks validate every shard before admission",
            "enrolled vector WAL protects sealed and active vectors",
            "enrolled HBC posting WAL authenticates sealed extents",
            "posting vector WAL",
            "encrypted vector WAL idle publication",
            "encrypted vector WAL rollover",
            "vector block reuse binds retained readers",
            "vector block same-owner refresh",
            "IndexManager encrypted dense capture releases",
            "backup rotates only oversized vector WALs",
            "vector block rebuild fence survives encrypted",
            "vector block startup recognizes only its own unpublished files",
            "vector generation startup alone discards a crashed builder spool",
            "storage.posting startup preserves live controls and removes only unpublished siblings",
            "source vector payloads writable startup reclaims abandoned temporary outputs",
            "enrolled source vector payloads reopen encrypted",
            "db context sources evaluate antfly filter trees with storage row filters",
            "statement artifact inputs",
            "statement audience",
            "statement coverage",
            "resolution binds inherited source identity",
            "enrichment voter handoff",
            "artifact input capture qualifies",
            "json host adapter",
        }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const protected_generation_run = addFilteredTestRunArtifact(b, protected_generation_tests);
    protected_generation_run.addArg("--require-no-skips");
    b.step("antfly-storage-protection-test", "Verify protected source staging, rewrite spools, index publication and LEANN recovery")
        .dependOn(&protected_generation_run.step);

    const cypher_control_wire_tests = b.addTest(.{
        .root_module = batch_contract_mod,
        .filters = &.{ "distributed txn private control wire", "completion begin wire", "internal batch topology control", "ordered artifact inventory private batch", "ordered artifact inventory merge proof adoption is private", "artifact publication upload control is private", "row policy publication Raft codec", "internal batch graph endpoint cleanup", "leann record survives the internal batch wire", "time series document revision wire" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-control-wire-test", "Verify private control exclusivity across document revision wire versions")
        .dependOn(&b.addRunArtifact(cypher_control_wire_tests).step);

    const functions_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/functions_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, functions_test_mod, true);
    const functions_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = functions_test_mod, .filters = &.{ "decision functions", "function bindings", "decision provider", "provider quotas" } });
    b.step("functions-test", "Run provider and expression decision function contracts").dependOn(&b.addRunArtifact(functions_tests).step);

    const pgcrypto_tests = b.addTest(.{ .root_module = functions_test_mod, .filters = &.{"pgcrypto "} });
    b.step("antfly-sql-pgcrypto-test", "Run OpenPGP codec and SQL scalar interoperability tests")
        .dependOn(&addFilteredTestRunArtifact(b, pgcrypto_tests).step);

    const raw_aes_bench = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/pgcrypto_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{"raw SQL AES decryption benchmark"},
    });
    const run_raw_aes = b.addRunArtifact(raw_aes_bench);
    run_raw_aes.has_side_effects = true;
    b.step("antfly-sql-raw-aes-bench", "Measure raw SQL AES decryption and output verification")
        .dependOn(&run_raw_aes.step);

    const admission_api_root = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/admission_api_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, admission_api_root, true);
    admission_api_root.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const admission_api_tests = b.addTest(.{
        .root_module = admission_api_root,
        .filters = &.{
            "managed enrollment cannot downgrade",
            "commit requirements",
            "http handler honors public serverless sync levels",
            "public table create index preserves permanent inference budget",
            "public artifact enrichment preserves",
            "PDF embedding input public contract",
            "public table query returns hierarchy validation pointers",
            "embedding validation failures share",
            "api http query parsing preserves operational embedding failures",
            "hierarchy validation body survives",
            "graph validation names the operation",
            "serverless create index normalization resolves and persists",
            "serverless aggregation errors preserve invalid and unsupported classes",
            "serverless public table query adapter preserves structured error content type",
            "serverless fallback semantic query reuses embeddings",
            "serverless http handler serves the table public lifecycle and consistency routes",
            "semantic query planning reuses equivalent embeddings",
            "time series public aggregation failures retain client and operational classes",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("admission-api-test", "Run public admission failure and hierarchy validation contracts without a linked inference kernel").dependOn(&addFilteredTestRunArtifact(b, admission_api_tests).step);

    // Parser/worker projection contracts need no HTTP server or linked kernel.
    // Reuse the lean source-discovery root so this boundary remains affordable
    // to check independently of the full API runtime harness.
    const contribution_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "analyzed contributions", "introducer.", "bounded merge splits output" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("analyzed-contribution-test", "Verify bounded analysis reuse on the existing document format")
        .dependOn(&b.addRunArtifact(contribution_tests).step);
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, contribution_tests, "analyzed-contribution-test-build", "Build portable analysis reuse tests", "antfly-analyzed-contribution-tests");

    const query_contract_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = functions_test_mod, .filters = selectTestFilters(b, &.{ "api query contract", "local query contract", "decision functions worker transport", "query string:" }) });
    b.step("query-contract-test", "Run query parsing, worker transport and projection contracts").dependOn(&b.addRunArtifact(query_contract_tests).step);

    const logical_field_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = functions_test_mod, .filters = selectTestFilters(b, &.{ "logical value", "logical query", "projection checkpoint external storage" }) });
    b.step("logical-field-query-test", "Verify logical query parsing, planning and original-value membership").dependOn(&addFilteredTestRunArtifact(b, logical_field_tests).step);

    const source_identity_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = functions_test_mod, .filters = &.{ "logical value conditional", "document mutation revision", "public graph metric borrowed wire cached content authority", "public graph metric borrowed wire backfill", "projected authority backfill" } });
    b.step("source-value-identity-test", "Verify atomic source identity publication, migration and conditional reads").dependOn(&b.addRunArtifact(source_identity_tests).step);
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, source_identity_tests, "source-value-identity-test-build", "Build portable source identity and bounded read-window tests without executing them", "antfly-source-value-identity-tests");

    const api_http_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_http_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_http_runtime_test_mod, true);
    api_http_runtime_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const sql_read_fence_filters: []const []const u8 = &.{"httpx SQL read release fences"};
    const sql_read_fence_tests = b.addTest(.{
        .name = "sql-read-fence-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, sql_read_fence_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_read_fence_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sql_read_fence_tests, sql_read_fence_filters);
    sql_read_fence_run.addArg("--require-no-skips");
    b.step("antfly-sql-read-fence-test", "Verify SQL read authorization again before releasing rows")
        .dependOn(&sql_read_fence_run.step);

    const cohort_recovery_filters = selectTestFilters(b, &.{
        "backup cohort admission waits",
        "backup cohort ambiguous publication",
        "backup cohort recovery binds published owner seals",
        "backup cohort discovery pins",
        "backup cohort authority preserves assignment checks",
        "catalog convergence checks fresh voter reports",
        "catalog convergence blocks restoring ranges",
    });
    const cohort_recovery_tests = b.addTest(.{
        .name = "protected-cohort-recovery-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api HTTP runtime discovery"}, cohort_recovery_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const cohort_recovery_run = addFilteredTestRunArtifactWithRuntimeFilters(b, cohort_recovery_tests, cohort_recovery_filters);
    cohort_recovery_run.addArg("--require-no-skips");
    b.step("antfly-cohort-recovery-test", "Verify backup repository continuity and voter readiness during catalog recovery")
        .dependOn(&cohort_recovery_run.step);

    const schema_contract_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/schema_contract_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, schema_contract_mod, true);
    schema_contract_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const schema_contract_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = schema_contract_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = selectTestFilters(b, &.{ "relational contract schema parsing uses bounded stack", "relational contract property child traversal", "created nested response allowlists cover generated schemas", "api http public sort capability gate", "logical field public capability ownership", "schema patch preserves and clears stored v0.3 TTL" }),
    });
    const parser_source = schema_contract_mod.import_table.get("antfly_local_sources").?;
    const parser_selection = b.addOptions();
    parser_selection.addOption([]const []const u8, "names", &.{ "schema_table_schema_impl", "schema_mod" });
    parser_source.addOptions("antfly_local_test_sources", parser_selection);
    const schema_parser_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = parser_source,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = selectTestFilters(b, &.{ "relational contract schema parsing uses bounded stack", "relational contract property child traversal" }),
    });
    const schema_contract_step = b.step("antfly-schema-contract-test", "Run bounded schema parsing and public response/sort contracts");
    schema_contract_step.dependOn(&b.addRunArtifact(schema_contract_tests).step);
    const install_schema_contracts = b.step("install-schema-contract-tests", "Install schema contract regressions for cross-platform qualification");
    install_schema_contracts.dependOn(&b.addInstallArtifact(schema_contract_tests, .{ .dest_sub_path = "schema-contract-tests" }).step);
    install_schema_contracts.dependOn(&b.addInstallArtifact(schema_parser_tests, .{ .dest_sub_path = "schema-parser-tests" }).step);

    // Managed embedding tests live in their implementation owner.
    const embedding_contract_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/embedding_catalog_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, embedding_contract_mod, true);
    const embedding_source = embedding_contract_mod.import_table.get("antfly_local_sources").?;
    const embedding_selection = b.addOptions();
    embedding_selection.addOption([]const []const u8, "names", &.{"inference_managed_embedder"});
    embedding_source.addOptions("antfly_local_test_sources", embedding_selection);
    const embedding_contract_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embedding_source,
        .filters = &.{"Google"},
    });
    b.step("antfly-google-embedding-catalog-test", "Verify Google embedding defaults and durable catalog compatibility")
        .dependOn(&b.addRunArtifact(embedding_contract_tests).step);

    const api_graph_metric_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_graph_metric_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_graph_metric_test_mod, true);
    api_graph_metric_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const metadata_unit_baseline_root_paths = [_][]const u8{
        "pkg/antfly/src/metadata_reconciler_test_root.zig",
        "pkg/antfly/src/metadata_service_http_test_root.zig",
        "pkg/antfly/src/metadata_core_test_root.zig",
        "pkg/antfly/src/metadata_api_admin_test_root.zig",
        "pkg/antfly/src/metadata_server_test_root.zig",
        "pkg/antfly/src/metadata_planning_transition_test_root.zig",
        "pkg/antfly/src/metadata_table_provisioner_test_root.zig",
        "pkg/antfly/src/metadata_replication_backfill_test_root.zig",
        "pkg/antfly/src/metadata_storage_test_root.zig",
    };
    var metadata_unit_baseline_mods: [metadata_unit_baseline_root_paths.len]*std.Build.Module = undefined;
    for (metadata_unit_baseline_root_paths, &metadata_unit_baseline_mods) |root_path, *test_mod| {
        test_mod.* = b.createModule(.{
            .root_source_file = b.path(root_path),
            .target = target,
            .optimize = optimize,
        });
        test_imports.configure(b, test_mod.*, true);
        test_mod.*.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    }
    const statement_metadata = b.addTest(.{
        .name = "statement-metadata",
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "metadata raft apply store restore admission accepts ranges completed immediately after publication", "relational integrity restore staging publishes all targets only", "metadata.table storage extension preserves statement timeline", "table manager preserves the statement timeline", "catalog route fence preserves legacy bytes" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("statement-metadata-test", "Verify timeline persistence, immutability and route encoding")
        .dependOn(&b.addRunArtifact(statement_metadata).step);
    const raft_agent_filters = [_][]const u8{ "Raft metadata agent job rejects a paused worker", "Raft metadata commits one external agent placement", "Raft agent placement orders a job", "research job replicated store", "research job replicated rows", "restore jobs compound staging persistence transports" };
    const quepaxa_agent_filters = [_][]const u8{"QuePaxa HTTP public metadata server"};
    const agent_test_module = metadata_unit_baseline_mods[4];
    const raft_agent_authority = b.addTest(.{
        .root_module = agent_test_module,
        .name = "raft-agent-work-authority",
        .max_rss = @import("../../../build_support/antfly/test_support.zig").productionVoprCompileMaxRss(target),
        .filters = &(raft_agent_filters ++ quepaxa_agent_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const raft_agent_run = addFilteredTestRunArtifactWithRuntimeFilters(b, raft_agent_authority, &raft_agent_filters);
    raft_agent_run.addArg("--require-no-skips");
    b.step("raft-agent-work-authority-test", "Fence delayed job publications across two real Raft leadership transfers").dependOn(&raft_agent_run.step);
    const quepaxa_agent_run = addFilteredTestRunArtifactWithRuntimeFilters(b, raft_agent_authority, &quepaxa_agent_filters);
    quepaxa_agent_run.addArg("--require-no-skips");
    b.step("quepaxa-public-agent-test", "Verify distributed agent jobs through the metadata public listener").dependOn(&quepaxa_agent_run.step);
    const metadata_snapshot_compat = b.addTest(.{
        .name = "raft-metadata-snapshot-compat",
        .root_module = metadata_unit_baseline_mods[metadata_unit_baseline_mods.len - 1],
        .filters = &.{ "metadata raft apply store catalog revision ignores", "metadata replay catalog revision is independent", "metadata replay checks revision fences", "metadata raft apply store snapshot installation receipts", "metadata raft apply store checkpoints validate format" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const metadata_snapshot_compat_run = addFilteredTestRunArtifact(b, metadata_snapshot_compat);
    metadata_snapshot_compat_run.addArg("--require-no-skips");
    b.step("raft-metadata-snapshot-compat-test", "Verify Raft snapshot retry receipts and historic watermark decoding").dependOn(&metadata_snapshot_compat_run.step);
    const native_reporter_recovery_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[metadata_unit_baseline_mods.len - 1],
        .filters = &.{ "native reporter", "native restart observation", "system catalog baseline", "system catalog schema reader baseline", "runtime status report GC" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const native_reporter_recovery_run = addFilteredTestRunArtifact(b, native_reporter_recovery_tests);
    native_reporter_recovery_run.addArg("--require-no-skips");
    b.step("antfly-native-reporter-recovery-test", "Verify bounded native startup retirement, signed profiles, snapshots and cold recovery")
        .dependOn(&native_reporter_recovery_run.step);
    const source_transaction_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/storage/source_transaction.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const replication_transaction_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[7],
        .filters = &.{
            "metadata replication stream",
            "metadata replication backfill",
            "metadata snapshot backfill stops before apply",
            "replication transactions group opaque checkpoints",
            "postgres libpq parser rejects truncate",
            "postgres libpq parser decodes pgoutput",
            "postgres libpq poll resumes from durable checkpoint",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const source_effects_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/source_effects_test_root.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{"source effects"},
    });
    source_effects_tests.root_module.addImport("antfly_cancellation", antfly_imports.cancellation);
    const run_source_effects_tests = b.addRunArtifact(source_effects_tests);
    const source_control_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/metadata/source_control.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{ "source control", "source checkpoint authority" },
    });
    source_control_tests.root_module.addImport("antfly_local_sources", metadata_unit_baseline_mods[8].import_table.get("antfly_local_sources").?);
    const run_source_control_tests = b.addRunArtifact(source_control_tests);
    const source_delivery_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/metadata/source_delivery.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{ "delivery recovers", "delivery closing source" },
    });
    source_delivery_tests.root_module.addImport("antfly_local_sources", metadata_unit_baseline_mods[8].import_table.get("antfly_local_sources").?);
    const run_source_delivery_tests = b.addRunArtifact(source_delivery_tests);
    const source_control_storage_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "metadata source control", "metadata raft apply store snapshot key registry covers every durable projection class", "metadata raft apply store online merge phases persist exact attempt" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const source_control_service_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "source control requires its coordinated decoder floor", "metadata source scope HTTP" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const changefeed_control_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/metadata/changefeed_control.zig"), .target = target, .optimize = optimize }),
    });
    const run_changefeed_control_tests = b.addRunArtifact(changefeed_control_tests);
    const changefeed_delivery_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/metadata/changefeed_delivery.zig"), .target = target, .optimize = optimize }),
        .filters = &.{"feed delivery"},
    });
    const run_changefeed_delivery_tests = b.addRunArtifact(changefeed_delivery_tests);
    const changefeed_projection_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/common/changefeed_projection.zig"), .target = target, .optimize = optimize }),
        .filters = &.{"feed projection"},
    });
    const run_changefeed_projection_tests = b.addRunArtifact(changefeed_projection_tests);
    const changefeed_projection_cursor_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/metadata/changefeed_projection_cursor.zig"), .target = target, .optimize = optimize }),
        .filters = &.{"projection continuation"},
    });
    const run_changefeed_projection_cursor_tests = b.addRunArtifact(changefeed_projection_cursor_tests);
    const changefeed_json_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/metadata/changefeed_json.zig"), .target = target, .optimize = optimize }),
        .filters = &.{"feed JSON"},
    });
    const run_changefeed_json_tests = b.addRunArtifact(changefeed_json_tests);
    const pgoutput_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/pgwire/replication_commands.zig"), .target = target, .optimize = optimize }),
    });
    const run_pgoutput_tests = b.addRunArtifact(pgoutput_tests);
    const pg_spool_codec_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/pg_spool_codec_test_root.zig"), .target = target, .optimize = optimize }),
    });
    const run_pg_spool_codec_tests = b.addRunArtifact(pg_spool_codec_tests);
    const pg_spool_artifact_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/pg_spool_artifact_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, pg_spool_artifact_mod, true);
    pg_spool_artifact_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const pg_spool_artifact_tests = b.addTest(.{
        .root_module = pg_spool_artifact_mod,
        .filters = &.{"pg spool artifact"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_pg_spool_artifact_tests = addFilteredTestRunArtifact(b, pg_spool_artifact_tests);
    const pg_spool_step = b.step("pg-spool-test", "Verify bounded committed spooling, authenticated seeks and durable artifact reopen");
    pg_spool_step.dependOn(&run_pg_spool_codec_tests.step);
    pg_spool_step.dependOn(&run_pg_spool_artifact_tests.step);

    const pg_spool_stream_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/pg_spool_stream_test_root.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, pg_spool_stream_mod, true);
    pg_spool_stream_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const pg_spool_stream_tests = b.addTest(.{ .root_module = pg_spool_stream_mod, .filters = &.{"pg spool stream"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_pg_spool_stream_tests = addFilteredTestRunArtifact(b, pg_spool_stream_tests);
    b.step("pg-spool-stream-test", "Verify retained spool delivery and metadata feedback over CopyBoth").dependOn(&run_pg_spool_stream_tests.step);

    const pgoutput_step = b.step("pgoutput-test", "Verify pgoutput v1 encoding, feedback framing and replication command negotiation");
    pgoutput_step.dependOn(&run_pgoutput_tests.step);

    const history_control_entry_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/history_control_entry_test_root.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, history_control_entry_mod, true);
    history_control_entry_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const history_control_entry_tests = b.addTest(.{ .root_module = history_control_entry_mod, .filters = &.{ "history control entry", "source producer closure entry", "source legacy terminal", "source legacy inventory", "source producer closure ingress", "source producer control", "history root control outcome", "history root control driver", "history root control observation", "history root discovery", "history page ingress", "history feed metadata port", "raft batch", "raft protocol barrier", "ordered artifact merge adoption" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const source_plan_entry_tests = b.addTest(.{ .root_module = history_control_entry_mod, .filters = &.{"source plan entry"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("source-plan-entry-test", "Verify activated frozen-owner source plan Raft envelopes").dependOn(&b.addRunArtifact(source_plan_entry_tests).step);
    const source_scope_entry_tests = b.addTest(.{ .root_module = history_control_entry_mod, .filters = &.{"source scope entry"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("source-scope-entry-test", "Verify activated native source-scope control envelopes").dependOn(&b.addRunArtifact(source_scope_entry_tests).step);
    const source_scope_control_wire_tests = b.addTest(.{ .root_module = history_control_entry_mod, .filters = &.{ "source scope control wire", "source scope control ingress" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("source-scope-control-wire-test", "Verify correlated source lifecycle submit and recovery contracts").dependOn(&b.addRunArtifact(source_scope_control_wire_tests).step);
    const source_retirement_authority_tests = b.addTest(.{ .root_module = history_control_entry_mod, .filters = &.{"source scope retirement authority"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("source-retirement-authority-test", "Verify independently read coordinator ABORT and owned retirement commands").dependOn(&b.addRunArtifact(source_retirement_authority_tests).step);
    const run_history_control_entry_tests = b.addRunArtifact(history_control_entry_tests);
    b.step("history-control-entry-test", "Verify bounded fail-closed ordered retention envelopes").dependOn(&run_history_control_entry_tests.step);
    const completion_plan_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/completion_plan_test_root.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, completion_plan_mod, true);
    completion_plan_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const completion_plan_tests = b.addTest(.{ .root_module = completion_plan_mod, .filters = &.{"completion frozen plan"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_completion_plan_tests = b.addRunArtifact(completion_plan_tests);
    b.step("completion-frozen-plan-test", "Verify owned frozen completion artifacts without current routing or schema").dependOn(&run_completion_plan_tests.step);
    const source_completion_recovery_tests = b.addTest(.{ .root_module = completion_plan_mod, .filters = &.{ "completion frozen plan discovery", "data raft ordered history completion recovery" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_source_completion_recovery_tests = b.addRunArtifact(source_completion_recovery_tests);
    run_source_completion_recovery_tests.addArgs(&.{ "--suite-filter", "data raft ordered history completion recovery" });
    b.step("source-completion-recovery-test", "Verify receipt-bound source completion and retained two-owner recovery").dependOn(&run_source_completion_recovery_tests.step);
    const source_plan_wire_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage/source_plan_wire.zig"), .target = target, .optimize = optimize });
    const source_plan_wire_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = source_plan_wire_mod });
    const run_source_plan_wire_tests = b.addRunArtifact(source_plan_wire_tests);
    b.step("source-plan-wire-test", "Verify bounded binary-safe source plan command ownership and strict decoding").dependOn(&run_source_plan_wire_tests.step);
    const source_plan_storage_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage/source_plan_storage.zig"), .target = target, .optimize = optimize });
    const source_plan_storage_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = source_plan_storage_mod });
    const run_source_plan_storage_tests = b.addRunArtifact(source_plan_storage_tests);
    b.step("source-plan-storage-test", "Verify bounded native source artifacts, seal cuts and explicit reclamation fences").dependOn(&run_source_plan_storage_tests.step);
    const transaction_completion_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage/committed_frame.zig"), .target = target, .optimize = optimize });
    const transaction_completion_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = transaction_completion_mod });
    const run_transaction_completion_tests = b.addRunArtifact(transaction_completion_tests);
    b.step("transaction-completion-test", "Verify frozen distributed completion evidence and committed frame contracts").dependOn(&run_transaction_completion_tests.step);
    const successor_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[2],
        .filters = &.{ "metadata.quepaxa_successor_reconciliation.", "QuePaxa merge recovery", "file checkpoint preserves metadata snapshot" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("quepaxa-successor-reconciliation-test", "Verify QuePaxa learner transfer, range recovery and successor retries").dependOn(&b.addRunArtifact(successor_tests).step);
    const feed_metadata_transport_tests = b.addTest(.{ .root_module = metadata_unit_baseline_mods[1], .filters = &.{ "metadata changefeed state transport", "metadata pg publication transport", "metadata linearizable head uses the fenced source operation" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_feed_metadata_transport_tests = b.addRunArtifact(feed_metadata_transport_tests);
    b.step("changefeed-metadata-transport-test", "Verify private metadata feed state transport and uncertain mutation boundaries").dependOn(&run_feed_metadata_transport_tests.step);

    const changefeed_storage_tests = b.addTest(.{ .root_module = metadata_unit_baseline_mods[8], .filters = &.{ "metadata changefeed control", "metadata raft apply store snapshot key registry covers every durable projection class" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_changefeed_storage_tests = b.addRunArtifact(changefeed_storage_tests);
    const changefeed_service_tests = b.addTest(.{ .root_module = metadata_unit_baseline_mods[1], .filters = &.{ "changefeed control requires its coordinated decoder floor", "changefeed control expiry applies", "relation reconciliation worker activates and publishes verified roots", "metadata http service catalog cache is independent" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_changefeed_service_tests = b.addRunArtifact(changefeed_service_tests);
    const changefeed_control_step = b.step("changefeed-control-test", "Verify durable feed ACK windows, bootstrap lifecycle and metadata recovery");
    changefeed_control_step.dependOn(&run_changefeed_control_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_delivery_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_projection_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_projection_cursor_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_json_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_storage_tests.step);
    changefeed_control_step.dependOn(&run_changefeed_service_tests.step);
    const source_control_step = b.step("source-control-test", "Verify durable source reservations, receipt frontiers and metadata recovery");
    const run_source_control_storage_tests = b.addRunArtifact(source_control_storage_tests);
    const run_source_control_service_tests = b.addRunArtifact(source_control_service_tests);
    const source_scope_control_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage/source_scope_rebind_test.zig"), .target = target, .optimize = optimize });
    const source_scope_control_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = source_scope_control_mod });
    source_control_step.dependOn(&b.addRunArtifact(source_scope_control_tests).step);
    const source_scope_wire_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/metadata/source_scope_wire.zig"),
        .target = target,
        .optimize = optimize,
    }), .filters = &.{"metadata source scope wire"} });
    source_scope_wire_tests.root_module.addImport("antfly_local_sources", metadata_unit_baseline_mods[8].import_table.get("antfly_local_sources").?);
    const run_source_scope_wire_tests = b.addRunArtifact(source_scope_wire_tests);
    source_control_step.dependOn(&run_source_scope_wire_tests.step);
    b.step("source-scope-metadata-wire-test", "Verify bounded and correlated metadata lifecycle captures").dependOn(&run_source_scope_wire_tests.step);
    source_control_step.dependOn(&run_source_control_tests.step);
    source_control_step.dependOn(&run_source_delivery_tests.step);
    source_control_step.dependOn(&run_source_control_storage_tests.step);
    source_control_step.dependOn(&run_source_control_service_tests.step);
    const source_transaction_step = b.step("source-transaction-test", "Verify shared source envelopes and complete CDC transaction checkpoints");
    const run_source_transaction_tests = b.addRunArtifact(source_transaction_tests);
    source_transaction_step.dependOn(&run_source_transaction_tests.step);
    source_transaction_step.dependOn(&run_source_effects_tests.step);
    source_transaction_step.dependOn(&b.addRunArtifact(replication_transaction_tests).step);
    const media_status_step = b.step("antfly-media-status-test", "Verify output counters and rolling runtime status profiles");
    const sql_notification_decoder_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{"SQL notification decoder"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_notification_decoder_run = addFilteredTestRunArtifact(b, sql_notification_decoder_tests);
    sql_notification_decoder_run.addArg("--require-no-skips");
    b.step("antfly-sql-notification-decoder-test", "Qualify notification capability barriers without parsing SQL payloads").dependOn(&sql_notification_decoder_run.step);
    const sql_notification_storage_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"SQL prepared transaction notification queue"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_notification_storage_run = addFilteredTestRunArtifact(b, sql_notification_storage_tests);
    sql_notification_storage_run.addArg("--require-no-skips");
    b.step("antfly-sql-notification-storage-test", "Qualify notification WAL atomicity and installed metadata snapshots").dependOn(&sql_notification_storage_run.step);
    const sql_command_fence_native_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "SQL command fence", "sequence catalog allocator commands" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_command_fence_decoder_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{"SQL command fence decoder"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_command_fence_step = b.step("antfly-sql-command-fence-test", "Verify fenced metadata effects, native cold replay, bounded eviction and transport identity binding");
    const sql_command_fence_native_run = addFilteredTestRunArtifact(b, sql_command_fence_native_tests);
    sql_command_fence_native_run.addArg("--require-no-skips");
    const sql_command_fence_inventory = b.addRunArtifact(sql_command_fence_native_tests);
    sql_command_fence_inventory.addArg("--list-tests");
    const sql_command_fence_audit = b.addSystemCommand(&.{"python3"});
    sql_command_fence_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "SQL command fence catalog hashing streams large canonical definitions with zero heap allocation",
        "SQL command fence view journal serialization binds definitions and rejects mixed envelopes",
        "SQL command fence relation packets bind full records and annotation epoch policy without heap hashing",
        "SQL command fence catalog identity binds the whole prepared command without duplicating intent",
        "SQL command fence catalog preparation cannot silently rebind a prepared native command",
        "SQL command fence ordinary catalog DDL journals exact topology outcomes across cold replicas and eviction",
        "SQL command fence guards native catalog and counter effects through cold replay and bounded eviction",
        "SQL command fence remains bound to the authenticated internal HTTP body",
        "SQL command fence catalog preparation preserves definite naming diagnostics before submission",
        "SQL command fence binds forwarded identities and rejects substitution and unjournaled mutations",
        "sequence catalog allocator commands preserve catalog epochs and exact bounded cold outcomes",
    }) |required| sql_command_fence_audit.addArgs(&.{ "--filter", required });
    sql_command_fence_audit.addArg("--inventory");
    sql_command_fence_audit.addFileArg2(sql_command_fence_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_command_fence_native_run.step.dependOn(&sql_command_fence_audit.step);
    sql_command_fence_step.dependOn(&sql_command_fence_native_run.step);
    const sql_command_fence_decoder_run = addFilteredTestRunArtifact(b, sql_command_fence_decoder_tests);
    sql_command_fence_decoder_run.addArg("--require-no-skips");
    sql_command_fence_step.dependOn(&sql_command_fence_decoder_run.step);

    const cypher_owner_readiness = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[8], .filters = &.{ "selected owner readiness", "system catalog baseline resumes after snapshot and activates atomically before sparse updates" } });
    const cypher_owner_readiness_step = b.step("cypher-owner-readiness-test", "Verify compact selected-owner report and namespace readiness");
    cypher_owner_readiness_step.dependOn(&b.addRunArtifact(cypher_owner_readiness).step);
    const cypher_owner_transitions = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[1], .filters = &.{ "selected owner readiness transition index", "catalog projection" } });
    cypher_owner_readiness_step.dependOn(&b.addRunArtifact(cypher_owner_transitions).step);
    const cypher_metadata_frames = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"metadata durable job state and transaction sessions retain distinct command frames"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-metadata-frame-test", "Verify graph session and SQL completion command compatibility")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_metadata_frames).step);
    const metadata_sql_sessions = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[4],
        .filters = &.{ "metadata server can expose admin listener endpoints", "metadata SQL session routing" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-sql-sessions-test", "Verify persistent metadata API sessions and issuer routing")
        .dependOn(&addFilteredTestRunArtifact(b, metadata_sql_sessions).step);
    const metadata_sql_submission = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "SQL pgwire native metadata", "resolver comparison requires", "system catalog relation replacement preserves private grants", "table definition stamp distinguishes rejection", "metadata proposal receipt survives a post-acceptance dispatch failure" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-sql-submission-test", "Verify SQL metadata submission evidence and RPC outcomes")
        .dependOn(&addFilteredTestRunArtifact(b, metadata_sql_submission).step);
    const media_status_owners = [_]*std.Build.Module{ metadata_unit_baseline_mods[8], metadata_unit_baseline_mods[2], api_http_runtime_test_mod };
    const media_status_filters = [_][]const []const u8{ &.{"runtime status"}, &.{"runtime status output counters"}, &.{ "runtime status media output counters", "index encoders expose local shard runtime status" } };
    for (media_status_owners, media_status_filters) |owner, filters| {
        const tests = b.addTest(.{ .root_module = owner, .filters = filters, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
        media_status_step.dependOn(&addFilteredTestRunArtifact(b, tests).step);
    }
    const initial_fk_admission_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[metadata_unit_baseline_mods.len - 1],
        .filters = &.{ "initial self FK reserves one hidden child owner", "initial FK counter effects stay hidden", "initial FK counter cancellation", "initial FK copied definitions", "initial FK copied counters", "sequence definition leases", "initial self FK resumes the second hidden range", "FK generation publication initial create reserves hidden identity", "generation lock freezes the table cut while initial support permits exact schema retirement", "native initial support finalization requires current bound root", "initial partial support begin survives restart", "initial MATCH PARTIAL publication pins parent witness support", "initial FK root generation", "canceled hidden reservation permits only exact tagged placement removal", "hosted initial FK retirement", "initial FK retirement ACK signature", "retirement ACK validates exact canceled work", "initial child root receipt", "initial child physical attestation", "initial child ML-DSA policy survives Raft snapshots", "store root enrollment proof" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_resolver_activation_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[6],
        .filters = &.{"target index reconciliation"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_resolver_activation_run = addFilteredTestRunArtifact(b, graph_resolver_activation_tests);
    const graph_resolver_activation_step = b.step("antfly-graph-resolver-activation-test", "Verify targeted graph index resolver activation, repair admission and sibling isolation");
    graph_resolver_activation_step.dependOn(&graph_resolver_activation_run.step);
    const initial_fk_admission_step = b.step("antfly-metadata-initial-fk-admission-test", "Run initial-FK preflight and stale-begin metadata fault regressions");
    initial_fk_admission_step.dependOn(&addFilteredTestRunArtifact(b, initial_fk_admission_tests).step);
    const placement_planner_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[5],
        .filters = &.{"metadata.placement_planner."},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-placement-planner-test", "Verify initial placement, balancing and membership repair").dependOn(&addFilteredTestRunArtifact(b, placement_planner_tests).step);
    const hidden_quepaxa_placement_filters = &.{ "reserves hidden identity for QuePaxa placement", "native Raft return placement requires its approved plan", "native Raft return cutover atomically replaces placement", "metadata raft apply store QuePaxa repair reaches the last pool on a bounded page", "native Raft return identity keeps mount admission" };
    const hidden_quepaxa_placement_tests = b.addTest(.{
        .root_module = initial_fk_admission_tests.root_module,
        .filters = hidden_quepaxa_placement_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const hidden_quepaxa_placement_run = addFilteredTestRunArtifactWithRuntimeFilters(b, hidden_quepaxa_placement_tests, hidden_quepaxa_placement_filters);
    hidden_quepaxa_placement_run.addArg("--require-no-skips");
    b.step("quepaxa-hidden-fk-placement-test", "Verify private QuePaxa placement admission and recovery").dependOn(&hidden_quepaxa_placement_run.step);
    const initial_counter_run = addFilteredTestRunArtifactWithRuntimeFilters(b, initial_fk_admission_tests, &.{ "initial FK counter effects stay hidden", "initial FK counter cancellation" });
    initial_counter_run.addArg("--require-no-skips");
    b.step("antfly-metadata-initial-counter-test", "Verify atomic initial FK/counter visibility cancellation and cold namespace ownership").dependOn(&initial_counter_run.step);

    const initial_copy_run = addFilteredTestRunArtifactWithRuntimeFilters(b, initial_fk_admission_tests, &.{"initial FK copied definitions"});
    initial_copy_run.addArg("--require-no-skips");
    b.step("antfly-metadata-initial-copy-test", "Verify guarded LIKE source and annotation publication through real cold owners").dependOn(&initial_copy_run.step);

    const copied_counter_run = addFilteredTestRunArtifactWithRuntimeFilters(b, initial_fk_admission_tests, &.{ "initial FK copied counters", "sequence definition leases" });
    copied_counter_run.addArg("--require-no-skips");
    b.step("antfly-metadata-copied-counter-test", "Verify copied counter publication cancellation shared leases and cold integrity").dependOn(&copied_counter_run.step);

    const initial_fk_placement_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[0],
        .filters = &.{"hidden initial FK owner receives placement"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    initial_fk_admission_step.dependOn(&addFilteredTestRunArtifact(b, initial_fk_placement_tests).step);

    const store_observer_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[2],
        .filters = &.{"store observer "},
    });
    b.step("antfly-store-observer-test", "Run store report admission, fencing, and ownership regressions").dependOn(&b.addRunArtifact(store_observer_tests).step);

    // Committed alias tests use the metadata persistence owner, including its
    // kernel-owned WAL; the lean coordinator target has no such provider.
    const alias_raft_filters: []const []const u8 = &.{ "metadata alias", "index alias Raft admission", "index alias lifecycle presence" };
    const alias_raft_tests = b.addTest(.{
        .name = "index-alias-raft-tests",
        .root_module = metadata_unit_baseline_mods[8],
        .filters = alias_raft_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-index-alias-raft-test", "Verify committed alias rejection and durable store-admission indexes")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, alias_raft_tests, alias_raft_filters).step);
    const alias_metadata_http_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{"index alias"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-index-alias-metadata-http-test", "Verify alias preflight conflicts across metadata HTTP routes and forwarding")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, alias_metadata_http_tests, &.{"index alias"}).step);
    const system_catalog_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "system catalog", "catalog rename", "catalog names", "metadata raft apply store projects backup restore bootstrap source in placement intents" },
    });
    const replication_catalog_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "SQL logical replication native catalog", "SQL logical replication membership", "SQL logical replication capture receipts", "SQL logical replication installation", "SQL logical replication publisher schema", "SQL retained snapshot exports", "logical walsender", "pgoutput", "logical publisher", "CDC initialization metadata", "subscription native transaction admission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const replication_catalog_run = addFilteredTestRunArtifact(b, replication_catalog_tests);
    replication_catalog_run.addArg("--require-no-skips");
    b.step("antfly-sql-replication-catalog-test", "Verify logical replication catalog identity, placement and cold retention").dependOn(&replication_catalog_run.step);
    const relation_namespace_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "system catalog relation namespace transaction", "system catalog restore reconciliation", "relation mutation ownership" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("system-catalog-relation-store-test", "Verify namespace and schema transaction rollback and restart")
        .dependOn(&addFilteredTestRunArtifact(b, relation_namespace_tests).step);
    const index_publication_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "relational index publication", "snapshot key registry", "system catalog schema reader table snapshot protects marked definitions", "native restore manifest requirement survives snapshot recovery", "CDC initialization metadata", "initial child ML-DSA policy survives Raft snapshots", "initial child root receipt requires enrollment" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const index_publication_run = addFilteredTestRunArtifact(b, index_publication_tests);
    const index_publication_step = b.step("antfly-relational-index-publication-test", "Verify immutable UNIQUE plans, durable admission, namespace rollback and recovery faults");
    index_publication_step.dependOn(&index_publication_run.step);
    const index_publication_barrier_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{
            "relational index publication admission requires its own coordinated decoder floor",
            "source receipt admission preserves",
            "logical collection admission preserves",
            "catalog receipt activation binds",
            "catalog root control observes",
            "SQL logical replication capture receipts",
            "SQL logical replication installation waits",
            "relational index publication and other enrolled proof policies",
            "FK generation proof decoder",
            "native FK layout retirement",
            "SQL relation lifetime FK receipts bind actual native position descriptor and enrolled signer",
            "SQL native runtime reports preserve catalog projection",
            "prepared transition framing reserves",
            "metadata table topology protocol preserves ML-DSA",
            "store root enrollment activates the newest supported proof policy",
            "store root enrollment proof binds",
            "store root enrollment authenticates",
            "PQ enrollment verifies both signers",
            "relational index publication hybrid proof",
            "relational index publication adapters delegate cryptography",
            "store root PQ migration pins authority",
            "metadata HA proof policy keeps protected checkpoints",
            "store root attestation",
            "initial child ML-DSA policy survives Raft snapshots",
            "initial child root receipt requires enrollment",
            "managed table file initial cohort checks enrolled voter keys",
            "managed table file acknowledgment authenticates",
            "SQL relation boot proof",
            "SQL relation lifetime native restore acceptance",
            "SQL native image attempts durably",
            "SQL native restore terminal delivery",
            "SQL relation boot requires complete recovery and fallible clean shutdown proof",
            "initial FK retirement ACK signature",
            "hosted initial FK retirement page signature",
            "retirement ACK validates exact canceled work",
            "detached proof families preserve wire domains",
            "relational index publication native reporter registration binds identity",
            "system catalog schema validation inspects framed manifests",
            "schema validation attestation",
            "schema validation command fence",
            "schema validation publication binds the SQL command",
            "CDC initialization attestation",
            "CDC initialization metadata",
            "initial child physical attestation",
            "native primary readiness commits exact enrolled voters",
            "QuePaxa restore topology admits audience bindings",
            "QuePaxa native relation decoder activation",
            "QuePaxa proof decoder advertisement",
            "QuePaxa split vector registration",
            "QuePaxa scoped index admission",
            "scoped index admission checks signed native settlement",
            "scoped index admission requires its decoder",
            "system catalog schema reader publication durable activation guards ordinary appends",
            "SELinux approvals and authority updates require the ML-DSA-87 decoder",
            "SELinux snapshot installation preserves the authority epoch after withdrawal",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const proof_policy_run = addFilteredTestRunArtifact(b, index_publication_barrier_tests);
    index_publication_step.dependOn(&proof_policy_run.step);
    b.step("antfly-metadata-proof-policy-test", "Verify hybrid enrollment, historical proof admission and decoder requirements")
        .dependOn(&proof_policy_run.step);
    // Exercise the durable receipt and recovery fixtures without linking
    // production inference and storage owners from the broad metadata suite.
    const index_proof_mod = b.createModule(.{
        .root_source_file = metadata_unit_baseline_mods[8].root_source_file,
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, index_proof_mod, true);
    index_proof_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const index_proof_tests = b.addTest(.{
        .root_module = index_proof_mod,
        .filters = &.{
            "relational index publication SQL command fence",
            "relational index publication admission fences stale SQL commands",
            "relational index publication reader pair joins",
            "metadata raft apply store topology activation survives snapshots and fences membership",
            "relational index publication signs and retains a QuePaxa prefix",
            "relational index publication signatures bind owner authority",
            "relational index publication authenticated owner ACKs",
            "relational index publication native reporter retirement bounds every commit",
            "relational index publication snapshot key registry requires the QuePaxa delivery decoder",
            "relational index publication snapshot decoder checks",
            "relational index publication hybrid proof policy follows",
        },
        .test_runner = index_publication_tests.test_runner,
    });
    const index_proof_run = b.addRunArtifact(index_proof_tests);
    index_proof_run.addArg("--require-no-skips");
    b.step("antfly-index-proof-recovery-test", "Verify index owner, delivery and consumption policy across decoder activation")
        .dependOn(&index_proof_run.step);
    const index_owner_ack_http_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "relational index publication ACK", "system catalog read identity" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const index_owner_ack_step = b.step("antfly-relational-index-ack-test", "Verify authenticated index owner receipt submission and exact ambiguous-outcome observation");
    index_owner_ack_step.dependOn(&index_publication_run.step);
    index_owner_ack_step.dependOn(&addFilteredTestRunArtifact(b, index_owner_ack_http_tests).step);
    const owner_authority_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "runtime status", "store observer durable projection includes", "relational index publication authenticated owner ACKs", "store root attestation", "schema validation attestation" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const index_worker_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"relational index publication scheduler"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-relational-index-worker-test", "Verify index owner retry isolation, fencing and recovery")
        .dependOn(&addFilteredTestRunArtifact(b, index_worker_tests).step);

    const owner_authority_step = b.step("antfly-native-owner-authority-test", "Verify durable source observations, wire profiles and root receipt authority");
    const table_retirement_manifest_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "table retirement manifest", "initial FK copied counters borrow SERIAL", "generation replacement authorization preflight" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const table_retirement_manifest_run = addFilteredTestRunArtifact(b, table_retirement_manifest_tests);
    table_retirement_manifest_run.addArg("--require-no-skips");
    b.step("antfly-table-retirement-manifest-test", "Verify exact FK, counter and view effects, owned canonical manifests and read-only capture")
        .dependOn(&table_retirement_manifest_run.step);
    const incoming_fk_directory_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "incoming FK directory", "relational integrity metadata drop is fenced" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const incoming_fk_directory_run = addFilteredTestRunArtifact(b, incoming_fk_directory_tests);
    incoming_fk_directory_run.addArg("--require-no-skips");
    b.step("antfly-incoming-fk-directory-test", "Verify transactional FK dependency lookup, retained layouts and cold native recovery")
        .dependOn(&incoming_fk_directory_run.step);
    const restore_parent_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "relational integrity restore staging reserves external parent", "relational integrity restore staging fences incoming dependency admission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const restore_parent_run = addFilteredTestRunArtifact(b, restore_parent_tests);
    restore_parent_run.addArg("--require-no-skips");
    b.step("antfly-metadata-restore-parent-test", "Verify restore parent reservation, dependency exclusion and exact publication proofs")
        .dependOn(&restore_parent_run.step);
    const schema_publication_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "schema validation publication", "table lifecycle lock", "relational integrity restore staging reserves external parent", "relational integrity restore staging fences incoming dependency admission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const schema_publication_run = addFilteredTestRunArtifact(b, schema_publication_tests);
    schema_publication_run.addArg("--require-no-skips");
    const schema_publication_step = b.step("antfly-schema-validation-publication-test", "Verify compact all-owner validation, install, publication and terminal barriers");
    schema_publication_step.dependOn(&schema_publication_run.step);
    const schema_publication_service_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "schema validation publication", "table lifecycle lock", "relational integrity restore staging reserves external parent", "relational integrity restore staging fences incoming dependency admission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const schema_publication_service_run = addFilteredTestRunArtifact(b, schema_publication_service_tests);
    schema_publication_service_run.addArg("--require-no-skips");
    schema_publication_step.dependOn(&schema_publication_service_run.step);
    const domain_schema_publication_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"schema validation publication domain NOT NULL"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const domain_schema_publication_run = addFilteredTestRunArtifact(b, domain_schema_publication_tests);
    domain_schema_publication_run.addArg("--require-no-skips");
    b.step("antfly-schema-validation-domain-epoch-test", "Verify durable domain epoch cohorts, cancellation and every publication fault").dependOn(&domain_schema_publication_run.step);
    owner_authority_step.dependOn(&addFilteredTestRunArtifact(b, owner_authority_tests).step);
    const owner_authority_service_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "runtime status source authority", "runtime status exposes only released compatibility profiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    owner_authority_step.dependOn(&addFilteredTestRunArtifact(b, owner_authority_service_tests).step);
    const lifecycle_lock_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "table lifecycle lock", "generation lock freezes the table cut", "index build lock freezes the table cut" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const lifecycle_lock_run = addFilteredTestRunArtifact(b, lifecycle_lock_tests);
    b.step("antfly-table-lifecycle-lock-test", "Verify shared FK/index table locks and metadata writer exclusion")
        .dependOn(&lifecycle_lock_run.step);
    const index_candidate_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"relational index candidate"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const index_candidate_run = addFilteredTestRunArtifact(b, index_candidate_tests);
    b.step("antfly-relational-index-candidate-test", "Verify independent private UNIQUE schema and catalog candidates")
        .dependOn(&index_candidate_run.step);
    const fk_name_admission_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "self-FK generation plan binds both roles", "system catalog relation namespace transaction FK generation publication begins durably", "system catalog relation namespace transaction activated generated FK begin", "FK generation publication catalog", "system catalog FK column publication" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-fk-generated-name-admission-test", "Verify FK generated-name plan digests, recovery and atomic lower-capability nonadmission")
        .dependOn(&addFilteredTestRunArtifact(b, fk_name_admission_tests).step);
    const checks_identity_decoder_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "system catalog CHECK identity decoder barrier", "system catalog USING rewrite decoder" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-checks-catalog-identity-test", "Verify CHECK-aware FK metadata admission and owner ACK decoder barriers")
        .dependOn(&addFilteredTestRunArtifact(b, checks_identity_decoder_tests).step);
    const rewrite_name_admission_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/metadata_rewrite_name_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, rewrite_name_admission_mod, true);
    const rewrite_name_admission_tests = b.addTest(.{
        .root_module = rewrite_name_admission_mod,
        .filters = &.{ "relational integrity restore staging rewrite intent binds original schema source pin and immutable target", "metadata raft apply store generated primary rewrite cannot reserve names or jobs below capability", "system catalog relation namespace transaction generated addition races publish and recover under activated occupancy", "metadata raft apply store activated primary rewrite" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-rewrite-generated-name-admission-test", "Verify primary-key rewrite naming guard recovery and frozen intent binding")
        .dependOn(&addFilteredTestRunArtifact(b, rewrite_name_admission_tests).step);
    const relation_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/metadata_relation_reconciliation_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, relation_test_mod, true);
    const relation_command_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = relation_test_mod,
        .filters = &.{"metadata.relation_reconciliation_command.test."},
    });
    b.step("system-catalog-reconciliation-command-test", "Verify bounded catalog control framing and decoder/activation floors")
        .dependOn(&b.addRunArtifact(relation_command_tests).step);
    const relation_worker_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = relation_test_mod,
        .filters = &.{"metadata.relation_reconciliation_worker.test."},
    });
    b.step("system-catalog-reconciliation-worker-test", "Verify bounded publication preparation and capability-preserving coordinator scheduling")
        .dependOn(&b.addRunArtifact(relation_worker_tests).step);
    const relation_coordinator_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "relational topology admission rejects lifecycle proposals before encoding", "relation reconciliation worker", "relation mutation admission", "table definition stamp distinguishes rejection", "system catalog relation replacement", "system catalog hidden FK prepare preserves definite naming diagnostics", "metadata http client surfaces typed rejection for forwarded table mutations only with non-admission proof", "metadata table topology protocol fences namespace writers" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-relation-coordinator-test", "Verify relation control and tracked-writer decoder admission")
        .dependOn(&addFilteredTestRunArtifact(b, relation_coordinator_tests).step);
    const naming_coordinator_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "relational topology admission rejects lifecycle proposals before encoding on mixed metadata versions", "system catalog hidden FK prepare preserves definite naming diagnostics" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-generated-name-coordinator-test", "Verify naming decoder barriers and definite read-only preparation diagnostics")
        .dependOn(&addFilteredTestRunArtifact(b, naming_coordinator_tests).step);
    const system_catalog_store_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "metadata raft apply store", "metadata replay", "system catalog", "row-policy publication", "metadata.table storage extension", "relational integrity restore staging", "FK generation publication", "policy definition command serializes", "standalone metadata" },
    });
    // These filters all include testInitialFkHiddenPlacement. Debug keeps
    // the catalog, cold owners and hybrid receipts in the same stack frame.
    if (optimize == .debug) {
        for ([_]*std.Build.Step.Compile{
            initial_fk_admission_tests,
            hidden_quepaxa_placement_tests,
            relation_namespace_tests,
            system_catalog_store_tests,
        }) |suite| suite.stack_size = 32 * 1024 * 1024;
    }
    const alias_receipt_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "standalone metadata HA preserves incremental jobs outbox recovery and full checkpoint authority", "metadata HA proof policy", "managed checkpoint proof floor survives standby replay", "CDC initialization metadata", "initial child ML-DSA policy survives Raft snapshots", "native restore manifest requirement survives snapshot recovery" },
    });
    b.step("antfly-index-alias-receipt-test", "Verify nonwaiting receipt reconciliation preserves durable publication authority")
        .dependOn(&b.addRunArtifact(alias_receipt_tests).step);
    const graph_authority_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[8], .filters = &.{"system catalog graph authority probes"} });
    b.step("antfly-graph-authority-probe-test", "Verify bounded graph binding authority across catalog replacement")
        .dependOn(&b.addRunArtifact(graph_authority_tests).step);
    const cypher_metadata_merge_filters = &.{
        "metadata durable job state and transaction sessions retain distinct command frames",
        "metadata session apply retains exact concurrent outcomes",
        "replicated session results survive a concurrent apply",
        "resolver curation namespace propagation snapshot registry retains document jobs and scheduling",
        "metadata durable job state snapshot retains scheduling quotas and group isolation",
    };
    const cypher_metadata_merge_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[8], .filters = cypher_metadata_merge_filters });
    b.step("cypher-metadata-merge-test", "Verify graph transaction frames coexist with resolver advancement and document job snapshots")
        .dependOn(&b.addRunArtifact(cypher_metadata_merge_tests).step);
    const document_owner_simulation_tests = b.addTest(.{ .root_module = antfly_test_mod, .filters = &.{"VOPR durable document owner"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("antfly-document-owner-simulation-test", "Replay document owner failure schedules on the shared VOPR durable lane").dependOn(&addFilteredTestRunArtifact(b, document_owner_simulation_tests).step);
    const document_owner_metadata_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "metadata durable job state", "metadata job state removal", "metadata raft apply store snapshot key registry", "system catalog merged service ownership preserves published main command identity" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-document-owner-metadata-test", "Verify authoritative document metadata CAS, replay and reopen").dependOn(&addFilteredTestRunArtifact(b, document_owner_metadata_tests).step);
    const memory_metadata_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[8], .filters = &.{"native memory ownership"} });
    const memory_metadata_step = b.step("memory-metadata-test", "Verify native service ownership through Raft and standalone restart");
    memory_metadata_step.dependOn(&b.addRunArtifact(memory_metadata_tests).step);
    const system_catalog_store_step = b.step("antfly-system-catalog-store-test", "Run catalog report persistence, snapshot, drain, and migration regressions");
    system_catalog_store_step.dependOn(&b.addRunArtifact(system_catalog_store_tests).step);
    const lake_catalog_step = b.step("antfly-lake-index-catalog-test", "Run durable native lake index generation framing and decoder admission contracts");
    for ([_]*std.Build.Module{ metadata_unit_baseline_mods[8], metadata_unit_baseline_mods[1] }) |module| {
        const tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = module, .filters = &.{ "metadata.lake index", "metadata.lake reader authority", "metadata raft apply store snapshot key registry", "lake lifecycle history records committed activation" } });
        lake_catalog_step.dependOn(&b.addRunArtifact(tests).step);
    }
    const system_catalog_projection_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "catalog projection", "catalog retained WAL replay", "system catalog forwarding retains", "privacy compact bindings" },
    });
    b.step("antfly-system-catalog-projection-test", "Run immutable catalog generation publication and retention regressions").dependOn(&b.addRunArtifact(system_catalog_projection_tests).step);
    const schema_finalization_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[0],
        .filters = &.{ "system catalog migration finalization", "schema migration" },
    });
    const run_schema_finalization = b.addRunArtifact(schema_finalization_tests);
    // Opt-in measurements must observe this invocation's environment and
    // execute fresh samples, even after the same tests ran without timing.
    run_schema_finalization.has_side_effects = true;
    b.step("antfly-system-catalog-finalization-test", "Run migration finalization and opt-in readiness workload").dependOn(&run_schema_finalization.step);
    const schema_progress_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[6],
        .filters = &.{ "system catalog schema progress", "runtime schema progress", "schema progress runtime coverage" },
    });
    b.step("antfly-system-catalog-progress-test", "Run schema migration readiness, acknowledged deltas, and opt-in collector workload").dependOn(&b.addRunArtifact(schema_progress_tests).step);
    const report_bench_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"store report workload benchmark"},
    });
    const admission_bench_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "store report workload benchmark selected admission", "store report workload benchmark reconciliation view" },
    });
    const run_report_bench = b.addRunArtifact(report_bench_tests);
    const run_admission_bench = b.addRunArtifact(admission_bench_tests);
    run_report_bench.has_side_effects = true;
    run_admission_bench.has_side_effects = true;
    // Compile both before either timed workload, and serialize measurements.
    run_report_bench.step.dependOn(&admission_bench_tests.step);
    run_admission_bench.step.dependOn(&run_report_bench.step);
    b.step("antfly-system-catalog-report-bench", "Run opt-in report apply, repair and selected admission workloads").dependOn(&run_admission_bench.step);
    // Keep credential-scope regressions inexpensive to repeat independently
    // of the broader catalog, DDL and linked runtime suites.
    const row_filter_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_row_filter_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, row_filter_test_mod, true);
    row_filter_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const row_filter_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = row_filter_test_mod,
        .filters = selectTestFilters(b, &.{ "auth row filter", "effective resolved row filter", "system catalog row filter", "system catalog projects only matching", "system catalog projection", "system catalog signed trusted principal", "system catalog SQL pgwire retained policies", "inherited row filters preserve large same-scope policy boundaries", "row filter scopes are conjunctive through api key layering", "row filter null api keys carry no durable restriction and single filters borrow", "usermgr roles inherit permissions and row filters" }),
    });
    b.step("antfly-row-filter-test", "Run credential row-filter scope, projection and retained-policy contracts")
        .dependOn(&b.addRunArtifact(row_filter_tests).step);

    const system_catalog_api_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "system catalog", "ordinary reads and writes distinguish absent policy from unavailable authority", "FK publication upgrade response excludes unknown mutation outcomes", "FK publication reports missing setting authority as service unavailable", "prepared query routing", "routing session pins every table", "metadata.table status encoder", "metadata.table detail encoder", "public table constraint lifecycle accepts explicit epoch zero" },
    });
    const system_catalog_api_step = b.step("antfly-system-catalog-api-test", "Run qualified catalog HTTP authorization and protocol tests");
    system_catalog_api_step.dependOn(&b.addRunArtifact(system_catalog_api_tests).step);
    const schema_submission_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "system catalog schema validation", "system catalog read identity avoids diagnostic inventories and fences replacement" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const schema_recovery_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/schema_validation_recovery_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, schema_recovery_mod, true);
    schema_recovery_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const schema_recovery_tests = b.addTest(.{
        .root_module = schema_recovery_mod,
        .filters = &.{"schema validation source outbox"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const schema_recovery_run = addFilteredTestRunArtifact(b, schema_recovery_tests);
    schema_recovery_run.addArg("--require-no-skips");
    const schema_recovery_inventory = b.addRunArtifact(schema_recovery_tests);
    schema_recovery_inventory.addArg("--list-tests");
    const schema_recovery_audit = b.addSystemCommand(&.{"python3"});
    schema_recovery_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "schema validation source outbox requires both signatures and the pinned root on recovery",
        "schema validation source outbox cold recovery preserves exact grant and never replays uncertainty",
        "schema validation source outbox retirement stays durable until release succeeds and bounds churn",
        "schema validation source outbox real client persists grants rearms proven nonsends and only reads uncertainty",
        "schema validation source outbox terminal cohorts discharge uncertainty and unlink outside guards across restart",
    }) |required| schema_recovery_audit.addArgs(&.{ "--filter", required });
    schema_recovery_audit.addArg("--inventory");
    schema_recovery_audit.addFileArg2(schema_recovery_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    schema_recovery_run.step.dependOn(&schema_recovery_audit.step);
    b.step("antfly-schema-validation-recovery-test", "Verify durable source intent, exact submission recovery and bounded retirement")
        .dependOn(&schema_recovery_run.step);
    const schema_submission_run = addFilteredTestRunArtifact(b, schema_submission_tests);
    schema_submission_run.addArg("--require-no-skips");
    const schema_submission_inventory = b.addRunArtifact(schema_submission_tests);
    schema_submission_inventory.addArg("--list-tests");
    const schema_submission_audit = b.addSystemCommand(&.{"python3"});
    schema_submission_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "system catalog schema validation binary submissions bind raw grants exact receipts and single attempt delivery",
        "system catalog schema validation client binds exact identity projection frames and negative replies",
        "system catalog schema validation submissions preflight once observe exact acceptance and never replay uncertainty",
        "system catalog schema validation receipts require narrow authority without proposing mutations",
        "system catalog schema validation owner reads require narrow authority and preserve binary projection",
        "system catalog schema validation reads bind projection and never serialize authority",
        "system catalog schema validation recovery token binds immutable metadata table and plan identity without granting authority",
        "system catalog schema validation admission waits for known nonsends with one prepared identity and never retries uncertainty",
        "system catalog schema validation admission preserves the submission budget and caller deadline",
        "system catalog schema validation observes late admission without replay and rejects foreign receipts",
        "system catalog schema validation administrative observations use the read transport without weakening authority",
        "system catalog read identity avoids diagnostic inventories and fences replacement",
    }) |required| schema_submission_audit.addArgs(&.{ "--filter", required });
    schema_submission_audit.addArg("--inventory");
    schema_submission_audit.addFileArg2(schema_submission_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    schema_submission_run.step.dependOn(&schema_submission_audit.step);
    b.step("antfly-schema-validation-submission-test", "Verify audited binary schema submissions, exact durable acceptance and grant isolation")
        .dependOn(&schema_submission_run.step);
    system_catalog_api_step.dependOn(&schema_submission_run.step);
    const ordinary_catalog_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"SQL catalog ordinary"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const ordinary_catalog_run = addFilteredTestRunArtifact(b, ordinary_catalog_tests);
    ordinary_catalog_run.addArg("--require-no-skips");
    const ordinary_catalog_inventory = b.addRunArtifact(ordinary_catalog_tests);
    ordinary_catalog_inventory.addArg("--list-tests");
    const ordinary_catalog_audit = b.addSystemCommand(&.{"python3"});
    ordinary_catalog_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "SQL catalog ordinary scoped evolution observes lost replies without replaying mutations",
        "SQL catalog ordinary decoder rejection requires a submission witness",
        "SQL catalog ordinary connectionless database creation returns a recoverable receipt",
        "SQL catalog ordinary typed table unknown admission recovers after cold reopen and executor fencing",
        "SQL catalog ordinary recovery rejects label substitution and current authorization revocation",
        "SQL catalog ordinary constrained create preserves activation receipts without result allocation after admission",
        "SQL catalog ordinary interrupted submission polls only a missing exact receipt within the read budget",
        "SQL catalog ordinary uncertain nonsend becomes definite rejection only after native executor fencing",
        "SQL catalog ordinary view lifecycle retains exact lost replies dependency closure and cold recovery",
        "SQL catalog ordinary view post effect failures abort publication and journal together",
        "SQL catalog ordinary view outcome decoder preserves object generations and rejects impossible completions",
        "SQL catalog ordinary schema and annotation commands retain exact outcomes across lost replies and cold reopen",
        "SQL catalog ordinary schema preparation waits for the complete route cut before any admission",
        "SQL catalog ordinary schema preparation retries owner readiness but never authorization or submission",
        "SQL catalog ordinary relation faults roll back all definition and annotation effects and retire definite refusals",
        "SQL catalog ordinary relation completion owns response identities before admission and preserves unknown recovery",
    }) |required| ordinary_catalog_audit.addArgs(&.{ "--filter", required });
    ordinary_catalog_audit.addArg("--inventory");
    ordinary_catalog_audit.addFileArg2(ordinary_catalog_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    ordinary_catalog_run.step.dependOn(&ordinary_catalog_audit.step);
    const ordinary_catalog_step = b.step("antfly-sql-catalog-recovery-test", "Verify authorized scoped DDL, native lost-reply recovery and label-bound public receipts");
    ordinary_catalog_step.dependOn(&ordinary_catalog_run.step);
    const sql_index_ddl_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = api_http_runtime_test_mod, .filters = &.{ "SQL catalog", "SQL index DDL", "SQL policy DDL", "SQL pgwire", "SQL rewrite response", "httpx SQL original nullability relaxation" } });
    const sql_command_producer_tests = b.addTest(.{
        .name = "sql-command-producer-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "pgwire notification", "SQL pgwire enrollment", "SQL pgwire DISCARD", "SQL command producer native", "SQL prepared native retirement", "SQL relation lifetime source outbox owns TEMP through discard generation failure and retired cleanup", "SQL execution lease borrowing", "HTTP connection", "HTTP sequence sessions", "SQL connection admission", "durable SQL session rejects duplicate savepoint ids", "durable SQL connection execution projection", "distributed txn session preserves numeric tokens" },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 28 else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_command_producer_run = addFilteredTestRunArtifact(b, sql_command_producer_tests);
    sql_command_producer_run.addArg("--require-no-skips");
    const sql_command_producer_inventory = b.addRunArtifact(sql_command_producer_tests);
    sql_command_producer_inventory.addArg("--list-tests");
    const sql_command_producer_audit = b.addSystemCommand(&.{"python3"});
    sql_command_producer_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "SQL relation lifetime source outbox owns TEMP through discard generation failure and retired cleanup",
        "SQL command producer native idle renewal during admission grants exactly one command",
        "SQL command producer native lost BEGIN and FINISH replies require the exact control record and work marker",
        "SQL command producer native lost BEGIN and FINISH replies recover without replay or a second TAKE",
        "SQL command producer native cleanup preserves one bounded live budget and an expired fallback",
        "SQL command producer native failure cleanup requires the exact participant control receipt",
        "SQL command producer native upkeep resumes after a changed session cut",
        "SQL command producer native begin observation cannot erase TEMP namespace cleanup ownership",
        "SQL command producer native cold recovery never replays SQL and retires bound scopes incrementally",
        "SQL command producer native shared facades preserve execution ownership lease renewal and admission recovery",
        "SQL command producer native connection GC retains uncertain owners and native fences prevent identity resurrection",
        "SQL command producer native supervisor uses existing authenticated transport without executing abandoned SQL",
        "SQL command producer native outbox aborts every staged write before WAL publication",
        "SQL command producer native providers must prove transaction-wide shared writer serialization",
        "SQL command producer native idle renewal during observation preserves one execution permit",
        "SQL command producer native finishing renewal during observation preserves one successor permit",
        "SQL command producer native idle facade handoff stages one command and cannot adopt ready or executing SQL",
        "SQL command producer native restarted process adopts a durable connection with its open transaction",
        "SQL command producer native orphaned connections retire through native fences without evaluating SQL",
        "SQL command producer native closure survives a delayed renewal after its outbox was superseded",
        "SQL command producer native retired sources preserve independent connection begin and terminal reconciliation",
        "SQL prepared native retirement resumes a lost rollback only for the sealed command",
        "SQL prepared native retirement bounds release work to one confirmed unadmitted command",
        "SQL command producer native scoped COMMIT survives every metadata delivery boundary and cold adoption",
        "SQL command producer native scoped rollback retains its durable abort and releases only transaction locks",
        "SQL command producer native scoped rollback checks the routed connection before releasing the command",
        "SQL command producer native advisory effect delivery is exact across cold lost replies and key spaces",
        "SQL command producer native completion cancels abandoned waiter across cold replies preserving prior session grants",
        "SQL command producer native advisory SQL pipeline uses real receipts and bound transaction scope",
        "SQL command producer native completion finishes abandoned unlock all quanta without releasing transaction grants",
        "SQL command producer native advisory contention avoids journal churn and hard deadlocks retain earlier grants",
        "SQL command producer native advisory complete overload matrix retains scopes through uncertain delivery",
        "SQL command producer native transaction savepoint projection retains monotone identities across cold rollback and release",
        "SQL command producer native savepoint publication atomically rewinds SQL and reparents locks through cold lost control replies",
        "SQL command producer native shared SQL savepoint adapter drains exact control without replaying SQL",
        "SQL command producer native ingress discovers one database enrolls exact owners and never reissues a body",
        "SQL command producer native ingress discovery is capability gated and cannot mix selectors or realms",
        "SQL command producer native ingress cancellation skips an untaken body without dropping existing session locks",
        "SQL connection admission liveness binds the exact command and cannot be renewed by a newer request",
        "SQL command producer native exact command heartbeat renews through cold lost replies and rejects replacement admissions",
        "SQL command producer native completion renews pending control without replaying SQL or dropping session grants",
        "SQL command producer native supervisor renews only live local owners and leaves expired sources fenced",
        "SQL command producer native DISCARD atomically resets resources with resumable unlock intent across cold faults",
        "SQL command producer native DISCARD settings adapter survives lost control replies and cancellation after reset",
        "SQL command producer native upkeep progresses with exhausted request concurrency and a blocked owner",
        "SQL command producer native enrolled HTTP requests own authority through cancellation and close",
        "SQL command producer native autocommit advisory reads lazily decide and release transaction grants",
        "SQL command producer native sealed execution fences completion before the connection marker across restart",
        "SQL connection admission publishes lease signals only to the exact live command",
        "durable SQL connection execution projection bounds reads and avoids unchanged writes",
        "durable SQL session rejects duplicate savepoint ids without double freeing overlays",
        "distributed txn session preserves numeric tokens across staging savepoints and durable recovery",
    }) |required| sql_command_producer_audit.addArgs(&.{ "--filter", required });
    sql_command_producer_audit.addArg("--inventory");
    sql_command_producer_audit.addFileArg2(sql_command_producer_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_command_producer_run.step.dependOn(&sql_command_producer_audit.step);
    b.step("antfly-sql-command-producer-test", "Qualify durable SQL source permits, exact control delivery and native cold retirement")
        .dependOn(&sql_command_producer_run.step);
    const managed_relation_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{
            "api.sql.execution.managed_relation.",
            "pgwire protected grouped keys spill",
            "SQL lake statement wrapper preserves",
            "SQL pgwire mixed prepared statements",
            "SQL pgwire warm catalog probe",
            "SQL pgwire credential snapshot",
            "managed coordinator retries only writes proven to have no effect",
            "managed relational range stream",
            "httpx managed replica rotation requires an admin",
            "HTTP managed public document lookup and batch",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const managed_relation_run = addCuratedTestRunArtifact(b, managed_relation_tests, managed_relation_tests.filters);
    managed_relation_run.addArg("--require-no-skips");
    b.step("antfly-sql-managed-relation-test", "Verify managed SQL projection grants, pgcrypto operands and protected row materialization")
        .dependOn(&managed_relation_run.step);
    const sql_read_admission_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = api_http_runtime_test_mod, .filters = &.{"SQL statement read admission"} });
    const sql_view_authority_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "SQL read policy proof cache", "SQL owner view legacy filters", "SQL require-index equality uses exact native bounds only inside a guarded statement", "SQL view public resolver", "SQL view filters", "SQL prepared view manifests", "SQL pgwire view", "retained read client admission retries", "retained read client never replays an ambiguous page", "relational statement retries unavailable capture", "SQL policy DDL writes a durable draft", "row policy coordinator", "row policy publication Raft codec", "retained read admission is independent" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_view_authority_run = addFilteredTestRunArtifact(b, sql_view_authority_tests);
    sql_view_authority_run.addArg("--require-no-skips");
    b.step("antfly-api-sql-view-authority-test", "Verify scoped view proof caching and existing Antfly row-filter/RLS scan integration")
        .dependOn(&sql_view_authority_run.step);
    b.step("antfly-sql-read-admission-test", "Verify SQL read admission availability without weakening error or mutation semantics")
        .dependOn(&addFilteredTestRunArtifact(b, sql_read_admission_tests).step);
    const sql_index_ddl_run = addFilteredTestRunArtifact(b, sql_index_ddl_tests);
    const sql_index_ddl_inventory = b.addRunArtifact(sql_index_ddl_tests);
    sql_index_ddl_inventory.addArg("--list-tests");
    const sql_index_ddl_audit = b.addSystemCommand(&.{"python3"});
    sql_index_ddl_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    for ([_][]const u8{
        "SQL index DDL drops the exact qualified owner without a catalog snapshot",
        "SQL catalog ALTER submits native schema CAS without client generations",
        "httpx SQL original nullability relaxation preserves ambiguous metadata results across cold authority recovery",
        "httpx SQL catalog validated declarations require execution authority and preserve native owners across restart",
        "httpx SQL catalog originals commit through native authority and recover topology",
        "httpx SQL catalog diagnostics preserve authority and uncertain commits are not replayed",
    }) |required| sql_index_ddl_audit.addArgs(&.{ "--filter", required });
    sql_index_ddl_audit.addArg("--inventory");
    sql_index_ddl_audit.addFileArg2(sql_index_ddl_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_index_ddl_run.step.dependOn(&sql_index_ddl_audit.step);
    b.step("antfly-sql-index-ddl-test", "Verify qualified SQL index ownership, authorization and guarded schema admission")
        .dependOn(&sql_index_ddl_run.step);
    const sql_native_cells_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "SQL pgwire native", "SQL stateless fallback" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const managed_sources_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = api_http_runtime_test_mod, .filters = &.{"managed source"} });
    b.step("antfly-api-managed-sources-test", "Run managed CDC source configuration and status contracts").dependOn(&addFilteredTestRunArtifact(b, managed_sources_tests).step);
    b.step("antfly-api-sql-native-cells-test", "Verify native SQL result cells and retained-read requirements")
        .dependOn(&addFilteredTestRunArtifact(b, sql_native_cells_tests).step);
    const sql_conflict_scope_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "SQL original conflict references", "SQL conflict scope", "compiler conflict row assignments" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-sql-conflict-scope-test", "Verify PostgreSQL conflict scope, atomic rejection and qualified native writes")
        .dependOn(&addFilteredTestRunArtifact(b, sql_conflict_scope_tests).step);
    const system_catalog_test_step = b.step("antfly-system-catalog-test", "Run system catalog durability, identity, and routing tests");
    system_catalog_test_step.dependOn(&b.addRunArtifact(system_catalog_tests).step);
    const system_catalog_transport_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = metadata_unit_baseline_mods[1], .filters = &.{"system catalog"} });
    system_catalog_test_step.dependOn(&b.addRunArtifact(system_catalog_transport_tests).step);

    const metadata_unit_test_root_paths = [_][]const u8{
        "pkg/antfly/src/metadata_unit_lane_a_test_root.zig",
        "pkg/antfly/src/metadata_unit_lane_b_test_root.zig",
    };
    var metadata_unit_test_mods: [metadata_unit_test_root_paths.len]*std.Build.Module = undefined;
    for (metadata_unit_test_root_paths, &metadata_unit_test_mods) |root_path, *test_mod| {
        test_mod.* = b.createModule(.{
            .root_source_file = b.path(root_path),
            .target = target,
            .optimize = optimize,
        });
        test_imports.configure(b, test_mod.*, true);
        test_mod.*.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    }

    const raft_harness_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_harness_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_harness_test_mod, true);
    raft_harness_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const introducer_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/introducer_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, introducer_test_mod, true);

    const data_consumer_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/data_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configureConsumer(b, data_consumer_module);
    data_consumer_module.addImport("quepaxa", options.quepaxa);
    // Control-plane session/lease stores also support the legacy engine. This
    // does not expose the physical DB owner to the consumer compilation unit.
    data_consumer_module.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    data_consumer_module.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);
    // HA replication test fixtures in data/runtime.zig construct a real
    // physical DB (not just the ABI owner boundary), which pulls the vector
    // index engine in directly.
    data_consumer_module.addImport("antfly_vectorindex", vectorindex_mod);
    const data_implementation_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/data_runtime_implementation_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, data_implementation_module, true);
    for ([_]*std.Build.Module{ data_consumer_module, data_implementation_module }) |module| {
        module.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
        const auth = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
            .target = target,
            .optimize = optimize,
        });
        auth.addImport("antfly_root", module);
        auth.addImport("antfly_platform", platform_mod);
        module.addImport("usermgr_storage", auth);
    }
    const schema_signer_tests = b.addTest(.{
        .root_module = data_consumer_module,
        .filters = &.{"data runtime schema countersigning"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-schema-signer-test", "Verify schema owner countersigning authority and evidence ownership")
        .dependOn(&addFilteredTestRunArtifact(b, schema_signer_tests).step);
    const mounted_batch_tests = @import("linked_tests.zig").add(b, .{
        .name = "raft-mounted-batch-writer",
        .root_module = data_consumer_module,
        .filters = &.{ "Raft mounted batch writer reports", "published Raft prefix survives driver contention", "statement protocol preflight rejects expiry authority after a same-term remount", "statement protocol preflight only hands off the exact durable coordinator decision", "system catalog join planning retained acquisition workload" },
        .max_rss = @import("../../../build_support/antfly/test_support.zig").productionVoprCompileMaxRss(target),
    });
    const mounted_batch_run = mounted_batch_tests.run(b);
    mounted_batch_run.addArg("--require-no-skips");
    b.step("raft-mounted-batch-writer-test", "Verify write receipts through the native Raft data server").dependOn(&mounted_batch_run.step);
    const quepaxa_mounted_tests = @import("linked_tests.zig").add(b, .{
        .name = "quepaxa-mounted-table",
        .root_module = data_consumer_module,
        .filters = &.{ "QuePaxa installed maintenance isolates commands", "QuePaxa policy installs reject ordinary ingress", "QuePaxa coalesces document writes with uncustomized full-text indexes", "QuePaxa rechecks write coalescing after a catalog revision changes", "QuePaxa mounted delivered projection", "QuePaxa coalesces passive cancellation", "QuePaxa statement queue ", "mounted document admission follows competing choices", "QuePaxa coalesces ordered counter transforms", "QuePaxa slot admission distinguishes", "QuePaxa holds a returned shard route until Raft publishes it", "QuePaxa orders scoped restore controls", "QuePaxa routed rows survive a linked owner restart", "QuePaxa scheduled followers share bounded executor capacity across shards", "QuePaxa shard work transfers between voters", "QuePaxa index owner controls require current shard work", "QuePaxa data voter resumes selected snapshot", "QuePaxa automatic compaction backs off", "packed receipt snapshots reconstruct original success and rejection outcomes", "QuePaxa sparse snapshot restores expired and retained outcomes against the compacted log", "QuePaxa streams and authenticates a native package above one GiB", "QuePaxa stops a rejected snapshot transfer without probing smaller limits", "QuePaxa learner resumes interrupted copy only for the same plan and cut", "QuePaxa successor publishes a retained cross-shard commit after coordinator loss", "QuePaxa online merge ", "QuePaxa rewrite donor writes require both current work assignments", "QuePaxa split destination voters keep data private", "QuePaxa hosted split source uses fenced transition actions", "QuePaxa metadata history survives a linked owner restart", "QuePaxa graph receipt decoder activation survives a linked catalog restart", "QuePaxa journaled CREATE enrolls timeline support", "QuePaxa scoped metadata voter publishes", "QuePaxa mounted ", "QuePaxa scheduled voters cannot occupy every worker", "QuePaxa two mounted groups", "QuePaxa resumes committed restore pages", "QuePaxa catalog sessions", "replica protection ", "QuePaxa backup decoder admission", "QuePaxa protected native return", "native return lineage", "QuePaxa voter snapshot keeps only confirmed bytes" },
        .max_rss = @import("../../../build_support/antfly/test_support.zig").productionVoprCompileMaxRss(target),
    });
    const quepaxa_mounted_run = quepaxa_mounted_tests.run(b);
    quepaxa_mounted_run.addArg("--require-no-skips");
    b.step("quepaxa-mounted-table-test", "Verify routed QuePaxa rows through the compiled table owner").dependOn(&quepaxa_mounted_run.step);
    var native_return_live: [3]*std.Build.Step.Run = undefined;
    for ([_]enum { clear, protected, repaired }{ .clear, .protected, .repaired }, &native_return_live) |profile, *run| {
        const managed = profile != .clear;
        // The protected run replays the real retained inventory collectors,
        // including the BLAKE3 generation checks in the locked E2E project.
        const command: []const []const u8 = if (managed)
            &.{ "uv", "run", "--locked", "--project", "e2e/antfly", "python", "-B" }
        else
            &.{ "python3", "-B" };
        run.* = b.addSystemCommand(command);
        run.*.addFileArg(b.path("bench/consensus/native_raft_return_live.py"));
        // Both roles and the inventory verifier must come from one package.
        const cli = b.graph.path(.install_prefix, "bin/antfly");
        run.*.addFileArg2(cli, .{ .make_absolute = true });
        run.*.addFileArg2(cli, .{ .make_absolute = true });
        run.*.addFileArg2(quepaxa_mounted_tests.executable.getEmittedBin(), .{ .make_absolute = true });
        if (managed) run.*.addArg("--protected");
        if (profile == .repaired) run.*.addArg("--replace-source");
        run.*.setEnvironmentVariable("PYTHONDONTWRITEBYTECODE", "1");
        const step = if (profile == .repaired)
            b.step("quepaxa-repaired-native-return-live-test", "Return after voter replacement and verify both encrypted donor generations")
        else if (managed)
            b.step("quepaxa-protected-native-return-live-test", "Transfer a protected QuePaxa shard to fresh Raft voters and verify cold recovery")
        else
            b.step("quepaxa-native-return-live-test", "Cut over production metadata and start staged Raft data processes");
        step.dependOn(&run.*.step);
    }

    const publication_dispatch_tests = b.step("antfly-publication-dispatch-test", "Run artifact publication queue, resolver replay and job lifecycle regressions");
    for ([_]*std.Build.Module{ antfly_test_mod, data_implementation_module }, [_][]const []const u8{
        &.{ "publication queue", "resolver curation ordered publication wakes detached replay" },
        &.{"data runtime ordered artifact upload handoff"},
    }) |module, filters| {
        const tests = b.addTest(.{
            .root_module = module,
            .filters = filters,
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        publication_dispatch_tests.dependOn(&addFilteredTestRunArtifact(b, tests).step);
    }

    const cypher_remote_routing_tests = b.addTest(.{
        .root_module = data_consumer_module,
        .filters = &.{"remote graph"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-remote-routing-test", "Verify compact routing generation fences and readiness cancellation")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_remote_routing_tests).step);
    const cypher_runtime_admission_tests = b.addTest(.{
        .root_module = data_implementation_module,
        .filters = &.{ "graph endpoint cleanup routing", "data raft retry checkpoints survive changed ready windows and publication failure" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-runtime-admission-test", "Verify cleanup routing and exactly-once retries across native owner admission contention")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_runtime_admission_tests).step);
    const sql_expression_apply_tests = b.addTest(.{
        .root_module = data_implementation_module,
        .filters = &.{ "ordered apply rejections retain exact identities", "SQL expression apply failures preserve exact semantic rejections", "SQL policy apply denials preserve typed outcomes without rejecting committed decisions" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-sql-expression-apply-contract-test", "Run deterministic SQL expression rejection classification")
        .dependOn(&addFilteredTestRunArtifact(b, sql_expression_apply_tests).step);

    const raft_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_runtime_test_mod, true);
    raft_runtime_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const raft_restore_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_restore_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_restore_test_mod, true);
    raft_restore_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const filesystem_capacity_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/filesystem_capacity_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, filesystem_capacity_test_mod, true);

    const data_storage_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/data_storage_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, data_storage_test_mod, true);
    data_storage_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const usermgr_storage_lib_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_lib_mod.addImport("antfly_root", antfly_mod);
    usermgr_storage_lib_mod.addImport("antfly_platform", platform_mod);
    antfly_mod.addImport("usermgr_storage", usermgr_storage_lib_mod);

    const usermgr_storage_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_test_mod.addImport("antfly_root", antfly_test_mod);
    usermgr_storage_test_mod.addImport("antfly_platform", platform_mod);
    antfly_test_mod.addImport("usermgr_storage", usermgr_storage_test_mod);

    const common_http_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/common_http_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    // Round-trip listener fixtures call the real Raft snapshot receiver,
    // including its managed apply dependencies. Compile the HTTP owners with
    // the server test imports without selecting unrelated storage test suites.
    test_imports.configure(b, common_http_test_mod, true);
    common_http_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const common_http_tests = b.addTest(.{
        .root_module = common_http_test_mod,
        .filters = &.{ "common.http.", "common.threaded_connect_io.", "common.runtime_lifecycle." },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    common_http_tests.root_module.link_libc = true;
    const run_common_http_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, common_http_tests, &.{});
    const common_http_test_step = b.step("common-http-test", "Run common HTTP listener and client tests");
    common_http_test_step.dependOn(&run_common_http_tests.step);
    // Select this small transport contract at compile time as well as at
    // execution. The listener integration tests have a separate runtime root.
    const retained_http_filters = &.{
        "std http executor exports request Io",
        "std http executor prefers an idle pool member",
        "std http executor retains socket write failures and uncertain delivery",
    };
    const retained_http_tests = b.addTest(.{
        .name = "retained-http-io-tests",
        .root_module = common_http_test_mod,
        .filters = retained_http_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const retained_http_io = addFilteredTestRunArtifactWithRuntimeFilters(b, retained_http_tests, retained_http_filters);
    retained_http_io.addArg("--require-no-skips");
    b.step("common-http-retained-io-test", "Verify HTTP executor pool selection and retained std.Io capabilities")
        .dependOn(&retained_http_io.step);

    const api_json_helpers_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/api/json_helpers.zig"),
        .target = target,
        .optimize = optimize,
    });
    api_json_helpers_test_mod.addImport("antfly-json", json_mod);
    const api_json_helpers_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = api_json_helpers_test_mod,
    });
    const run_api_json_helpers_tests = b.addRunArtifact(api_json_helpers_tests);
    const lib_api_json_helpers_test_step = b.step("antfly-api-json-helpers-test", "Run standalone api/json_helpers tests");
    lib_api_json_helpers_test_step.dependOn(&run_api_json_helpers_tests.step);

    const api_artifact_reprocess_jobs_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_artifact_reprocess_jobs_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_artifact_reprocess_jobs_test_mod, true);
    api_artifact_reprocess_jobs_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const api_artifact_reprocess_jobs_tests = b.addTest(.{
        .root_module = api_artifact_reprocess_jobs_test_mod,
        .filters = &.{
            "model rotation",
            "api.artifact_reprocess_jobs.",
            "api.repair_jobs.",
            "api_artifact_reprocess_jobs_test_root.",
            "api http client maps remote repair cancel unavailable",
            "api http client encodes table name for repair cancel callback",
            "restore worker routes table restores",
            "restore worker schema routing",
            "public api routes compile",
            "operation names are ordinary table names until a separate suffix follows",
            "table repair job records bounded pass and continuation",
            "table repair job continues bounded passes across restart",
            "table repair job verifies earlier pending shards before success",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_api_artifact_reprocess_jobs_tests = addFilteredTestRunArtifact(b, api_artifact_reprocess_jobs_tests);
    const lib_api_artifact_reprocess_jobs_test_step = b.step("antfly-api-artifact-reprocess-jobs-test", "Run artifact reprocess job store tests");
    lib_api_artifact_reprocess_jobs_test_step.dependOn(&run_api_artifact_reprocess_jobs_tests.step);

    const api_restore_jobs_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_restore_jobs_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_restore_jobs_test_mod, true);
    const restore_owner_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/storage_restore_owner_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    var restore_source_imports = test_imports;
    restore_source_imports.runtime = @import("lake_execution_tests.zig").sourceImports(b, antfly_imports);
    restore_source_imports.configure(b, restore_owner_test_mod, true);
    const restore_owner_tests = b.addTest(.{
        .root_module = restore_owner_test_mod,
        .filters = &.{ "restore owner canceled empty voter", "restore owner SQL population", "restore owner verified decoder", "restore owner independent repository snapshot", "store snapshot import restores legacy and streaming v2 records", "restore decoder", "relational integrity portable decoder resumes bounded row pages across LSM reopen", "relational integrity topology durable backup seal", "relational integrity historical restore stays fenced while coherent HA seed preserves namespace", "relational integrity accepted generation survives restart and bounded two-phase GC", "mapped restore admission", "restore staging binds audiences only across a verified common cut", "relational integrity live two phase HA", "relational integrity topology durable backup seal survives restart and later writes", "restore materialization", "native manifest copies", "restore source identities are bounded", "staged restore range reads" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-restore-owner-test", "Run authenticated source cache and replicated owner control integration").dependOn(&addFilteredTestRunArtifact(b, restore_owner_tests).step);
    const retirement_summary_tests = b.addTest(.{
        .root_module = restore_owner_test_mod,
        .filters = &.{ "relational integrity authenticated retirement summary", "relational integrity retirement summary native WAL", "relational integrity accepted generation survives restart and bounded two-phase GC", "empty generation", "retirement_set_summary.", "retirement handoff reserves authenticated path", "native topology receipts", "control receipt positions" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-retirement-summary-test", "Verify authenticated retirement summary, bounded GC and native WAL amplification").dependOn(&addFilteredTestRunArtifact(b, retirement_summary_tests).step);
    const relational_index_system_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/relational_index_system_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, relational_index_system_mod, true);
    const relational_index_system_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "relational index system", "relational index records", "relational rows snapshot", "ordinal typed projection", "ordinal native SQL" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-relational-index-system-test", "Run LSM index lifecycle, standby replay, and work-count benchmarks").dependOn(&addCuratedTestRunArtifact(b, relational_index_system_tests, relational_index_system_tests.filters).step);
    const native_snapshot_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system native Raft snapshot"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-native-raft-snapshot-test", "Verify native snapshot transfer and frozen archive ownership").dependOn(&addCuratedTestRunArtifact(b, native_snapshot_tests, native_snapshot_tests.filters).step);
    const partition_owner_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system partition owner"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const partition_owner_run = addFilteredTestRunArtifact(b, partition_owner_tests);
    partition_owner_run.addArg("--require-no-skips");
    b.step("antfly-partition-owner-test", "Verify partition owner validation, install, and cold recovery").dependOn(&partition_owner_run.step);
    const publication_owner_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"native publication capture observes actual owner"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const publication_owner_run = addFilteredTestRunArtifact(b, publication_owner_tests);
    publication_owner_run.addArg("--require-no-skips");
    b.step("antfly-publication-owner-test", "Verify native publication capture control and cold standby recovery").dependOn(&publication_owner_run.step);
    const compatible_enum_epoch_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system compatible enum epoch"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const compatible_enum_epoch_run = addFilteredTestRunArtifact(b, compatible_enum_epoch_tests);
    compatible_enum_epoch_run.addArg("--require-no-skips");
    b.step("antfly-relational-enum-epoch-test", "Verify compatible enum epochs on populated LSM rows, existing indexes and cold native owners").dependOn(&compatible_enum_epoch_run.step);
    const domain_restore_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system domain handoffs materialize"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const domain_restore_run = addFilteredTestRunArtifact(b, domain_restore_tests);
    domain_restore_run.addArg("--require-no-skips");
    b.step("antfly-relational-domain-restore-test", "Verify historical domain handoffs across native restore and cold rows").dependOn(&domain_restore_run.step);
    const domain_epoch_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "relational index system domain NOT NULL epoch", "relational index system compatible enum epoch", "relational index system rewrite admission owns complete immutable historical schema manifest" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const domain_epoch_run = addFilteredTestRunArtifact(b, domain_epoch_tests);
    domain_epoch_run.addArg("--require-no-skips");
    b.step("antfly-relational-domain-epoch-test", "Verify populated domain epochs and complete historical schema manifests").dependOn(&domain_epoch_run.step);
    const default_retirement_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system compatible default retirement"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const default_retirement_run = addFilteredTestRunArtifact(b, default_retirement_tests);
    default_retirement_run.addArg("--require-no-skips");
    b.step("antfly-relational-default-retirement-test", "Verify zero-row default removal, native owner installation, cancellation and cold LSM rows").dependOn(&default_retirement_run.step);
    const indexed_document_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system indexed document"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const indexed_document_run = addFilteredTestRunArtifact(b, indexed_document_tests);
    indexed_document_run.addArg("--require-no-skips");
    b.step("antfly-indexed-document-read-test", "Verify exact retained document text predicates through native LSM reads").dependOn(&indexed_document_run.step);
    const document_integrity_storage_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system document schema integrity"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const document_integrity_storage_run = addFilteredTestRunArtifact(b, document_integrity_storage_tests);
    document_integrity_storage_run.addArg("--require-no-skips");
    b.step("antfly-document-integrity-storage-test", "Verify plain document schema admission, atomic invalid batches, failed prepares, cold intents and allocation cleanup")
        .dependOn(&document_integrity_storage_run.step);
    const document_generated_storage_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system document generated portable LSM round trip preserves historical values"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const document_generated_storage_run = addFilteredTestRunArtifact(b, document_generated_storage_tests);
    document_generated_storage_run.addArg("--require-no-skips");
    b.step("antfly-document-generated-storage-test", "Verify document producers through real LSM portable restore and reopened writes")
        .dependOn(&document_generated_storage_run.step);
    const clock_rewrite_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system rewrite clock defaults freeze one admitted instant across snapshot tail and cold intent"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const clock_rewrite_run = addFilteredTestRunArtifact(b, clock_rewrite_tests);
    clock_rewrite_run.addArg("--require-no-skips");
    b.step("antfly-relational-clock-rewrite-test", "Verify transaction-bound stable defaults survive historical rewrite, retained tails and cold intent recovery")
        .dependOn(&clock_rewrite_run.step);
    const constraint_cover_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system covering constraint derives compact payloads and cold index-only reads"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const constraint_cover_run = addFilteredTestRunArtifact(b, constraint_cover_tests);
    constraint_cover_run.addArg("--require-no-skips");
    b.step("antfly-relational-constraint-cover-test", "Verify covering constraint payload maintenance and cold reads avoid primary hydration")
        .dependOn(&constraint_cover_run.step);
    const temporal_integrity_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "SQL range temporal claims", "relational integrity preparation cleans up every allocation failure and bounds admission", "relational integrity transfer validates borrowed action jobs before companion reads", "relational index system integrity compare claim fences absence and exact owner before combined writes" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const temporal_integrity_run = addFilteredTestRunArtifact(b, temporal_integrity_tests);
    temporal_integrity_run.addArg("--require-no-skips");
    b.step("antfly-relational-temporal-integrity-test", "Verify ordered temporal claims, exclusive transaction gaps and cold intent recovery")
        .dependOn(&temporal_integrity_run.step);
    const deferred_check_storage_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"NOT VALID history"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const deferred_check_storage_run = addFilteredTestRunArtifact(b, deferred_check_storage_tests);
    deferred_check_storage_run.addArg("--require-no-skips");
    b.step("antfly-relational-deferred-check-storage-test", "Verify historical CHECK import, rewrite, restore and new-write enforcement")
        .dependOn(&deferred_check_storage_run.step);
    const fk_validation_scan_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system foreign key validation"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const fk_validation_scan_run = addFilteredTestRunArtifact(b, fk_validation_scan_tests);
    fk_validation_scan_run.addArg("--require-no-skips");
    b.step("antfly-relational-fk-validation-scan-test", "Verify bounded FK source witnesses, cold LSM scans, replay and cancellation").dependOn(&fk_validation_scan_run.step);
    const nullability_scan_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system nullability scan"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const nullability_scan_run = addFilteredTestRunArtifact(b, nullability_scan_tests);
    nullability_scan_run.addArg("--require-no-skips");
    b.step("antfly-relational-nullability-scan-test", "Verify bounded physical NULL validation, retained source cuts, resume and cancellation atomicity").dependOn(&nullability_scan_run.step);
    const dependent_retirement_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "dependent retirement", "column sequence defaults require exact schema-only", "dependency retirement preserves proven coverage", "relational integrity activation coverage", "relational index build pages activation preserves" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const dependent_retirement_run = addFilteredTestRunArtifact(b, dependent_retirement_tests);
    dependent_retirement_run.addArg("--require-no-skips");
    b.step("antfly-dependent-retirement-owner-test", "Verify subtract-only FK/default owner preparation, cold LSM publication and allocation failures")
        .dependOn(&dependent_retirement_run.step);
    const nullability_job_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "relational index system nullability job", "schema apply outcomes", "native backup origin", "schema row-audit cache" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const nullability_job_run = addFilteredTestRunArtifact(b, nullability_job_tests);
    nullability_job_run.addArg("--require-no-skips");
    b.step("antfly-relational-nullability-job-test", "Verify durable fenced validation progress, cold resume and transactional cancellation").dependOn(&nullability_job_run.step);
    const relational_index_page_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "relational index build pages", "relational index release", "relational index system ready publication waits", "relational index system prepared writer reserves", "relational index system ordinary tuple replacement" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const concurrent_index_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system concurrent partial generation"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const concurrent_index_run = addFilteredTestRunArtifact(b, concurrent_index_tests);
    concurrent_index_run.addArg("--require-no-skips");
    b.step("antfly-relational-concurrent-index-test", "Verify live writes, bounded historical backfill, cold progress and retired-generation readers").dependOn(&concurrent_index_run.step);
    // Debug replay exercises several live DB owners and their prepared
    // controls in one frame. Match the storage DB owner's test stack.
    if (optimize == .debug) relational_index_page_tests.stack_size = 32 * 1024 * 1024;
    const relational_index_page_step = b.step("antfly-relational-index-pages-test", "Verify bounded public/private index pages, frozen source CAS and pre-generation writer drain");
    relational_index_page_step.dependOn(&addFilteredTestRunArtifact(b, relational_index_page_tests).step);
    const native_ranked_hydration_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"relational index system query lease typed point hydration"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-native-ranked-hydration-test", "Verify ranked batch hydration ownership, quotas, snapshots and allocations")
        .dependOn(&addFilteredTestRunArtifact(b, native_ranked_hydration_tests).step);
    const native_row_projection_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "ordinal native SQL", "ordinal typed projection" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-native-row-projection-test", "Verify native row projection ownership, nulls and allocation bounds")
        .dependOn(&addFilteredTestRunArtifact(b, native_row_projection_tests).step);
    const retained_transfer_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "relational index system rewrite", "relational index system retained", "relational index system merge tail", "relational index system source pin prepared crash", "relational index system online snapshot locator", "storage.source_snapshot." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-retained-transfer-test", "Run bounded retained-frame transfer, cold resume and corruption regressions").dependOn(&addFilteredTestRunArtifact(b, retained_transfer_tests).step);
    const sql_pk_transform_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{ "SQL primary-key rewrite retains a present key across nullable-to-required row mapping", "SQL scoped defaults", "SQL USING rewrite" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-sql-primary-key-transform-test", "Run focused SQL primary-key native row-transform regression")
        .dependOn(&addFilteredTestRunArtifact(b, sql_pk_transform_tests).step);
    const sql_using_transform_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"SQL USING rewrite"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_using_transform_run = addFilteredTestRunArtifact(b, sql_using_transform_tests);
    sql_using_transform_run.addArg("--require-no-skips");
    b.step("antfly-sql-using-transform-test", "Verify typed USING programs, historical epochs, cold intent reconstruction and allocation rollback")
        .dependOn(&sql_using_transform_run.step);
    const sql_column_rename_tests = b.addTest(.{
        .root_module = relational_index_system_mod,
        .filters = &.{"SQL column rename"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_column_rename_run = addFilteredTestRunArtifact(b, sql_column_rename_tests);
    sql_column_rename_run.addArg("--require-no-skips");
    b.step("antfly-sql-column-rename-transform-test", "Verify rename snapshot/tail mapping, bounded replay, cancellation and cold recovery")
        .dependOn(&sql_column_rename_run.step);
    const api_restore_jobs_tests = b.addTest(.{
        .root_module = api_restore_jobs_test_mod,
        .filters = &.{
            "restore immutable rewrite failures are terminal but transport pressure is retryable",
            "replicated restore persistence maps private callback errors to stable unavailability",
            "restore jobs compound staging persistence",
            "failed destination authorization refresh reuses the idempotent restore job",
            "delayed replicated restore refresh cannot regress a running job",
            "restore job store is idempotent and fenced",
            "pinned table restore jobs retain exact input",
            "native encrypted restore jobs retain immutable archive",
            "restore admission recovers generated identity",
            "restore admission fences queued controls",
            "restore admission missing row",
            "restore expiry preserves durable ownership",
            "restore idempotency keys are scoped by principal and resource",
            "successful restore completion wins a racing cancellation",
            "restore staging incarnation survives retries and cancellation waits for owner cleanup",
            "restore staging terminal failures preserve durable causes through cleanup and recovery",
            "restore staging driver shares stable identities and existing destination modes",
            "rewrite shared job",
            "restore staging cohort proof binds every source identity and durable seal",
            "restore staging partial selection is dependency closed across both schema generations",
            "retryable restore contention durably requeues progress and honors cancellation",
            "restore retry diagnostics",
            "restore cooperative continuation",
            "restore ownership loss requeues only the exact running attempt",
            "replicated restore mutations are rejected after leadership term changes",
            "restore dispatch recovery retains worker ownership when begin fails",
            "restore retry jitter is stable and honors production bounds",
            "delayed restore contention yields FIFO capacity to unrelated jobs",
            "restore job runnable queue drains incrementally and preserves insertion order",
            "replicated restore leadership rebuild preserves FIFO and recovers running attempts",
            "replicated restore leadership terminalizes cancellation of a running attempt",
            "replicated restore expiry deletion preserves foreign boundary failure",
            "restore requests without idempotency keys create independent opaque jobs",
            "restore runtime store persists checkpoints and requeues interrupted work",
            "restore progress ordinals remain bounded at maximum table count",
            "restore progress ranges bound maximally fragmented cluster state",
            "cluster restore summaries are truthful and bounded",
            "restore job store rejects oversized request state",
            "restore staging driver retains migration pair without source coverage",
            "restore staging repository companion carries context producers to the hidden owner",
            "restore staging driver remaps document producers only through adopted cohort identities",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const index_document_producer_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/asset_producer_runtime.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, index_document_producer_mod, true);
    index_document_producer_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const reader_discovery_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_document_producer_mod,
        .filters = &.{ "asset producer runtime preserves remote reader", "asset producer runtime preserves framed remote reader", "reader split windows share" },
        .max_rss = 4 * 1024 * 1024 * 1024,
    });
    b.step("antfly-reader-discovery-test", "Verify reader discovery, transport, identity and native batching").dependOn(&b.addRunArtifact(reader_discovery_tests).step);
    const transcriber_credential_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = index_document_producer_mod, .filters = &.{"transcriber"}, .max_rss = 4 * 1024 * 1024 * 1024 });
    b.step("antfly-transcriber-credentials-test", "Verify native STT credentials, source ownership and batching").dependOn(&b.addRunArtifact(transcriber_credential_tests).step);
    const asset_inference_connection_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_document_producer_mod,
        .filters = &.{
            "asset producer runtime routes antfly extractor without url",
            "unit extraction preserves byte offsets",
            "unit decision gates",
            "asset producer runtime resolves native extraction",
            "asset producer runtime retains shared extractor attribution",
            "asset producer runtime single extractor response",
            "asset producer runtime typed extractor response parsing",
            "asset producer runtime resolves an inference connection",
            "asset producer runtime resolves a managed reader connection",
        },
    });
    b.step("antfly-asset-inference-connection-test", "Verify managed connections for asset generation and extraction").dependOn(&b.addRunArtifact(asset_inference_connection_tests).step);
    const index_document_producer_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = index_document_producer_mod, .filters = &.{"index document checkpoint producer"} });
    b.step("antfly-index-document-producer-test", "Verify native indexed document checkpoint propagation and final replay").dependOn(&b.addRunArtifact(index_document_producer_tests).step);
    const index_document_checkpoint_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage/db/enrichment/document_checkpoints.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, index_document_checkpoint_mod, true);
    const index_document_checkpoint_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = index_document_checkpoint_mod, .filters = &.{"index document checkpoint"} });
    b.step("antfly-index-document-checkpoint-test", "Verify index-owned document replay, fencing and bounded collection").dependOn(&b.addRunArtifact(index_document_checkpoint_tests).step);
    const api_document_runs_tests = b.addTest(.{
        .root_module = api_restore_jobs_test_mod,
        .filters = selectTestFilters(b, &.{ "document artifact run", "research job" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_api_document_runs_tests = addFilteredTestRunArtifact(b, api_document_runs_tests);
    const document_job_lifecycle_tests = b.addTest(.{
        .root_module = api_restore_jobs_test_mod,
        .filters = &.{ "httpx inference gateway document job", "httpx inference gateway document worker" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_document_job_lifecycle_tests = addFilteredTestRunArtifact(b, document_job_lifecycle_tests);
    b.step("antfly-document-job-lifecycle-test", "Verify document request validation and lease renewal during hydration").dependOn(&run_document_job_lifecycle_tests.step);
    const document_runs_protocol_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("lib/readers/src/document_runs.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = selectTestFilters(b, &.{"document durable"}),
    });
    const run_document_runs_protocol_tests = b.addRunArtifact(document_runs_protocol_tests);
    const document_failure_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("lib/readers/src/document_failure.zig"), .target = target, .optimize = optimize }),
        .filters = &.{"document failure"},
    });
    const run_document_failure_tests = b.addRunArtifact(document_failure_tests);
    const document_stream_test_mod = b.createModule(.{ .root_source_file = b.path("lib/readers/src/document_stream.zig"), .target = target, .optimize = optimize, .link_libc = true });
    document_stream_test_mod.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
    document_stream_test_mod.addImport("httpx", antfly_imports.httpx);
    const document_stream_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = document_stream_test_mod, .filters = &.{"document duplex"} });
    const run_document_stream_tests = b.addRunArtifact(document_stream_tests);
    b.step("antfly-document-stream-test", "Run bounded duplex document checkpoint transport regressions").dependOn(&run_document_stream_tests.step);

    const api_document_runs_test_step = b.step("antfly-api-document-runs-test", "Run durable document artifact checkpoints and lease recovery");
    api_document_runs_test_step.dependOn(&run_api_document_runs_tests.step);
    api_document_runs_test_step.dependOn(&run_document_job_lifecycle_tests.step);
    api_document_runs_test_step.dependOn(&run_document_runs_protocol_tests.step);
    api_document_runs_test_step.dependOn(&run_document_failure_tests.step);
    api_document_runs_test_step.dependOn(&run_document_stream_tests.step);
    const run_api_restore_jobs_tests = addFilteredTestRunArtifact(b, api_restore_jobs_tests);
    const lib_api_restore_jobs_test_step = b.step("antfly-api-restore-jobs-test", "Run durable restore job store tests");
    lib_api_restore_jobs_test_step.dependOn(&run_api_restore_jobs_tests.step);

    // Exercise the production envelope and keyring without linking the
    // database or inference archives into a file-only measurement.
    inline for (.{ false, true }) |benchmark| {
        const stream_mod = b.createModule(.{
            .root_source_file = b.path(if (benchmark) "pkg/antfly/src/backup_stream_benchmark.zig" else "pkg/antfly/src/backup_encryption_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        const stream_owner = @import("../../../build_support/embedded/source_owner.zig");
        stream_owner.attach(stream_mod);
        stream_owner.registerStorageIndependent(stream_mod);
        stream_mod.addImport("antfly_platform", platform_mod);
        stream_mod.addImport("antfly-json", json_mod);
        stream_mod.addImport("antfly_credentials", antfly_imports.credentials);
        stream_mod.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
        stream_mod.addImport("antfly_runtime_fs", antfly_imports.runtime_fs);
        stream_mod.addImport("antfly_cancellation", antfly_imports.cancellation);
        const stream_tests = b.addTest(.{
            .root_module = stream_mod,
            .filters = if (benchmark) &.{"backup stream epoch benchmark"} else &.{
                "encrypted backup stream",
                "inspection retains small authenticated frames and leaves larger bodies sparse",
                "encrypted backup rewrap with AES local recovery key",
                "secret record local keyring",
                "secret record keyring erases",
            },
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        const run_stream = b.addRunArtifact(stream_tests);
        run_stream.addArg("--require-no-skips");
        const step = if (benchmark)
            b.step("antfly-backup-stream-bench", "Compare synced plaintext and AFE writes and full reads across a key epoch")
        else
            b.step("antfly-backup-stream-test", "Verify encrypted backup streams and bounded positional reads");
        step.dependOn(&run_stream.step);
    }

    const portable_backup_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/portable_backup_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, portable_backup_test_mod, true);
    const portable_backup_tests = b.addTest(.{
        .root_module = portable_backup_test_mod,
        .filters = &.{
            "encrypted backup stream",
            "inspection retains small authenticated frames and leaves larger bodies sparse",
            "portable document cursor bounds inspection",
            "portable vector cursor",
            "cross-backend AFB fixture from Go",
            "export and import embeddings round trip",
            "export and import sparse embeddings round trip",
            "embedding batch round-trip",
            "sparse batch round-trip",
            "document batch round-trip",
            "export and import documents round trip",
            "portable AFB2 delta resolves exact base and deduplicates physical blobs",
            "file import restores Go cross-backend portable fixture",
            "file import restores production Go portable fixture",
            "file import reports a busy source without waiting for its writer",
            "file import rejects oversized portable blocks before allocation",
            "import preflights full portable envelope before mutating destination",
            "export and import documents preserve timestamps",
            "portable backup round trips relational rows and schema metadata",
            "export and import preserves portable schema and catalog metadata",
            "complete embedded database image restores",
            "portable backup curation proposal metadata",
            "portable backup native resolver authority",
            "portable backup resolver projections",
            "portable archive schema scratch",
            "portable backup refuses retained retirement and topology authority without a catalog",
            "online merge certificate is independent of the replica enrichment execution overlay",
            "online merge graph export requires the exact pinned catalog and tail capability",
            "portable accepted-generation proof requires a sealed v3 reader and canonical unique scope",
            "portable standalone import detaches informational cohort without granting authority",
            "portable row policy metadata requires a protected ordered cohort",
            "public catalog translation preserves runtime config and incarnation",
            "native backup receipt envelope",
            "portable accepted-generation proof page reads only canonical sealed decoder metadata",
            "portable restore validates historical rows with their public schema epoch",
            "portable archive accepts long history with a bounded decoded working set",
            "portable archive schema scratch authenticates ciphertext and record positions",
            "portable export inventory seals physical blocks and bounds tag overhead",
            "encrypted portable AFB2 chunks share one logical object allocation",
            "encrypted positional portable restore reads released AFB1 and AFB2 generations",
            "portable complete image validation reports legacy canonical map gaps",
            "identity validation accepts missing canonical rows but rejects conflicts",
            "visibility deleted side index removes stale live chunks",
            "complete identity validation keeps a bounded heap across visibility chunks",
            "ordinary portable restore rejects private source graph artifacts",
            "portable merge source copy preserves recorded context audiences",
            "direct portable restore fences context outputs with missing archived audiences",
            "ordinal rows bind layout support projection checksum and canonical bytes",
            "relational restore plans",
            "export and import chunk artifacts round trip with public artifact ids",
            "export and import asset artifacts round trip with public artifact ids",
            "portable artifact batch borrows large values and rejects an invalid final entry atomically",
            "export and import resolution artifacts round trip with public artifact ids",
            "portable graph conversion accepts generation-less v1 edge artifacts",
            "export and import graph edge artifacts round trip with arbitrary ids",
            "portable backup relationships preserve parallel identities and arbitrary endpoints",
            "relationship key value decoding releases truncated and failed allocations",
            "AFB2 relationship inventory requires reader version three",
            "AFB2 artifact lineage inventory requires the lineage reader",
            "portable lineage blocks require reader support and decode to passive archive keys",
            "document batch round-trip",
            "file reader detects same-size archive replacement between passes",
            "bounded block readers reject stored payload before allocation and accept exact limits",
            "AFB2 manifest separates representation from snapshot mode",
            "AFB2 manifest rejects ambiguous delta and traversal paths",
            "AFB2 delta base binds inventory and identity to one canonical manifest",
            "AFB2 readers fail closed on declared unsupported payload features",
            "AFB2 trailer locates the footer without scanning payloads",
            "AFB2 native directory round trips through staged extraction",
            "AFB2 native delta requires and resolves the exact parent manifest",
            "repository manifest is a complete canonical materialized inventory",
            "repository inventory preserves logical paths while deduplicating bytes",
            "repository manifest parsing is bounded before allocation",
            "repository ref publication is compare and swap",
            "incremental plan uploads only blobs absent from complete parent",
            "repository incremental upload streams only blobs absent from exact parent",
            "repository publishes resolves and materializes one complete deduplicated snapshot",
            "backup attestation binds both signers to the repository, policy and manifest",
            "version two publication policy requires a supported cipher and preserves the recovery identity",
            "backup recovery requires exact retained verifier enrollment",
            "backup signer endpoint rejects redirection, malformed credentials and invalid response lengths",
            "backup signer configuration and independent policy require absolute paths",
            "backup signer requires the independently pinned repository generation and both keys",
            "backup signer requires a live deadline before opening its credential",
            "repository epoch fences GC and active publication leases retain candidates",
            "repository reachability fails closed while an active lease manifest is missing",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_portable_backup_tests = addFilteredTestRunArtifact(b, portable_backup_tests);
    const lib_portable_backup_test_step = b.step("antfly-storage-portable-backup-test", "Run bounded portable backup tests");
    lib_portable_backup_test_step.dependOn(&run_portable_backup_tests.step);

    const generating_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/generating_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, generating_test_mod, true);
    generating_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lib_generating_runtime_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = generating_test_mod,
        .filters = &.{
            "chatgpt",
            "generating backend",
            "generating backend factory executes fallback chain across providers",
            "asset producer runtime",
            "asset producer raw raster selection requires local physical capability and borrows pixels",
            "asset producer destroys returned values",
            "asset producer media invocation memory fails closed",
            "asset producer enforces media allocator and result contracts",
            "asset producer enforces invocation contracts",
            "asset producer bounds invocation contract resolution",
            "encoded reader chunks obey model item and byte limits",
            "media part item embedding",
            "managed embedder",
            "attachment transport",
            "remote generator batch streams attachments",
            "remote Antfly",
            "antfly chunk request frames borrowed binary input",
            "capability lease HTTP fields own storage",
            "provider quotas",
            "agent tools",
            "agent conversation",
        },
    });
    const run_lib_generating_runtime_tests = addFilteredTestRunArtifact(b, lib_generating_runtime_tests);
    const lib_generating_runtime_test_step = b.step("antfly-generating-test", "Run generating backend adapter tests");
    lib_generating_runtime_test_step.dependOn(&run_lib_generating_runtime_tests.step);

    const lib_managed_embedder_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &.{"managed embedder"}),
    });
    const run_lib_managed_embedder_tests = addFilteredTestRunArtifact(b, lib_managed_embedder_tests);
    const lib_managed_embedder_test_step = b.step("antfly-inference-managed-embedder-test", "Run managed embedder contract and provider tests");
    lib_managed_embedder_test_step.dependOn(&run_lib_managed_embedder_tests.step);

    const lib_reranking_runtime_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"reranking runtime"},
    });
    const run_lib_reranking_runtime_tests = addFilteredTestRunArtifact(b, lib_reranking_runtime_tests);
    const lib_reranking_runtime_test_step = b.step("antfly-reranking-test", "Run reranking backend adapter tests");
    lib_reranking_runtime_test_step.dependOn(&run_lib_reranking_runtime_tests.step);

    // One fixed artifact owns the common/provider/CLI-parser domains. Public
    // steps keep their existing runtime selections and environment policies.
    const common_config_filters = &.{ "common.config.test.", "serverless http client ingestion rejects private publication kinds" };
    const preload_filters = &.{
        "preload model spec parser categorizes registry variants and backends",
        "inference runtime preload parser preserves registry variants and explicit backends",
        "inference run config",
        "structured extraction request selects the JSON interface",
        "inference list accepts models directory before or after flags",
        "kernel JIT mode precedence is CLI then environment then config then default",
    };
    const provider_default_filters = &.{ "audio runtime", "bearer auth header cache provider defaults" };
    const common_secrets_filters = &.{ "common.secrets.test.", "file secret store", "bearer auth header cache", "remote content runtime", "secret contract", "secret record" };
    const lib_common_default_filters = [_][]const u8{ "provider registry", "std http listener", "std http executor", "threaded connector", "health server", "runtime lifecycle", "common.string_pointer_map.", "common.stable_sort." };
    const lib_common_runtime_filters = selectTestFilters(b, &lib_common_default_filters);
    const lib_common_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = @import("test_owner_names.zig").common_runtime,
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(
            b,
            std.mem.concat(b.allocator, []const u8, &.{ &.{"common."}, common_config_filters, preload_filters, provider_default_filters, common_secrets_filters }) catch @panic("OOM"),
            lib_common_runtime_filters,
        ),
    });
    if (options.strip and optimize == .fast and
        b.graph.host.result.os.tag == .macos and b.graph.host.result.cpu.arch == .aarch64 and
        target.result.os.tag == .macos and target.result.cpu.arch == .aarch64)
    {
        // Native stripped Zig 0.17.0 consumer peak plus 20%. Keep the local
        // partition at the existing 10 GiB aggregate default.
        const peak = 14_741_979_136;
        lib_common_tests.step.max_rss = std.mem.alignForward(usize, (peak * 6 + 4) / 5, 256);
        @import("../../../build_support/antfly/test_partitions.zig").setAuthoredMaxRss(b, lib_common_tests, 10 * 1024 * 1024 * 1024);
    }
    const run_lib_common_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_common_tests,
        lib_common_runtime_filters,
    );
    const lib_common_test_step = b.step("antfly-common-test", "Run common/provider registry tests");
    lib_common_test_step.dependOn(&run_lib_common_tests.step);

    const lib_common_config_tests = lib_common_tests;
    const run_lib_common_config_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, lib_common_config_tests, common_config_filters);
    run_lib_common_config_tests.setEnvironmentVariable("ANTFLY_TEST_FAIL_ON_ERROR_LOGS", "0");
    const lib_common_config_test_step = b.step("antfly-common-config-test", "Run common/config tests");
    lib_common_config_test_step.dependOn(&run_lib_common_config_tests.step);

    const lib_preload_model_spec_tests = lib_common_tests;
    const run_lib_preload_model_spec_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, lib_preload_model_spec_tests, preload_filters);
    const lib_preload_model_spec_test_step = b.step("antfly-common-preload-model-spec-test", "Run preload model CLI parser tests");
    lib_preload_model_spec_test_step.dependOn(&run_lib_preload_model_spec_tests.step);

    const provider_default_tests = lib_common_tests;
    const run_provider_default_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, provider_default_tests, provider_default_filters);
    b.step("antfly-provider-defaults-test", "Verify provider endpoint and credential defaults").dependOn(&run_provider_default_tests.step);

    const lib_common_secrets_tests = lib_common_tests;
    const run_lib_common_secrets_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, lib_common_secrets_tests, common_secrets_filters);
    const lib_common_secrets_test_step = b.step("antfly-common-secrets-test", "Run common secret and remote-content reload tests");
    lib_common_secrets_test_step.dependOn(&run_lib_common_secrets_tests.step);

    const secret_store_abi_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/secret_store_abi_test_provider.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    antfly_imports.configureRuntimeContracts(secret_store_abi_provider_mod);
    antfly_imports.storage_boundary.configureSources(secret_store_abi_provider_mod, false, false);
    secret_store_abi_provider_mod.addImport("antfly_platform", platform_mod);
    secret_store_abi_provider_mod.addImport("antfly-json", json_mod);
    const secret_store_abi_provider = b.addLibrary(.{
        .name = "secret-store-abi-test-provider",
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(target.result),
        .root_module = secret_store_abi_provider_mod,
        .linkage = .static,
    });
    const secret_store_abi_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/secret_store_abi_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    antfly_imports.configureRuntimeContracts(secret_store_abi_test_mod);
    antfly_imports.storage_boundary.configureSources(secret_store_abi_test_mod, false, false);
    secret_store_abi_test_mod.addImport("antfly_platform", platform_mod);
    secret_store_abi_test_mod.addImport("antfly-json", json_mod);
    secret_store_abi_test_mod.linkLibrary(secret_store_abi_provider);
    const secret_store_abi_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = secret_store_abi_test_mod,
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(target.result),
        .filters = &.{ "secret store operations retain their IO owner across runtime archives", "secret store archive boundary" },
    });
    const run_secret_store_abi_tests = b.addRunArtifact(secret_store_abi_tests);
    const secret_store_abi_test_step = b.step("lib-common-secrets-abi-test", "Run secret store tests across independently compiled runtime archives");
    secret_store_abi_test_step.dependOn(&run_secret_store_abi_tests.step);
    lib_common_secrets_test_step.dependOn(&run_secret_store_abi_tests.step);

    const inference_checkpoint_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/execution_control.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    inference_checkpoint_mod.addImport("antfly_platform", platform_mod);
    inference_checkpoint_mod.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
    inference_checkpoint_mod.addImport("antfly_document_runs", antfly_imports.readers.import_table.get("antfly_document_runs").?);
    const inference_checkpoint_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = inference_checkpoint_mod });
    b.step("runtime-inference-checkpoint-test", "Verify checkpoint replacement retains capabilities and rebinds the error dispatcher").dependOn(&b.addRunArtifact(inference_checkpoint_tests).step);

    const runtime_io_abi_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/runtime_io_abi_test_provider.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const runtime_io_abi_provider = b.addLibrary(.{
        .name = "runtime-io-abi-test-provider",
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(target.result),
        .linkage = .static,
        .root_module = runtime_io_abi_provider_mod,
    });
    antfly_imports.configureRuntimeContracts(runtime_io_abi_provider.root_module);
    antfly_imports.storage_boundary.configureSources(runtime_io_abi_provider.root_module, false, false);
    const runtime_io_abi_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/runtime_io_abi_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    antfly_imports.configureRuntimeContracts(runtime_io_abi_provider.root_module);
    antfly_imports.configureRuntimeContracts(runtime_io_abi_test_mod);
    antfly_imports.storage_boundary.configureSources(runtime_io_abi_test_mod, false, false);
    for ([_]*std.Build.Module{ runtime_io_abi_provider_mod, runtime_io_abi_test_mod }) |module| {
        module.addImport("antfly_platform", platform_mod);
        module.addImport("antfly_hash", antfly_imports.hash);
        module.addImport("inference_checkpoint_control", inference_checkpoint_mod);
        module.addImport("antfly_scraping", antfly_imports.scraping);
    }
    runtime_io_abi_test_mod.linkLibrary(runtime_io_abi_provider);
    const runtime_io_abi_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = runtime_io_abi_test_mod,
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(target.result),
        .filters = &.{"executor archive boundary"},
    });
    const run_runtime_io_abi_tests = b.addRunArtifact(runtime_io_abi_tests);
    b.step("runtime-io-abi-test", "Run executor contracts across independent error domains").dependOn(&run_runtime_io_abi_tests.step);

    const remote_content_owner_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/remote_content_owner_test_provider.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, remote_content_owner_provider_mod, true);
    const remote_content_owner_provider = @import("../../../build_support/embedded/shared_library.zig").addProviderArchive(
        b,
        remote_content_owner_provider_mod,
        "remote-content-owner-test-provider",
        4 * 1024 * 1024 * 1024,
    );
    const remote_content_adapter_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/remote_content_owner_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, remote_content_adapter_test_mod, true);
    antfly_imports.storage_boundary.configureProfile(remote_content_adapter_test_mod, true, false, .owner);
    remote_content_adapter_test_mod.linkLibrary(remote_content_owner_provider);
    const remote_content_adapter_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = remote_content_adapter_test_mod,
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(target.result),
        .filters = &.{"remote content production adapter"},
        .max_rss = 4 * 1024 * 1024 * 1024,
    });
    const remote_content_adapter_run = b.addRunArtifact(remote_content_adapter_tests);
    b.step("antfly-remote-content-adapter-test", "Verify the production remote-content adapter across the compiled owner boundary")
        .dependOn(&remote_content_adapter_run.step);

    const scan_sink_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/runtime_scan_sink_test_provider.zig"),
        .target = target,
        .optimize = optimize,
    });
    const scan_sink_provider = b.addLibrary(.{
        .name = "runtime-scan-sink-test-provider",
        .linkage = .static,
        .root_module = scan_sink_provider_mod,
    });
    antfly_imports.configureRuntimeContracts(scan_sink_provider.root_module);
    antfly_imports.storage_boundary.configureSources(scan_sink_provider.root_module, true, false);
    const scan_sink_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/runtime_scan_sink_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureRuntimeContracts(scan_sink_provider.root_module);
    antfly_imports.configureRuntimeContracts(scan_sink_test_mod);
    antfly_imports.storage_boundary.configureSources(scan_sink_test_mod, true, false);
    scan_sink_test_mod.linkLibrary(scan_sink_provider);
    const scan_sink_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = scan_sink_test_mod,
        .filters = &.{"scan sink"},
    });
    const run_scan_sink_tests = b.addRunArtifact(scan_sink_tests);
    b.step("runtime-scan-sink-test", "Run scan callbacks across independent error domains").dependOn(&run_scan_sink_tests.step);

    const shard_ops_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/shard_ops_abi_test_provider.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, shard_ops_provider_mod, true);
    const shard_ops_provider = b.addLibrary(.{
        .name = "shard-ops-abi-test-provider",
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .linkage = .static,
        .root_module = shard_ops_provider_mod,
    });
    const shard_ops_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/shard_ops_abi_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, shard_ops_test_mod, true);
    shard_ops_test_mod.linkLibrary(shard_ops_provider);
    const shard_ops_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = shard_ops_test_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{"shard adapter archive boundary"},
    });
    const run_shard_ops_tests = b.addRunArtifact(shard_ops_tests);
    b.step("runtime-shard-ops-abi-test", "Run shard callbacks across independently compiled error domains").dependOn(&run_shard_ops_tests.step);

    const api_cluster_secret_status_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api_cluster_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, api_cluster_secret_status_test_mod, true);
    api_cluster_secret_status_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const api_cluster_secret_status_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = api_cluster_secret_status_test_mod,
        .filters = &.{ "cluster status carries non-secret", "cluster topology owns snapshot data" },
    });
    const run_api_cluster_secret_status_tests = addFilteredTestRunArtifact(b, api_cluster_secret_status_tests);
    lib_common_secrets_test_step.dependOn(&run_api_cluster_secret_status_tests.step);

    usermgr_mod.addOptions("build_options", build_options);
    const lib_usermgr_tests = b.addTest(.{
        .root_module = usermgr_mod,
        .filters = &.{"usermgr."},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_lib_usermgr_tests = b.addRunArtifact(lib_usermgr_tests);
    const lib_usermgr_test_step = b.step("antfly-usermgr-test", "Run standalone pkg/antfly/src/usermgr tests");
    lib_usermgr_test_step.dependOn(&run_lib_usermgr_tests.step);

    b.step("antfly-usermgr-storage-test", "Run user manager storage contracts without linking the separate ABI provider")
        .dependOn(&run_lib_usermgr_tests.step);

    const usermgr_abi_provider_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr_abi_test_provider.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    antfly_imports.configureRuntimeContracts(usermgr_abi_provider_mod);
    antfly_imports.storage_boundary.configureSources(usermgr_abi_provider_mod, false, false);
    usermgr_abi_provider_mod.addImport("antfly_casbin", casbin_mod);
    const usermgr_abi_provider = b.addLibrary(.{
        .name = "usermgr-abi-test-provider",
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .root_module = usermgr_abi_provider_mod,
        .linkage = .static,
    });
    const usermgr_abi_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr_abi_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    antfly_imports.configureRuntimeContracts(usermgr_abi_test_mod);
    antfly_imports.storage_boundary.configureSources(usermgr_abi_test_mod, false, false);
    usermgr_abi_test_mod.addImport("antfly_casbin", casbin_mod);
    usermgr_abi_test_mod.linkLibrary(usermgr_abi_provider);
    const usermgr_abi_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = usermgr_abi_test_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{"usermgr archive boundary"},
    });
    const run_usermgr_abi_tests = b.addRunArtifact(usermgr_abi_tests);
    b.step("lib-usermgr-abi-test", "Run UserManager contracts across independent error domains").dependOn(&run_usermgr_abi_tests.step);
    lib_usermgr_test_step.dependOn(&run_usermgr_abi_tests.step);

    const embedded_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embedded_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{"embedded"},
    });
    const run_embedded_tests = addFilteredTestRunArtifact(b, embedded_tests);
    const embedded_test_step = b.step("embedded-test", "Run embedded API tests");
    embedded_test_step.dependOn(&run_embedded_tests.step);
    // Imported module roots do not collect their own tests through the package
    // surface test, so run the API fixtures in their owning module as well.
    const embedded_api_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embedded_api_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{
            "embedded api round-trips batch lookup scan and search over memory-backed durable lsm",
            "embedded api Cypher catalog and writes share portable retained graph values",
            "embedded api Cypher relational counts account for rejected storage candidates",
            "embedded api hosted profile drains derived indexing without native runtimes",
            "embedded api hosted profile persists text index across reopen over storage",
            "embedded api hosted profile persists text and vectors over host file storage",
            "embedded api host file storage implements the storage file contract",
            "embedded api host file storage lists more names than one buffer holds",
            "embedded api createLite provisions default full text index",
            "embedded api openLite round-trips batch lookup over aflite file",
            "embedded api openLite manages index and enrichment definitions over aflite file",
            "embedded api openLite persists schema json over aflite file",
            "embedded api openLite resumes generated enrichment after hosted maintenance pause",
        },
    });
    const run_embedded_api_tests = addFilteredTestRunArtifact(b, embedded_api_tests);
    const portable_cypher_tests = b.addTest(.{
        .root_module = embedded_api_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{ "embedded api Cypher catalog and writes", "embedded api Cypher relational counts", "embedded api Cypher document scans" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("embedded-cypher-test", "Qualify the portable single-source graph host")
        .dependOn(&addFilteredTestRunArtifact(b, portable_cypher_tests).step);
    const count_projection_mod = @import("../../../build_support/embedded/source_owner.zig").cloneModule(b, embedded_support_mod);
    _ = count_projection_mod.import_table.swapRemove("read_session_backend");
    _ = count_projection_mod.import_table.swapRemove("read_session_types");
    @import("../../../build_support/embedded/source_owner.zig").configureReadSessionModules(count_projection_mod);
    count_projection_mod.root_source_file = b.path("pkg/antfly-embedded/src/cypher_count_projection_test_root.zig");
    count_projection_mod.addImport("antfly_source_root", count_projection_mod);
    if (count_projection_mod.import_table.contains("antfly_storage_root"))
        count_projection_mod.addImport("antfly_storage_root", count_projection_mod);
    const count_projection_tests = b.addTest(.{
        .root_module = count_projection_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{"public graph metric borrowed wire owner COUNT validates"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-count-projection-test", "Verify borrowed COUNT projections and bounded validation scratch")
        .dependOn(&addFilteredTestRunArtifact(b, count_projection_tests).step);
    const document_predicate_mod = @import("../../../build_support/embedded/source_owner.zig").cloneModule(b, embedded_support_mod);
    _ = document_predicate_mod.import_table.swapRemove("read_session_backend");
    _ = document_predicate_mod.import_table.swapRemove("read_session_types");
    @import("../../../build_support/embedded/source_owner.zig").configureReadSessionModules(document_predicate_mod);
    document_predicate_mod.root_source_file = b.path("pkg/antfly-embedded/src/cypher_document_predicate_test_root.zig");
    document_predicate_mod.addImport("antfly_source_root", document_predicate_mod);
    if (document_predicate_mod.import_table.contains("antfly_storage_root")) document_predicate_mod.addImport("antfly_storage_root", document_predicate_mod);
    const document_predicate_tests = b.addTest(.{
        .root_module = document_predicate_mod,
        .filters = &.{ "prepared pattern filters", "Cypher demand projection" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-document-predicate-test", "Verify borrowed document predicate semantics, validation and allocation bounds")
        .dependOn(&addFilteredTestRunArtifact(b, document_predicate_tests).step);
    const edge_projection_tests = b.addTest(.{
        .root_module = document_predicate_mod,
        .filters = &.{"graph bounded adjacency pages"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-edge-projection-test", "Verify projected winner metadata preserves bounded ownership, TTL and continuations")
        .dependOn(&addFilteredTestRunArtifact(b, edge_projection_tests).step);
    embedded_test_step.dependOn(&run_embedded_api_tests.step);
    // db.zig is also its own module (embedded_db_mod) rather than a file
    // reachable from embedded_mod's root, so its tests need the same
    // explicit treatment as the API fixtures above.
    const embedded_db_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embedded_db_mod,
        .use_llvm = @import("../../../build_support/embedded/source_owner.zig").llvmBackend(target.result),
        .filters = &.{
            "embedded db standalone catalog changes require the server after snapshot reopen",
            "embedded custom storage owns its physical namespace",
            "embedded db openLite persists documents in aflite file",
            "embedded db openLite close syncs unsynced batch before readonly reopen",
            "embedded db openLite propagates no_sync to aflite backend",
            "embedded db openLite does not fall back to internal bridge files",
            "embedded db liteStatus exposes storage stats work and capabilities",
            "embedded db liteStatus reflects explicitly configured remote inference",
            "embedded db liteStatus reports local inference request according to build support",
            "embedded db openLite can run ttl cleanup over aflite file",
            "embedded db openLiteHosted exposes manual maintenance capabilities",
            "embedded db openLite query_readonly rejects writes",
            "embedded db openLite persists schema json in aflite file",
            "embedded db portable relational restore is immediately readable and validated",
            "embedded db openLite persists index and enrichment catalogs in aflite file",
            // Quote-free prefix preserves the case with Zig 0.17 response files.
            "embedded db createLite files are openable through the CLI",
        },
    });
    const run_embedded_db_tests = addFilteredTestRunArtifact(b, embedded_db_tests);
    embedded_test_step.dependOn(&run_embedded_db_tests.step);

    const antfly_embedded_pkg_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_embedded_pkg_mod,
        .filters = &.{"pkg antfly embedded root"},
    });
    const run_antfly_embedded_pkg_tests = addFilteredTestRunArtifact(b, antfly_embedded_pkg_tests);
    const antfly_embedded_db_pkg_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_embedded_db_pkg_mod,
        .filters = &.{"pkg antfly embedded db"},
    });
    const run_antfly_embedded_db_pkg_tests = addFilteredTestRunArtifact(b, antfly_embedded_db_pkg_tests);
    const antfly_embedded_api_pkg_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_embedded_api_pkg_mod,
        .filters = &.{"pkg antfly embedded api"},
    });
    const run_antfly_embedded_api_pkg_tests = addFilteredTestRunArtifact(b, antfly_embedded_api_pkg_tests);
    const antfly_embedded_pkg_test_step = b.step("antfly-embedded-test", "Run the standalone antfly-embedded package compile test");
    antfly_embedded_pkg_test_step.dependOn(&run_antfly_embedded_pkg_tests.step);
    antfly_embedded_pkg_test_step.dependOn(&run_antfly_embedded_db_pkg_tests.step);
    antfly_embedded_pkg_test_step.dependOn(&run_antfly_embedded_api_pkg_tests.step);

    const antfly_client_pkg_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_client_pkg_mod,
        .filters = &.{
            "antfly client pkg compiles",
            "empty success statuses",
            "artifact model client",
            "backup and restore client",
            "personal connections",
            "query builder transport",
            "get index response timeout bounds the complete HTTP request",
            "list indexes response timeout bounds readiness preflight",
            "SQL client preserves typed parameters receipts and forbids replay",
            "SQL prepared client forbids replay and preserves exact owner identity",
        },
    });
    const run_antfly_client_pkg_tests = addFilteredTestRunArtifact(b, antfly_client_pkg_tests);
    const antfly_client_pkg_test_step = b.step("antfly-client-test", "Run the standalone antfly-client package compile test");
    antfly_client_pkg_test_step.dependOn(&run_antfly_client_pkg_tests.step);

    const root_test_skip_filters = [_][]const u8{
        "managed host simulation",
        "managed http host simulation",
        "managed http cluster simulation",
        "cluster simulation",
        "http host simulation",
        "simulation harness module compiles",
        "lsm backend simulation",
        "persistent sim ",
        "wal sim ",
        "index manager sim ",
        "db split sim ",
        "metadata VOPR",
        "chaos",
        "soak",
        "storage sim ",
        "modeled device",
        "wal group commit uses injected virtual clock",
        "wal can reopen on modeled storage device",
        "wal modeled ",
        "persistent modeled ",
        "index manager modeled replay fixtures stay green",
        "index manager modeled crash fixtures stay green",
        "db split modeled ",
        "serverless",
        "raft.",
        "HBC recall",
    } ++ hot_standby_test_filters;
    const lib_unit_default_filters = [_][]const u8{
        "context host caches catalog declarations",
        "context host cancels scoped planning",
        "context host pins graph and artifact controls",
        "external dense readiness requires complete artifact publication",
        "external embeddings index readiness does not require table doc coverage",
        "compiled CHECK",
        "relational contract",
        // Regressions previously selected only by unit-test-progress.
        "api.tables.test.metadata.table lsm status exposes wal retry and publication debt",
        "api.tables.test.metadata.table status encoder emits antfly-style shard map",
        "api.tables.test.metadata.table relational storage mode survives create and status round trips",
        "api.tables.test.metadata.table document storage mode remains optional in public schemas",
        "api.relational_contract.test.",
        "api.tables.test.metadata.table detail encoder includes replication source status and action hint",
        "api.tables.test.metadata.table status encoder canonicalizes embeddings indexes independent of JSON key order",
        "api.tables.test.metadata.table status includes observed dynamic field capabilities",
        "api.tables.test.metadata.table status merges query modes conservatively",
        "api.tables.test.metadata.table status encoder preserves enrichment summaries without producer configuration",
        "api.tables.test.metadata.table list projection redacts only enrichment producer configuration",
        "api.tables.test.metadata.schema update preserves read schema and adds versioned full-text index",
        "api.tables.test.metadata.schema update versions template-only changes",
        "api.tables.test.metadata.schema update avoids a generation for semantically identical JSON",
        "api.tables.test.metadata.schema update avoids a generation for explicit runtime defaults",
        "api.tables.test.metadata.schema update versions dynamic rule precedence changes",
        "api.tables.test.metadata.schema update versions inferred dynamic path changes",
        "api.tables.test.metadata.schema update versions validation-only changes",
        "api.tables.test.metadata.schema update rejects generation overflow",
        "api.tables.test.metadata.schema update can repair a legacy non-derivable schema",
        "api.tables.test.metadata.schema update regenerates algebraic config and preserves user knobs",
        "api.tables.test.metadata.schema update preserves compatible HLL definitions and rejects removed fields",
        "api.tables.test.metadata.query routing selects read schema full text index",
        "api.tables.test.metadata.query routing validates named full text retrieval and keeps schema filters separate",
        "api.tables.test.metadata.query routing leaves hierarchy child traversal index free",
        "api.tables.test.metadata.query routing selects current versioned full text index",
        "api.tables.test.metadata.query routing preserves vector index and records read schema text index for filters",
        "api.tables.test.metadata.query routing selects read schema text index for vector-only structured filters",
        "metadata.reallocation_request.test.reallocation request membership contract is canonical and fail closed for legacy records",
        "metadata.topology_protocol.test.range membership is order independent and table scoped",
        "metadata.runtime_status_protocol.test.runtime status exposes only released compatibility profiles",
        "metadata.table_topology_mutations.test.restore preserves implicit source document identity across a new physical incarnation",

        "bedrock provider request helpers",
        "embedding provider request helpers",
        "restore job store is idempotent and fenced",
        "restore requests without idempotency keys create independent opaque jobs",
        "restore admission recovers generated identity after polled expiry",
        "restore expiry preserves durable ownership",
        "restore runtime store persists checkpoints and requeues interrupted work",
        "restore job store rejects oversized request state",
        "restore filesystem scope containment handles filesystem roots and component boundaries",
        "module compiles",
        "internal join maps resource and ownership failures to unavailable",
        "postgres libpq global permits are atomic and bounded",
        "postgres libpq permit saturation preserves zero-connection pools",
        "postgres libpq async reader services input while flushing and between results",
        "postgres libpq async reader rejects and clears additional results",
        "postgres libpq async reader observes cancellation after bounded wait before consuming input",
        "postgres libpq async reader returns cancelled before waiting or consuming input",
        "postgres libpq result decoding observes cancellation at periodic checkpoints",
        "postgres libpq global permit wait observes cancellation without a deadline",
        "postgres libpq pool wait observes cancellation without a deadline",
        "postgres libpq cancellation during connect polling closes the fresh connection",
        "managed embedder cancels an in-flight remote embedding request",
        "postgres libpq created replication snapshot cloning is allocation-failure safe",
        "postgres libpq weighted FIFO preserves a queued two-permit cutover",
        "postgres libpq timed out weighted head hands released capacity to follower",
        "postgres libpq cancelled FIFO head hands capacity to next waiter",
        "postgres libpq idle reclamation transfers only missing capacity",
        "postgres libpq reclamation leaves permit scheduling responsive",
        "postgres libpq connection-error sanitizer",
        "postgres libpq parser rejects truncate",
        "postgres libpq parser decodes pgoutput",
        "replication transactions group opaque checkpoints",
        "query embedding cache owns results and coalesces misses",
        "query embedding cache keys isolate security domains",
        "managed embedder deadlines bound provider pacing and transport",
        "remote capability invalidation fences active discovery",
        "managed embedder dimension probe validation modes",
        "split text windows compare pinned output identity across placement contracts",
        "managed embedding request overlays borrow capability cache synchronization",
        "managed embedder rejects malformed provider vectors",
        "managed embedder rejects unsupported execution namespaces",
        "managed embedder separates index and artifact lookup namespaces",
        "managed embedder validates sparse config with probe during normalization",
        "managed embedder routes antfly without api_url to local provider",
        "managed embedder artifact backed embedding translation",
        "managed embedder binds execution to catalog semantic producer identity",
        "managed embedder reuses an executable owner for producerless artifact consumers",
        "managed embedder catalog ownership rejects orphaned semantic producers",
        "catalog ownership rejects duplicate executable owners and endpoint mismatches",
        "metadata http client preserves artifact dependency conflicts",
        "managed embedder preserves coverage policy in storage config",
        "managed embedder admission follows the selected attachment transport",
        "managed embedder metadata",
        "managed embedder partitions and validates inline image data URIs",
        "remote generator batch streams attachments into one exact JSON body",
        "capability lease HTTP fields own storage",
        "asset producer runtime rejects empty borrowed media",
        "asset producer runtime derives coherent logical and wire result ceilings",
        "reader split windows share",
        "asset producer runtime applies result ceilings to non-model producers",
        "remote chunk runtime services do not require a local callback provider",
        "asset producer media invocation memory fails closed",
        "asset producer enforces media allocator and result contracts",
        "asset producer enforces invocation contracts",
        "asset producer bounds invocation contract resolution",
        "media part item embedding",
        "PDF render budget reserves the complete invocation peak",
        "semantic query planning reuses equivalent embeddings",
        "local owner conditional batch wire retains predicates without exposing remote authority",
        "system catalog cached capabilities retain shorthand scalar source names",
        "batch parser preserves oversized value errors",
        "batch parser accepts raw payload value under public request cap",
        "public batch parser rejects non-object documents while internal replay remains opaque",
        "batch parser safely rejects unsupported transform after initialized operations",
        "linear merge request parser accepts raw payload value under public request cap",
        "linear merge request parser rejects non-object records",
        "linear merge uses one ordered hash scan and delegates mutations to the HA batch source",
        "linear merge HTTP accepts scoped media and rejects an out of range mutation",
        "linear merge scoped parser requires exclusive bounds and a safe envelope",
        "linear merge scoped updates preserve gaps and finalize only the bounded retained inventory",
        "internal scan content hash mode round trips without public document fields",
        "http response uses its owning allocator",
        "public index contract exposes runtime status metadata",
        "public index config encoders redact coverage incarnation",
        "created nested response allowlists cover generated schemas",
        "public index config encoders preserve named media outputs with closed nested schemas",
        "public index config encoders redact nested credentials",
        "public index config encoders preserve enrichment objects on read",
        "metadata.table status uses public index projection for legacy graph artifacts",
        "public index config encoders retain credential-free provider urls",
        "public index config encoders omit root write-only producer documents",
        "created graph index response projects closed nested schemas",
        "created graph metric configuration projects closed nested schemas",
        "enrichment index status encodes worker lifecycle diagnostics",
        "compact index repair status keeps corrupt terminal state actionable",
        "data runtime report preserves compact managed repair admission state",
        "metadata status JSON preserves compact managed index admission state",
        "catalog sources without compact routing fail closed",
        "span routing uses compact catalog snapshot when available",
        "span routing confirms eventual misses with a linearizable compact snapshot",
        "route resolver confirms a table-present range miss linearly",
        "eventual span routing distinguishes snapshot timeout",
        "await route observes delayed publication without a polling sleep",
        "await route distinguishes persistent absence from capture timeout",
        "await route reports an expired pre-capture deadline as timed out",
        "route projection preserves order and remains bounded after capture",
        "pinned fanout rejects mismatched fence identity",
        "metadata routing server converts relative budget to local deadline",
        "metadata routing change client forwards an authority-scoped long poll",
        "metadata route authority client",
        "remote runtime status reports replay debt separately from active catch-up",
        "table storage status sums complete fresh shard disk usage",
        "metadata.table status encoder honors storage status overrides",
        "artifact enrichment request permits asset full text routing",
        "provisioned read cache retirement is allocation-free after entry installation",
        "provisioned read cache exclusive access drains active read leases",
        "provisioned group storage wires remote content to writer caches",
        "provisioned table write source drop table waits for active read cache lease",
        "provisioned table write source backup releases read cache exclusive before native snapshot copy",
        "write cache retirement is allocation-free after entry installation",
        "write cache transition locks use stable cache roles instead of addresses",
        "backend runtime durable lane runs inline jobs",
        "backend runtime durable lane leaves inline failed jobs owned by caller",
        "backend runtime threaded durable lane rejects jobs after owner close",
        "backend runtime threaded durable lane isolates bounded transaction recovery",
        "backend runtime API lane leases expose and release the interface",
        "backend runtime rejects API lane leases after shutdown begins",
        "backend runtime control lane leases are isolated from API leases",
        "backend runtime inference lane has an isolated bounded executor",
        "backend runtime separates native operation IO from outbound network IO",
        "backend runtime native API lane preserves filesystem errors across executors",
        "backend runtime exposes native API filesystem IO separately",
        "backend runtime rejects control lane leases after shutdown begins",
        "provisioned table write cache retires stale db when index metadata changes",
        "table runtime snapshot cache preserves active managed admission proof",
        "managed startup catch-up advances counterless incomplete dense repair",
        "db completed partial managed admission serves and retires redundant repair",
        "db status cannot reopen a quarantined generation from an older publication certificate",
        "db status retains certified canonical admission during shadow build handoff",
        "db managed admission recovers legacy terminal source coverage lag",
        "db initial replay repair retains certified canonical admission during shadow reconstruction",
        "db empty managed index does not invent generated coverage recovery debt",
        "db repair preflight retains a canonical generation completed after scheduler selection",
        "db coverage recovery admits a published generation after its admission marker retires",
        "provisioned leader admission rejects uncommitted writes under dense repair pressure",
        "api maintenance ",
        "embeddings index status ignores inactive stale catch-up progress once dense coverage is visible",
        "managed embeddings readiness ignores finalizing catch-up after rate-limit recovery",
        "managed embedder sends antfly media parts when local provider is configured",
        "managed embedder normalizes local admission overload across embedding modes",
        "partial coverage embeddings readiness counts skipped source units",
        "partial coverage embeddings readiness does not mask pending enrichment",
        "complete partial embeddings coverage is ready after active generation proof",
        "actionable repair remains visible while retained generation stays queryable",
        "serviceable full text replacement remains queryable while rebuilding",
        "progressive embeddings readiness exposes a queryable partial generation",
        "readiness evaluation cannot complete while convergence work remains",
        "readiness completion fences include every observation dimension",
        "missing target observation preserves serving snapshot and blocks only completion",
        "create table raw parser merges default full text with quickstart embedding index",
        "create table raw parser accepts its canonical full text output",
        "table contract rejects unsupported index kinds before admission",
        "table contract rejects graph configs the runtime cannot materialize",
        "table graph validation rejects runtime-invalid configs before catalog admission",
        "table contract preserves typed artifact-backed graph configuration",
        "table contract preserves graph metric configuration and rejects malformed nested values",
        "table contract rejects unknown fields in closed nested index objects",
        "table contract preserves boolean hard separators in chunked indexes",
        "table contract treats nullable nested index fields as omitted",
        "table contract preserves artifact-backed public full text indexes",
        "table contract accepts the transcriber enrichment shorthand",
        "table contract rejects invalid inline artifact enrichments before admission",
        "table contract normalizes public artifact enrichment request",
        "restore admission rejects an embedding artifact catalog without an executable producer",
        "extension lifecycle rejects artifact embedding consumers without executable producers",
        "extension lifecycle rejects duplicate executable artifact owners",
        "extension lifecycle requires stable identity for executable artifact owners",
        "managed embedding catalog normalization persists stable producer identity",
        "exact replacement protects only changed extension-owned state",
        "authoritative catalog mutation boundaries reject orphaned semantic producers",
        "public enrichment validation rejects invalid execution and producer config",
        "provisioned primary lookup lease fails on identity namespace mismatch",
        "inference pull recognizes help before model resolution",
        "inference run recognizes help before server startup",
        "inference pull classifies order independent value flags",
        "inference pull rejects flags from the other model domain",
        "inference runtime preserves effective process envelope provenance",
        "metadata.table generated field capabilities include schema dynamic templates",
        "metadata.table status exposes stable field capabilities",
        "metadata.table status promotes schema capability when runtime coverage is complete",
        "metadata.table status promotes schema geo capability when runtime coverage is complete",
        "metadata.table status does not promote mismatched index sort runtime capability",
        "metadata.table status does not advertise changed index sort direction before rebuild",
        "metadata.table status merges observed capabilities conservatively",
        "metadata.table debug encoder emits runtime schemas and index bindings",
        "api query builder preflight describes missing physical sort coverage with public sortable wording",
        "api query builder prompt exposes native sort capabilities",
        "api query contract preflight preserves a named full text index",
        "query builder preflight plan preserves exact named full text selection",
        "distributed query shard request preserves sorted cursor contract",
        "distributed sorted hit merge uses typed sort tuple ordering and cursors",
        "distributed shard validation rejects mixed scalar sort domains",
        "distributed merge rejects provably incomplete exact shard windows",
        "distributed merge rejects oversized shard windows",
        "distributed merge uses runtime schema for typed date cursors",
        "segment index sort metadata roundtrip",
        "segment merge drops index sort metadata until physical sort is preserved",
        "segment sorted merge normalizes legacy mixed numeric index sort domains",
        "segment sorted merge preserves index sort and remaps doc addressed sections",
        "dynamic template selector and mapping-option resolution",
        "parse document field mapping contract",
        "runtime schema derives internal doc values from sortable scalar mappings",
        "schema rejects sortable non-scalar dynamic mappings",
        "runtime schema derives and validates index sort metadata",
        "runtime schema lowers document field mappings to exact declared fields",
        "explicit document field mappings take precedence over dynamic templates",
        "document field mappings deduplicate compatible paths and reject conflicts",
        "write validation enforces table-wide exact mappings across document types",
        "composed schemas lower only unconditional equivalent exact mappings",
        "runtime schema retains shorthand exact scalar declarations as non-sortable capabilities",
        "metadata.schema update ignores shorthand capability declaration order",
        "schema rejects sortable non-scalar document field mappings",
        "parse rejects document field mappings incompatible with their schema value domain",
        "write validation rejects values that cannot populate explicit physical mappings",
        "table schema parses canonical ttl policy and explicit removal",
        "schema merge patch preserves unrelated fields and removes ttl",
        "runtime schema field capability helpers classify mapped sortability",
        "schema serialization rejects unsorted or duplicate exact fields",
        "sorted exact fields resolve before wildcard templates and find subfields without allocation",
        "document mapper accepts match-mapping-type dynamic template index_sort field",
        "document mapper emits mapped keyword subfield postings and typed doc values",
        "exact document mappings do not leak through dynamic leaf-name fallback",
        "nested exact mappings do not consume their parent value as a multi-field",
        "distributed merge accepts cursors across the logical numeric domain",
        "sorted segment bounds compare across the logical numeric domain",
        "native sort execution accepts cursors across the logical numeric domain",
        "document mapper emits schema-derived mapped keyword subfield coverage",
        "document mapper omits multi-valued mapped keyword subfield typed doc values",
        "document mapper flushes schema index_sort segments in physical sort order",
        "document mapper validates schema index_sort field capabilities",
        "document mapper emits schema geo point typed doc values",
        "typed doc values bytes round-trip",
        "typed doc values exact numeric domain round-trip and comparison",
        "typed doc values coverage admission honors cancellation deadline and contention",
        "cover bounding box enforces budget with hashed deduplication",
        "cover bounding box rejects invalid bounds",
        "geo distance filter",
        "geo bbox filter refines indexed geohash candidates",
        "geo filter candidate precision adapts to selective boxes",
        "geo bbox coarse candidates expand max precision geohash terms",
        "geo bbox dense coarse candidates fall back to exact doc values",
        "geo bbox filter supports antimeridian wrapped longitude ranges",
        "geo distance filter uses indexed candidates across antimeridian",
        "geo shape filter point in polygon",
        "document mapper preserves unsigned numeric doc values beyond i64 as u64",
        "schema-derived keyword subfield backs native sort execution",
        "sort value comparison defines canonical scalar order",
        "sort execution plan dimension names are stable for profiles",
        "sort cursor contract classifies arity separately from type",
        "json sort values reject non-replayable numeric values at API boundaries",
        "stored json debug sort honors runtime missing null policy",
        "stored json debug sort normalizes runtime datetime values",
        "score sort source detection rejects non-scoring text queries",
        "vector score order helper is limited to internal score tuple decoration",
        "score sort rejects hits without finite scores",
        "native sort zero limit avoids generic collector decoration",
        "text doc values sort zero limit avoids budget and decoration",
        "match_all candidate sort rejects direct score sort execution",
        "match_all native candidate sort zero limit avoids decoration",
        "match_all native ordinal doc values zero limit avoids budget and decoration",
        "match_all native stream sort zero limit counts without decoration",
        "match_all id seek zero limit exposes internal sort profile when sampled",
        "match_all id seek zero limit respects cursor bounds exactly",
        "match_all native candidate sort applies cursor before admission",
        "match_all unordered source loads selected hits through projected batch",
        "vector score top k sort profile uses common sort vocabulary",
        "native sort planner classifies mapping and cursor rejection reasons",
        "text score query exposes score top k sort profile",
        "native text sort planner requires live segment index sort coverage for sorted executor",
        "native text sort planner ignores fully deleted legacy segments for index sort coverage",
        "text field sort uses sorted segment membership path when index sort matches",
        "text projected source load rejects expired deadline before stored load",
        "text projected source batch preserves selection and cleans up failed hydration",
        "native numeric sort rejects non-finite doc values",
        "mixed numeric concrete sort keys share one cursor domain",
        "native sort coverage diagnostics classify physical doc value failures",
        "native sort cold coverage validation observes request deadline and cancellation",
        "sort uses native text doc values without stored json fallback",
        "required native sort does not fall back to stored json on doc value miss",
        "native doc values plan enforces native values even with non-requiring loader",
        "native doc values plan rejects runtime value kind mismatch",
        "required native sort fails on absent physical doc value section",
        "required native sort fails on sparse doc value entry miss",
        "pattern native pointer scalar filters",
        "pattern typed structured filters accept explicit path alias",
        "pattern typed structured filters reject ambiguous field and path aliases",
        "pattern typed structured filters reject malformed and unbounded ranges",
        "pattern geo structured filters reject invalid coordinates",
        "exact structured ID filters resolve without a secondary index",
        "dense and sparse search reject unsupported exact sort page options",
        "dense projected source load rejects expired deadline before load",
        "match_all sorted segment seek merges sorted segments and applies cursors",
        "match_all sorted segment seek honors deleted old sort values after upsert",
        "match_all sorted segment seek uses cursor seek within each segment",
        "match_all sorted segment seek enforces scan budget",
        "match_all sorted segment seek checks deadline while scanning",
        "match_all sorted segment seek zero limit returns profile without scanning",
        "match_all projected source load rejects expired deadline before batch load",
        "projected source batches",
        "match_all rejects sorted pages with unresolved stored pattern filters",
        "match_all rejects cursor pages with unresolved stored pattern filters",
        "match_all rejects field sort without native doc values",
        "match_all rejects score sort without score-bearing source",
        "composed search rejects exact field sort across embedding sources",
        "composed text exact sort preserves owned native component profile",
        "composed exact sort validates component sort tuples",
        "composed text exact sort surfaces missing component profile",
        "declared runtime sortable field capability reports covered queryable state",
        "declared runtime geo field capability reports covered filterable state",
        "retrieval graph navigation",
        "retrieval agent treats aggregations as first-class tool capability",
        "retrieval agent requires filter and aggregate tools for filtered aggregations",
        "retrieval agent ignores empty map-valued tool fields for policy and strategy",
        "retrieval agent supports roots tree search",
        "annotate tree document prefers graph path branch metadata",
        "retrieval agent isolates query predicates while applying accumulated filters",
        "retrieval agent installs canonical mandatory predicates once",
        "retrieval agent generation uses the canonical generator and chain contract",
        "retrieval agent generation preserves canonical chain order and retry policy",
        "retrieval agent generation requires a canonical generator when the step is present",
        "retrieval agent authenticated row filter conjoins generated filter",
        "retrieval agent binds source authorization",
        "query builder infers graph multi hop pattern from intent",
        "query builder maps canonical graph queries",
        "retrieval root scan pushes row inclusion and exclusion predicates into one filter",
        "retrieval contains filter treats wildcard operators as literals",
        "api query contract graph evaluation preserves base hit paging and shard windows",
        "distributed reranking widens retrieval and stays coordinator owned",
        "reranker candidate and output windows have distinct bounds",
        "reranker admission precedes candidate rendering",
        "reranker component paging includes the post-rerank offset",
        "reranker paging preserves the underlying retrieval total",
        "reranker templates render media into image documents",
        "reranker rendering parses only helper directives",
        "query dependency errors expose a stable JSON retry contract",
        "wildcard matching distinguishes operators from escaped literals",
        "wildcard literal escaping round trips metacharacters",
        "wildcard search plans preserve escaped exact literals and prefixes",
        "wildcard filter with prefix star",
        "wildcard filter with suffix star",
        "wildcard filter with question mark",
        "wildcard filter seeks by literal prefix in large term dictionary",
        "wildcard filter without operators uses one exact lookup",
        "wildcard filter with leading operator still scans the whole dictionary",
        "fuzzy filter finds similar terms",
        "fuzzy filter prunes dead dictionary prefixes without decoding them",
        "fuzzy filter pruning matches the unpruned reference on a mixed dictionary",
        "regexp filter prunes dead dictionary prefixes without decoding them",
        "highlight exact terms",
        "highlight with stemming",
        "highlight span offsets",
        "highlight contains matcher marks bytes inside and across tokens",
        "keyword matchers highlight a whole value across three words",
        "highlight clips a match wider than its fragment",
        "highlight offsets follow stored text through character filters",
        "substring highlights include repeated and crossing occurrences",
        "fuzzy highlights respect prefixes and long tokens",
        "highlight prefix wildcard fuzzy and regexp matchers mark whole tokens",
        "highlight fragments respect size and count limits",
        "substring field queries lower to suffix-dictionary prefix lookups",
        "attachHighlights marks analyzed, prefix, and substring matches on stored source",
        "named highlight queries use their own index analyzers",
        "highlight fragment limit applies across queries and array items",
        "limited highlight window retains nearby matches from other queries",
        "fuzzy phrase clauses highlight matched surface terms",
        "runtime schema derives substring companions",
        "api query contract parses public hierarchy controls",
        "api query contract rejects public filters beyond the traversal depth budget",
        "algebraic wildcard helpers preserve escaped literals",
        "algebraic traversal intersects query-scoped node admission",
        "traverse preserves table-scoped identities across result dedup and algebraic fallback",
        "traverse counts only target-admitted nodes toward result limit",
        "graph query engine shares traversal work across start nodes",
        "stored graph weights are finite and non-negative",
        "relationship predicates",
        "graph relationship protocol gates",
        "canonical graph metadata responses",
        "graph algebraic provenance",
        "distributed graph identity hashing",
        "JSON decimal comparison",
        "traversal decimal weight filters",
        "fact temporal predicates",
        "derived worker pause",
        "exact two-edge pattern preserves same type parallel relationship matches",
        "canonical graph admission preserves and validates weight bounds",
        "graph edge type policy is byte-bounded UTF-8",
        "graph durable writes reject invalid edge types before mutation",
        "graph edge encoding round-trip",
        "canonical graph result node path is self-consistent",
        "canonical path weight sum rejects non-finite accumulation",
        "joining paths is allocation-failure safe",
        "path weight overflow has a stable public diagnostic",
        "anchor scans have an independent request-wide budget",
        "retained expansion state has an explicit byte ceiling",
        "retained lease accounts allocation replacement peak",
        "retained lease rejects allocation replacement peak without leaking",
        "traversal preflights live frontier admission before ownership transfer",
        "traversal ancestry and returned paths share retained state budget",
        "traversal selected fact relationships are allocation failure safe",
        "graph metadata table routing",
        "graph endpoint routing ignores nested tags",
        "projected MATCH rows reserve and release retained output bytes",
        "shortest path preflights live frontier admission",
        "shortest path retained payloads use the shared request budget",
        "consumed path state detaches its request-scoped release hook",
        "distributed bounded paths retain non-dominated cost and depth labels",
        "distributed min-hop paths stream bounded pages and admit each vertex once",
        "distributed min-hop pages preserve",
        "distributed min-hop page ownership",
        "api http graph operator limits",
        "distributed frontier reservations precede allocation and release on deinit",
        "anchor-only aggregate fails closed at the shared anchor scan ceiling",
        "k shortest paths preserve parallel typed edge identities",
        "k shortest paths share one cumulative work budget across spur searches",
        "conjunctive reverse expansion",
        "conjunctive fixed and variable edges preserve self loops without reusing relationships",
        "conjunctive match supports branches anti joins inequality and optional nulls",
        "conjunctive validation rejects disconnected and unused aliases",
        "conjunctive validation bounds total recursive pattern shape",
        "exact conjunctive aggregate does not inherit row expansion window",
        "exact distinct aggregates share a fail-closed identity and byte budget",
        "conjunctive matcher admits anchors before alias evaluation",
        "prevalidated conjunctive anchors skip duplicate checks but reached nodes remain guarded",
        "conjunctive anchor selection prefers filters and ignores declaration order",
        "bounded conjunctive matches stream complete rows before the intermediate-state budget",
        "variable length conjunctive edge preserves simple path multiplicity",
        "conjunctive cycle closure survives node admission deduplication",
        "conjunctive reverse expansion uses the declared cross-table source alias",
        "cross-table reverse variable expansion fails closed before reading adjacency",
        "cross-table both preflights every physical source before streaming",
        "conjunctive cross-table directions use physical source routing in every execution mode",
        "complete graph match anchors discard retrieval shaping",
        "complete graph match anchor scan is independent per named operation",
        "complete graph match anchor scan reports native filter coverage failures",
        "qualified graph endpoint requires coordination for a single source group",
        "exact two-edge pattern uses typed batch probes without paths",
        "exact two-edge probe plan is equivalent to generic expansion",
        "exact two-edge probe honors incoming final direction",
        "exact two-edge probe preserves fixed-edge self loops",
        "exact endpoint constrains the final pattern step before limiting",
        "exact pattern targets preserve table identity",
        "inapplicable exact plan does not consume generic fallback budget",
        "graph exact edge probes stay aligned and preserve payloads",
        "graph bounded adjacency pages preserve order and fail before budget overflow",
        "api http client preserves remote graph edge budget exhaustion",
        // Own the complete fast API query module as one stable lane. Exact
        // per-test entries let new admission and ownership regressions compile
        // out of CI until somebody remembered to extend this list.
        "api.query.",
        "graph operation execution order is independent of declaration order",
        "graph operation execution order rejects cycles",
        "graph query dependency sorting enforces request-wide operation bounds",
        "graph query dependency sorting accepts path result endpoints",
        "stateful path results materialize endpoint nodes for result refs",
        "pattern response omits paths unless requested",
        "canonical graph binding responses require exact projected alias sets",
        "graph aggregate response preserves exact decimal counts",
        "graph aggregate response fails closed on missing or inexact results",
        "graph response encoding requires exactly one result per traversal operation",
        "canonical path responses require one terminal node per path",
        "canonical traversal responses keep paths on bounded result nodes",
        "canonical graph paths preserve table-qualified node identities",
        "canonical graph path objective exposes max weight product",
        "canonical graph path metadata safely reads legacy non-object records",
        "canonical graph result nodes fail closed outside the public contract",
        "canonical graph path edges enforce durable type policy",
        "remote canonical graph nodes reject invalid identity and depth domains",
        "remote canonical graph result stats and aggregate exactness fail closed",
        "api query contract preserves algebraic graph path provenance",
        "api query contract owns the admitted graph wire for exact proxying",

        "graph wire envelope validates canonical and removed fields",
        "graph wire envelope validates exact operation set once",
        "graph wire envelope preserves allocator failures",
        "graph response encoding checks admitted operations for plan drift",

        "canonical graph contract rejects modes without exact public execution",

        "api query contract preflight summarizes query lanes and result refs",
        "parse supported graph queries accepts pattern requests",
        "graph node filters reject analyzer-backed text clauses",
        "canonical graph document filter variants cross the public storage boundary",
        "canonical graph boolean field filter has one unambiguous root",
        "raw graph admission rejects recursive edge shapes above the contract budget",
        "parse supported graph queries accepts branches predicates optional groups and counts",
        "parse supported graph queries rejects distinct field on count all",
        "graph query dependencies require compatible explicit outputs",
        "resolve graph selector fails closed for unbounded paged result refs",
        "distributed graph edges request preserves typed graph edge access path",
        "distributed graph edge reader routes outgoing and fans out incoming adjacency",
        "distributed graph edges response round trips owned edges",
        "distributed graph expand request preserves algebraic semiring planning flag",
        "distributed graph complete anchors require the source snapshot",
        "distributed graph complete anchor pages require strict cursor order",
        "distributed graph paged anchors use page completion instead of cursor-relative totals",
        "distributed graph paged execution trusts only source-filtered anchors across cursor pages",
        "distributed graph retries once on topology change and succeeds",
        "distributed graph stops after single retry on repeated topology churn",
        "distributed graph duplicate distinct aggregates share one result payload",
        "distributed graph exact distinct stream budget spans cursor pages",
        "distributed graph exact distinct budget spans named operations",
        "distributed graph canonical MATCH admission excludes retrieval predicates",
        "distributed graph target refs are table exact while raw keys remain wildcard",
        "distributed graph MATCH binding refs preserve table identity and deduplicate",
        "distributed graph executes result dependencies before declaration order",
        "distributed canonical path weight is the checked raw edge sum",
        "distributed K path identity preserves parallel typed edges",
        "distributed Yen edge exclusions preserve table-qualified path identity",
        "distributed graph supports legacy pattern step reverse directions exactly",
        "pattern hit shaping is lazy but preserves graph dependencies",
        "graph result refs select one MATCH binding without duplicate seeds",
        "distinct graph aggregates include table identity",
        "db unfiltered graph search retains algebraic execution",
        "db preflightSearchRequest validates live lane bindings",
        "db graph search filters result nodes and hidden traversal intermediates",
        "db graph shortest path searches through admitted alternatives",
        "db graph artifact external node targets return ids without document hydration",
        "db graph hydration rejects table-qualified entity nodes in local snapshots",
        "db complete-snapshot scope expands graph traversal through tagged entity nodes",
        "db index repair streams graph artifact rebuild in batches",
        "db graph untimed migration restores source order and direct contributor precedence",
        "api distributed graph cross-table hydrate enforces target authorization",
        "public table query handler maps exact graph execution failures",
        "unsupported graph diagnostics identify the rejected operation feature",
        "authenticated single-group graph queries require distributed coordination",
        "single-group graph requests carry the complete-snapshot execution scope",
        "generic shard query wire preserves admitted canonical graph operations without reparsing",
        "generic shard query wire fails closed without an admitted graph fragment",
        "generic shard query wire never drops graph table authorization",
        "graph edge metadata accepts only the public object shape",
        "unsupported graph query modes fail closed",
        "parseRemoteSearchResult preserves typed graph rows and hydrated documents",
        "parseRemoteSearchResult preserves canonical graph path table identities",
    };
    const lib_unit_filters = selectTestFilters(b, &lib_unit_default_filters);
    const lib_unit_tests = b.addTest(.{
        .name = @import("test_owner_names.zig").root_unit,
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{ "api module compiles", "metadata module compiles" }, lib_unit_filters),
        // The API anchor retains a broad type graph. Give this owner a stable
        // label and its measured floor, separately from its local partition.
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss(@import("test_owner_names.zig").root_unit, b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_unit_tests = b.addRunArtifact(lib_unit_tests);
    addRuntimeTestFilters(b, run_lib_unit_tests, lib_unit_filters);
    // The broad root discovery anchor may retain API tests after a merge adds
    // imports. Keep this stateful error-path test in its dedicated API shards.
    run_lib_unit_tests.addArgs(&.{
        "--skip-test-filter",
        "cluster backup retains its fenced attempt after an ambiguous table outcome",
    });
    for (root_test_skip_filters) |filter| {
        run_lib_unit_tests.addArgs(&.{ "--skip-test-filter", filter });
    }
    // Keep retrieval's unit/contract gate independent of the HTTP-linked
    // serving harness pulled in by root-test. Reuse the same root module and
    // runner, with only retrieval tests selected for code generation.
    const retrieval_filters = &[_][]const u8{ "api.agent_context.", "api.retrieval_agent.", "api.document_renderer.", "api.web_search.", "api.web_fetch.", "api.agent_tools.", "api.research_agent.", "api.research_jobs." };
    const retrieval_selected_filters = selectTestFilters(b, retrieval_filters);
    const retrieval_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{ "api module compiles", "metadata module compiles" }, retrieval_selected_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_retrieval_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, retrieval_tests, retrieval_selected_filters);
    b.step("antfly-retrieval-test", "Run retrieval agent contracts and navigation regressions").dependOn(&run_retrieval_tests.step);

    const root_test_step = b.step("root-test", "Run root-module contracts and HTTP runtime regressions");
    root_test_step.dependOn(&run_lib_unit_tests.step);
    // Rendering policy contracts do not need the broad API/metadata anchors.
    // Keep this inexpensive owner available for schema/provenance changes.
    const render_policy_tests = b.addTest(.{
        .name = "document-render-policy-tests",
        .root_module = antfly_test_mod,
        .filters = &.{"OCR sampling"},
        .max_rss = 4 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("document-render-policy-test", "Run focused OCR rendering configuration, identity and provenance contracts")
        .dependOn(&addFilteredTestRunArtifact(b, render_policy_tests).step);

    // Keep the real ordered apply/child-publication migration check separate
    // from the inexpensive policy/codec owner above.
    const unit_upgrade_tests = b.addTest(.{
        .name = "document-unit-upgrade-tests",
        .root_module = antfly_test_mod,
        .filters = &.{"ordered artifact inventory unit chunk callback reconstructs publishes and retires accepted inputs"},
        // Measured safe native compilation peaked at 8.64 GB. Keep this
        // explicit integration owner bounded without inflating the codec gate.
        .max_rss = 10 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("document-unit-upgrade-test", "Verify persisted v5 child publication and subsequent v6 replacement through ordered apply")
        .dependOn(&addFilteredTestRunArtifact(b, unit_upgrade_tests).step);

    const graph_capability_filters = selectTestFilters(b, &.{
        "unsupported graph diagnostics identify the rejected operation feature",
        "graph capability diagnostic",
        "authenticated single-group graph queries require distributed coordination",
    });
    const graph_capability_tests = b.addTest(.{
        .name = "graph-capability-tests",
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{ "api module compiles", "metadata module compiles" }, graph_capability_filters),
        .max_rss = 7 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-graph-capability-test", "Run graph capability admission and request-owned diagnostic contracts")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, graph_capability_tests, graph_capability_filters).step);

    const lib_bedrock_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"bedrock provider request helpers"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_bedrock_tests = addFilteredTestRunArtifact(b, lib_bedrock_tests);
    const lib_bedrock_test_step = b.step("antfly-inference-bedrock-test", "Run focused Bedrock provider tests");
    lib_bedrock_test_step.dependOn(&run_lib_bedrock_tests.step);

    const api_http_runtime_default_filters = [_][]const u8{
        "HTTP managed table principal",
        "FK publication",
        "backup cohort admission waits for producer drain",
        "backup cohort ambiguous publication",
        "backup cohort recovery binds published owner seals",
        "MCP restore forwards destination policy",
        "api http server serves fielded full-text search through mcp tools",
        "backup preparation preserves interruption errors",
        "backup preparation reports missing decoders",
        "external lake read refresh hints coalesce",
        "admission routing",
        "native memory",
        "SQL command producer native",
        "httpx internal control routes call typed operations directly",
        "caller cancellation does not interrupt protected child work",
        "httpx SQL dispatch preserves imported executor authority including unavailable views",
        "httpx SQL reports definite one-shot write nonadmission when execution is full",
        "httpx SQL read release fences encoded pages and materialized results after regrant",
        "SQL pgwire dispatch preserves imported executor authority including unavailable views",
        "httpx antfly ChatGPT connector policy",
        "storage-kernel query request preserves final projection while raw retrieval defers it",
        "api http server executes direct foreign table query through registry",
        "api http server executes direct foreign table aggregations through registry",
        "unconfigured remote catalog authority skips background work without borrowing internal credentials",
        "usermgr openapi module generates extractor surface for routed endpoints",
        "generated extractors: path param structs exist",
        "generated extractors: route table covers public API",
        "artifact enrichment accepts typed chunker and rejects ambiguous legacy config",
        "artifact enrichment list does not expose internal JSON or producer credentials",
        "typed enrichment producer and graph scorer normalize to legacy storage fields",
        "empty legacy graph scorer remains a deterministic resolver",
        "staged restore published metadata wins cancellation only after every owner opens",
        "staged restore worker publishes a dependency complete mixed native cohort",
        "staged restore worker rebuilds a dependency complete mixed portable cohort",
        "staged restore worker rewrites retained acknowledged writes and reopens hidden mixed owners",
        "staged restore native handoff",
        "httpx antfly schema update returns full table status after projection",
        "httpx antfly schema update owns self partial support and requires coordinated publication",
        "httpx document and artifact release rejects stale admission after policy restoration",
        "httpx schema rewrite authorizes incoming dependencies before source admission",
        "httpx schema rewrite accepted job atomically stores draft and preserves idempotent live schema",
        "httpx restore owner accepts bounded rewrite source chunks above legacy control limit",
        "httpx hidden handoff receipt rejects public caller even in legacy internal mode",
        "httpx FK source control rejects missing service token in legacy internal mode",
        "httpx private index claims",
        "private index claim client",
        "httpx private index control",
        "private index control client",
        "httpx source scope control",
        "hidden generation handoff receipt requires exact scoped read-index request",
        "hidden generation handoff identity requires exact scoped read-index request",
        "httpx schema patch merges at the authority and accepts version zero ETag",
        "httpx relational row query mutation endpoints enforce exact versions and schema epochs",
        "httpx SQL",
        "api.sql.execution.execution.",
        "api.sql.execution.managed_relation.",
        "api.sql.transport.pgwire.",
        "SQL schema cache",
        "SQL catalog",
        "SQL policy DDL",
        "api.row_policy_publication_coordinator.",
        "api.row_policy_install.",
        "api.relational_fk_generation_publication.",
        "api http row policy signer",
        "SQL native session",
        "SQL session metadata",
        "SQL session overlay",
        "SQL JSON null",
        "SQL staged",
        "SQL retained native scan",
        "system catalog",
        "backup heartbeat ",
        "table storage creation intent survives",
        "model-directed",
        "tool query builder",
        "agent conversation",
        "embedded canonical generation",
        "table contract admits and preserves multi-source index requests",
        "table contract enforces stable graph source identities and numeric targets",
        "table contract admits and projects explicit embedding vector space",
        "table contract admits embedding indexes backed by configured inference connections",
        "table contract retains pinned embedding identity through table and index admission and responses",
        "create index request defers upstream artifact resolution to merged catalog",
        "table contract rejects malformed multi-source members",
        "table contract rejects ambiguous index source spellings",
        "table contract preserves typed artifact-backed graph configuration",
        "created index configs normalize single-source input forms",
        "merged index metadata validates artifact consumer references",
        "index metadata closes neighbor context graph index references at admission",
        "graph config accepts canonical single-source mappings without a discriminator",
        "created graph index response projects closed nested schemas",
        "index encoders expose graph sources once in normalized config",
        "api http client round-trips public status and internal capability routes",
        "api http client requires explicit not-proposed marker and tracks delivery phase",
        "online merge catalog rejection requires a not-proposed receipt before cancellation",
        "unrecognized routing responses never authorize a second identified proposal",
        "identified forwarding escapes a literal table",
        "index activation client preserves progress and transport classifications",
        "api http retryable embedding failures provide retry guidance",
        "api http server obtains query embedding policy from resource manager",
        "api http query budget rejection response exposes stable sort reason",
        "api query contract enforces provider-specific reranker candidate limits",
        "api query contract targets named full text retrieval without changing primary filters",
        "metadata.query routing validates named full text retrieval and keeps schema filters separate",
        "encode query request preserves the singular named full text selector across shard forwarding",
        "api http stale hierarchy cursor response is actionable and machine readable",
        "api http server preserves public query availability errors",
        "public table query handler preserves retryable failure status",
        "public document artifact manifest handler returns summary and raw state",
        "public document artifact reprocess handler returns accepted",
        "storage artifact inspection carries the reprocess intent across the owner boundary",
        "api http unsupported unsorted query response is machine readable",
        "api http unsupported hierarchy grouping response uses the public contract",
        "api http point lookup retries bounded local readiness races",
        "api http retry clock translates native query deadlines",
        "api http retry sleep is bounded by request deadline",
        "api http transient read retry honors expired request deadline before source query",
        "api http transient read retry stops before source query when client cancellation is signaled",
        "api http authenticated hierarchy traversal keeps row and producer grants without a graph callback",
        "api http hierarchy traversal preserves policy and cursor across remote hydration seam",
        "api http public sort gate accepts synthetic hierarchy child positions",
        "api http public sort capability gate validates mapped sortable fields",
        "api http public sort capability gate fails closed for uncovered observed dynamic fields",
        "api http server create table with local writes waits for projected write quorum",
        "api http server rejects oversized table definitions before parsing across public and MCP",
        "api http server reports exhausted table mutation authority consistently",
        "api http server marks every proven table mutation pre-admission failure",
        "api http server retries only pre-admission public table drop failures",
        "ambiguous mutation response is explicitly non-retryable",
        "authoritative catalog mutation boundaries reject orphaned semantic producers",
        "stamped catalog mutations retain their commit stamp when the post-commit round fails",
        "public index mutations preserve an explicit outcome-unknown contract",
        "api http server exposes ambiguous index mutations without a replay signal",
        "routed table mutation preserves hop budget for provably unsent request",
        "api http server create index installs exact visible config and defers lagging projection",
        "table-wide native vector work does not block an independently ready index",
        "api http server drop table observes metadata absence before local cleanup",
        "status source reports an absent linearizable read capability without failing",
        "status source rejects every partial routing capability",
        "table read source distinguishes unavailable physical capability observation",
        "generated route policy inventory is unique and describes wire modes",
        "linked API dispatch preserves kernel-owned ingress policy",
        "linked API route manifest preserves internal scan response streaming",
        "opaque host middleware protects direct internal routes across the kernel ABI",
        "linked transport projects the universal request cancellation callback",
        "linked transport admits a streaming body before the kernel pulls it",
        "httpx production path sheds 128 abandoned queries and preserves control recovery",
        "httpx write admission rejects saturated table mutations",
        "httpx request lifecycle hook suspends after admission without leaking capacity",
        "httpx owned response preserves retryable JSON metadata",
        "httpx lake query delivery requires a transport",
        "httpx inference connection uses the configured shared admission owner",
        "local inference connection admission is owned exactly once by its target",
        "httpx inference connection requires inference write permission",
        "httpx inference connection propagates failures after stream commit",
        "httpx retrieval SSE",
        "httpx retrieval read failures preserve retryable JSON and conflict status",
        "httpx agent generation",
        "query builder incomplete generation",
        "retrieval agent sse",
        "retrieval agent streaming emits go-shaped tree",
        "httpx inference gateway",
        "linked API route manifest",
        "api kernel includes inference gateway",
        "provider registry gateway",
        "inference connection invocation forwards streaming and deadline through stable target ABI",
        "inference invocation remaining deadline rounds up and expires",
        "inference connection ABI reclaims partial responses on target failure",
        "inference connection ABI rejects malformed responses without dereferencing invalid ownership",
        "local inference connection ABI retains C layout and validates capabilities",
        "local inference response validation contains malformed ownership",
        "inference connection invocation requires inference write permission",
        "graph metric operational actions require table admin permission",
        "httpx inference connection preserves upstream retry guidance",
        "api http client retries windowed key issuance",
        "api http client preserves exact-group join unavailability and absence",
        "api http client distinguishes invalid restore sources from retryable owners",
        "distributed join rejects a delayed",
        "distributed join translates native and borrowed deadline boundaries",
        "distributed join context forwards one absolute deadline to every query callback",
        "distributed graph translates native worker and catalog deadline boundaries",
        "managed JSONB binds",
        "managed pgcrypto",
        "managed page projection",
        "managed row functions",
        "typed internal HTTP errors preserve conflict semantics",
        "api http index generation retry refreshes once and preserves readiness cancellation and deadlines",
        "api http retries identity generation and topology churn from a fresh query snapshot",
        "derived enrichment visibility guard observes cancellation and deadline",
        "db reverse graph probe rejects a deleted or replaced index incarnation",
        "api http client preserves group doc identity conflicts",
        "typed internal group reads preserve retryable resident storage failures",
        "transition observation preserves owner contention and failed storage proofs",
        "api http client preserves remote storage read contention",
        "httpx antfly reads preserve availability and terminal failures",
        "typed routed batch preserves forwarding cancellation and identity conflicts",
        "db graph search filters result nodes and hidden traversal intermediates",
        "internal transaction prepare preserves the version conflict without proving non-admission",
        "internal transaction prepare requires unambiguous conflict and non-admission evidence",
        "internal transaction HTTP responses prove not-proposed only before decision",
        "internal transaction ingress establishes and validates pre-decision deadline",
        "retained read ingress translates transport deadlines into the native owner clock",
        "internal read-index absence response requires typed native proof",
        "request admission bounds positive capacity and preserves unlimited mode",
        "request admission lease releases exactly once",
        "request admission metrics use the shared admission namespace",
        "gzip request completes with combined encoded and decoded budget",
        "shared application admission covers MCP query and write operations",
        "API kernel ABI rejects mismatched context and function-table prefixes",
        "linked API route manifest preserves internal scan response streaming",
        "scan stream preserves chunk backpressure without buffered fallback",
        "imported runtime I/O views override raw runtime including unavailable views",
        "API imported runtime capability struct retains versioned C layout",
        "API kernel create ",
        "API kernel failed fallible create releases unpublished state",
        "API kernel runtime I/O ",
        "DistributedCandidateSource",
        "DistributedEntitySink",
        "prefixUpperBoundAlloc",
    };
    const api_http_runtime_filters = selectTestFilters(b, &api_http_runtime_default_filters);
    const source_scope_http_auth_tests = b.addTest(.{ .root_module = api_http_runtime_test_mod, .filters = &.{ "httpx source scope control", "httpx source producer closure observe", "httpx source producer control", "httpx source legacy terminal", "httpx source legacy inventory" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("source-scope-http-auth-test", "Verify lifecycle RPC service authentication and conservative unknown outcomes").dependOn(&addFilteredTestRunArtifact(b, source_scope_http_auth_tests).step);
    const changefeed_http_tests = b.addTest(.{ .root_module = api_http_runtime_test_mod, .filters = &.{"httpx changefeed"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("changefeed-http-test", "Verify public changefeed HTTP request and authorization contracts").dependOn(&addFilteredTestRunArtifact(b, changefeed_http_tests).step);
    const resolver_adjudication_api_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "resolver adjudication public policy", "DistributedCandidateSource", "resolver curation status cloning", "httpx document and artifact release", "artifact graph expansion operators" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-resolver-adjudication-api-test", "Validate resolver adjudication admission and distributed candidate adapters")
        .dependOn(&addFilteredTestRunArtifact(b, resolver_adjudication_api_tests).step);

    const timeline_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/storage/statement_timeline.zig"),
            .target = target,
            .optimize = optimize,
            .strip = options.strip,
        }),
    });
    b.step("antfly-statement-timeline-test", "Check commit bounds and sparse visibility against exhaustive intersection")
        .dependOn(&b.addRunArtifact(timeline_tests).step);

    const statement_worker_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = &.{ "statement recovery", "metadata state leaves terminal rows", "metadata service can apply reconciliation plan proposals", "metadata split admission", "table topology admission separates ", "metadata reconciler retires only completed serving restore fetches", "metadata reconciler plans an automatic split from fresh group status", "metadata reconciler keeps primary placement while a requested split", "QuePaxa split planning", "metadata merge admission", "metadata reconciler nominates a statement merge", "metadata http service linearizable reads leave elections", "metadata read batches close before submission", "linearizable metadata read tracker", "metadata service cancels read barriers", "transition service invalidates completed observations", "metadata table topology protocol requires", "statement split reply binds the receiver", "restore staging authority HTTP rejects unscoped requests" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const statement_worker_run = addFilteredTestRunArtifact(b, statement_worker_tests);
    statement_worker_run.addArg("--require-no-skips");
    b.step("antfly-statement-frontier-worker-test", "Verify timeline recovery and admission against a live metadata voter")
        .dependOn(&statement_worker_run.step);
    const statement_frontier_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "snapshot key registry covers every durable projection class", "metadata raft apply store fences stale placement plans across drain cancellation and finalization", "metadata raft apply store statement frontier", "table topology mutation ", "metadata raft apply store rejects unmarked document CREATE before topology or catalog publication", "metadata.table storage extension preserves statement timeline" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-statement-frontier-test", "Verify statement activation, placement, recovery and portable snapshots")
        .dependOn(&addFilteredTestRunArtifact(b, statement_frontier_tests).step);

    // Keep full-size signing and checkpoint replay outside the quick gate.
    const statement_scale_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{"statement hybrid scale authenticates 4096 placements"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const statement_scale_run = addFilteredTestRunArtifact(b, statement_scale_tests);
    statement_scale_run.addArg("--require-no-skips");
    b.step("antfly-statement-proof-scale-test", "Verify 4096 Raft and QuePaxa hybrid statement proofs per backend across checkpoint and retry")
        .dependOn(&statement_scale_run.step);

    const resolver_namespace_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[8],
        .filters = &.{ "resolver curation namespace propagation", "snapshot key registry covers every durable projection class" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-resolver-namespace-test", "Validate durable namespace dependencies, bounded replay and restart inheritance")
        .dependOn(&addFilteredTestRunArtifact(b, resolver_namespace_tests).step);

    const enrichment_shorthand_api_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"enrichment shorthand"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-enrichment-shorthand-test", "Validate enrichment shorthand expansion into producer configs")
        .dependOn(&addFilteredTestRunArtifact(b, enrichment_shorthand_api_tests).step);

    const artifact_policy_filters = &.{ "enrichment shorthand", "artifact replacement" };
    const artifact_policy_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = artifact_policy_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-artifact-execution-policy-api-test", "Verify producer inheritance, typed transcription and policy continuation contracts")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, artifact_policy_tests, artifact_policy_filters).step);

    const admission_routing_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"admission routing"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("admission-routing-test", "Verify admission and validation identities through the production HTTP router")
        .dependOn(&addFilteredTestRunArtifact(b, admission_routing_tests).step);

    const memory_api_check = b.addTest(.{ .name = "memory-api-check", .root_module = api_http_runtime_test_mod, .filters = &.{"native memory"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("memory-api-check", "Compile native memory HTTP and MCP tests").dependOn(&memory_api_check.step);
    const memory_api_tests = b.addTest(.{ .root_module = api_http_runtime_test_mod, .filters = &.{"native memory"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("memory-api-test", "Verify native memory HTTP and MCP boundaries").dependOn(&addFilteredTestRunArtifact(b, memory_api_tests).step);
    b.step("install-memory-api-tests", "Install native memory contracts for cross-platform qualification")
        .dependOn(&b.addInstallArtifact(memory_api_tests, .{ .dest_sub_path = "memory-api-tests" }).step);
    const read_availability_filters = &.{
        "httpx retrieval read failures preserve retryable JSON and conflict status",
        "retrieval agent live pipeline fails with stable retryable read error",
        "native memory HTTP validates route and space without loading a model",
        "native memory HTTP and MCP share persistent storage and private provenance",
    };
    const cold_serving_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"cold serving"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-cold-serving-test", "Check cold catalog, document and group admission without a workload replay")
        .dependOn(&addFilteredTestRunArtifact(b, cold_serving_tests).step);

    const read_availability_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = read_availability_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-read-availability-test", "Verify retryable retrieval and memory ingress contracts")
        .dependOn(&addFilteredTestRunArtifact(b, read_availability_tests).step);
    const resolver_curation_api_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "resolver curation HTTP", "resolver curation progress", "resolver curation public policy", "DistributedEntitySink" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-resolver-curation-api-test", "Validate resolver curation HTTP policy and atomic entity updates")
        .dependOn(&addFilteredTestRunArtifact(b, resolver_curation_api_tests).step);

    const api_http_runtime_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = @import("../../../build_support/antfly/test_support.zig").compileFiltersWithAnchors(b, &.{ "api module compiles", "api HTTP runtime discovery" }, api_http_runtime_filters),
        // This API owner measured 22.45 GB in macOS Debug; reserve more than
        // 25% headroom. ReleaseFast measured 18.50 GB. Keep the unmeasured
        // Linux estimate unchanged; the runner caps aggregate compilation.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 28 else 19) else 7) * 1024 * 1024 * 1024,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_api_http_runtime_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        api_http_runtime_tests,
        api_http_runtime_filters,
    );
    b.step("install-api-http-runtime-tests", "Install the API runtime unit suite for cross-platform qualification")
        .dependOn(&b.addInstallArtifact(api_http_runtime_tests, .{ .dest_sub_path = "api-http-runtime-tests" }).step);

    const agent_generation_filters = &.{ "httpx agent generation", "query builder incomplete generation" };
    const agent_generation_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = agent_generation_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-agent-generation-test", "Verify public agent generation routing, controls and HTTP failures")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, agent_generation_tests, agent_generation_filters).step);

    const lake_api_default_filters = [_][]const u8{ "lake SQL", "external lake", "httpx SQL executes one relational page with exact integer parameters" };
    const lake_api_filters = selectTestFilters(b, &lake_api_default_filters);
    const lake_api_tests = b.addTest(.{
        .name = "lake-api-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = @import("../../../build_support/antfly/test_support.zig").compileFiltersWithAnchors(b, &.{"api module compiles"}, lake_api_filters),
        // The native ordering and sparse integration suite peaks at 27.89 GB
        // in macOS ReleaseFast codegen. Reserve 28 GiB, including headroom,
        // so the shared scheduler admits only one large API compiler at a time.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 28 else 7) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-api-test", "Run mounted API lake and SQL integration tests").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, lake_api_tests, lake_api_filters).step);
    const distributed_sql_api_filters = &.{"distributed SQL API"};
    const distributed_sql_api_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = distributed_sql_api_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("distributed-sql-api-test", "Verify distributed SQL worker RPC authorization")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, distributed_sql_api_tests, distributed_sql_api_filters).step);
    const relational_index_http_tests = b.addTest(.{
        .name = "relational-index-http-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "api http server unified relational index CRUD", "api http server serves table index metadata routes", "index maintenance actions require table admin permission" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-relational-index-http-test", "Run unified relational index CRUD and document index compatibility").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, relational_index_http_tests, &.{ "api http server unified relational index CRUD", "api http server serves table index metadata routes", "index maintenance actions require table admin permission" }).step);
    const gateway_default_filters = &.{ "httpx inference gateway", "linked API route manifest", "api kernel includes inference gateway", "provider registry gateway", "httpx inference connection", "local inference connection admission", "internal service credentials cannot authorize public inference routes", "trusted principal inference operations" };
    const gateway_filters = selectTestFilters(b, gateway_default_filters);
    const gateway_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = gateway_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-inference-gateway-test", "Run named inference gateway contract tests").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, gateway_tests, gateway_filters).step);
    const artifact_http_filters = &.{
        "api managed workflow storage",
        "api agent jobs delegate only rebuildable credentials and stop when they are revoked",
        "external lake native released filesystem objects migrate",
        "api http server join partition worker tracks matched right ids",
        "query builder runtime preflight injects mandatory row filter",
        "httpx document and artifact release fences buffered ranked, agent and graph replies after regrant",
        "artifact graph expansion",
        "api http point lookup retries bounded local readiness races",
        "distributed graph root probe retires resolved keys between shard waves",
        "reranker templates render media into image documents",
        "artifact repair body",
        "artifact repair query params",
        "document artifact routes declare",
        "artifact operations apply source document",
        "API catalog adapter preserves compact routing for artifact reads",
        "context statement issuer",
        "statement SQL corpus",
        "Cypher context footprint",
        "ranked generated source",
        "api http mandatory row filters admit vector query text producers before dispatch",
        "ranked private worker admits every selected producer",
        "context host preserves physical source identity",
        "context host withholds changed statement images",
    };
    const artifact_http_tests = b.addTest(.{
        .name = "artifact-http-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = artifact_http_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-artifact-http-test", "Run artifact maintenance request and authorization contracts").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, artifact_http_tests, artifact_http_filters).step);
    const native_query_repository_filters = &.{ "external lake admission preserves", "external lake metrics expose", "external lake cold reader admission", "external lake native", "external lake invalid native", "objectstore-backed configured adapters", "external lake single request", "external lake bounded WAL retained cuts", "external lake retained cursor cohorts" };
    const native_query_repository_tests = b.addTest(.{
        .name = "native-query-repository-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = native_query_repository_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-native-query-repository-test", "Run native query checkpoint reuse, retention and executor ownership contracts").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, native_query_repository_tests, native_query_repository_filters).step);
    const execution_budget_filters = &.{ "system catalog NDJSON reuses one query definition", "mutation constraint plan", "distributed txn routing failures need pre-dispatch", "distributed txn fresh graph admission", "distributed txn activation pins", "distributed txn physical table discovery", "SQL native graph fanout keeps the witness", "api http server coordinated batch outcomes retain prepared names", "ordinary batch keys", "internal transaction ingress establishes", "api http server routes table batches through the batch commit hook", "httpx multi batch route uses the batch commit hook and public response contract", "retained read ingress translates transport deadlines", "online merge ingress bounds", "public execution", "remote shard query phases propagate deadline and request cancellation", "remote scan fails closed without streaming and honors cancellation before transport", "table reads translate request deadlines into the routing clock", "scoped expiry at a read barrier preserves the deadline error", "remote scan fails closed on a canceled or partially served privacy census" };
    const execution_budget_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = execution_budget_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const execution_budget_step = b.step("antfly-api-execution-budget-test", "Verify public deadlines and SQL engine budgets");
    execution_budget_step.dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, execution_budget_tests, execution_budget_filters).step);
    const pooled_read_filters = &.{
        "distributed join finalizer imports cached result",
        "distributed join group-local hit pagination",
        "distributed join rejects a delayed",
        "SQL pgwire datetime parameter conversion",
        "SQL pgwire native COPY originals",
        "SQL pgwire native prepared streams",
        "SQL pgwire retained reads track the serving policy",
    };
    const pooled_read_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = selectTestFilters(b, pooled_read_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-pooled-read-test", "Verify pgwire and distributed join publication after waits")
        .dependOn(&addFilteredTestRunArtifact(b, pooled_read_tests).step);
    const routing_deadline_filters = &.{ "system catalog direct read carries identity and deadline", "public execution routing budgets", "metadata routing server converts relative budget to local deadline", "system catalog forwarding retains its executor clock" };
    const routing_deadline_tests = b.addTest(.{
        .root_module = metadata_unit_baseline_mods[1],
        .filters = routing_deadline_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    execution_budget_step.dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, routing_deadline_tests, routing_deadline_filters).step);
    const api_http_runtime_test_step = b.step("antfly-api-test", "Run API contracts and linked-boundary tests");
    // Cross-package imports do not discover their libraries' tests in this
    // root. Compile shared contracts at their own module boundary instead.
    const public_limits_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = antfly_imports.public_limits });
    const run_public_limits_tests = b.addRunArtifact(public_limits_tests);
    b.step("public-limits-test", "Run shared public transport limits contract").dependOn(&run_public_limits_tests.step);
    api_http_runtime_test_step.dependOn(&run_public_limits_tests.step);
    const runtime_contract_tests = b.addTest(.{
        .root_module = antfly_imports.runtime_abi,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_runtime_contract_tests = b.addRunArtifact(runtime_contract_tests);
    b.step("runtime-contract-test", "Run shared runtime ABI and transport contracts").dependOn(&run_runtime_contract_tests.step);
    api_http_runtime_test_step.dependOn(&run_runtime_contract_tests.step);
    const query_embedding_cache_test_mod = b.createModule(.{
        .root_source_file = antfly_imports.inference_query_embedding_cache.root_source_file,
        .target = target,
        .optimize = optimize,
    });
    query_embedding_cache_test_mod.addImport("antfly_cache_budget", antfly_imports.cache_budget);
    query_embedding_cache_test_mod.addImport("antfly_platform", platform_mod);
    query_embedding_cache_test_mod.addImport("antfly_cancellation", antfly_imports.cancellation);
    query_embedding_cache_test_mod.addImport("vopr", vopr_mod);
    const query_embedding_cache_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = query_embedding_cache_test_mod });
    const run_query_embedding_cache_tests = b.addRunArtifact(query_embedding_cache_tests);
    b.step("query-embedding-cache-test", "Run query cache ownership and deadline contracts").dependOn(&run_query_embedding_cache_tests.step);
    api_http_runtime_test_step.dependOn(&run_query_embedding_cache_tests.step);

    const sql_connection_filters = &.{
        "HTTP connection record",
        "HTTP connection DISCARD",
        "HTTP connection directory",
        "HTTP connection pgwire notification identity",
        "pgwire notification bind resolves lost replies",
        "HTTP connection recovers",
        "remote transaction sessions share commits",
        "remote transaction compare retries only a proven refusal",
        "hosted SQL issuer routes fresh transactions after handoff",
        "replicated session adapter retains cuts",
        "QuePaxa session authority reports a transient quorum repair before submission",
        "HTTP connection keeps",
        "HTTP connection reconciles",
        "HTTP connection publishes",
        "durable SQL session rejects malformed connection id without leaking principal",
        "durable SQL session retries only a rejected compare or witnessed non-submission",
        "managed write recovery requires read-specific retry evidence",
        "SQL prepared resources follow journal ownership",
        "httpx SQL connection routes preserve settings and retire prepared resources",
        "SQL pgwire native HTTP resources forward",
        "SQL pgwire native HTTP connection capacity proves no execution and failed forwarding stays unknown",
        "API imported runtime capability struct retains versioned C layout",
        "API kernel runtime I/O receivers validate capability layout and domains",
        "API kernel forward lane reserves owning runtime capacity",
    };
    const sql_connection_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = sql_connection_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-sql-connections-test", "Run durable SQL connection ownership, DISCARD and crash-fence regressions")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, sql_connection_tests, sql_connection_filters).step);
    const sql_node_local_session_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"api http server node-local durable sessions do not invent owner leases"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-sql-node-local-session-test", "Run node-local durable session configuration regression")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, sql_node_local_session_tests, &.{"api http server node-local durable sessions do not invent owner leases"}).step);
    const catalog_authority_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"unconfigured remote catalog authority skips background work without borrowing internal credentials"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-api-catalog-authority-test", "Run configured remote catalog publication authority regression")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, catalog_authority_tests, &.{"unconfigured remote catalog authority skips background work without borrowing internal credentials"}).step);
    const cypher_transport_filters = &.{ "retained read client scopes graph RPC", "retained graph RPCs borrow cancellation", "graph admission batches", "graph admission propagates the statement cancellation", "Cypher SEARCH checks graph authority", "sql graph overlay", "api http client preserves group query capability errors", "row policy publication Raft codec carries immutable owner-fetched bytes privately", "relational row query errors preserve exact remote reasons and HTTP classes", "relational row query remote transaction prepare preserves scalar validation failures", "distributed txn internal operations preserve every semantic participant rejection", "distributed shortest path", "graph privacy availability retains retryable HTTP outcomes" };
    const cypher_transport_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = cypher_transport_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-cypher-transport-test", "Verify private graph capability errors survive owner transport")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, cypher_transport_tests, cypher_transport_filters).step);
    root_test_step.dependOn(&run_api_http_runtime_tests.step);

    const introducer_tests = b.addTest(.{
        .root_module = introducer_test_mod,
        .filters = selectTestFilters(b, &.{"introducer."}),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, introducer_tests, "introducer-test-build", "Build portable introducer tests and allocation benchmarks without running them", "antfly-introducer-tests");
    const run_introducer_tests = addFilteredTestRunArtifact(b, introducer_tests);
    // The aggregate owns unit work; corpus-scale storage benchmarks retain
    // their release-scale owner. Keep focused introducer coverage unchanged.
    const run_unit_introducer_tests = addFilteredTestRunArtifact(b, introducer_tests);
    addRuntimeSkipTestFilters(run_unit_introducer_tests, &release_scale_test_filters);
    const introducer_test_step = b.step("introducer-test", "Run segment introducer unit tests");
    introducer_test_step.dependOn(&run_introducer_tests.step);

    const secret_backend_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/secret_backends_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, secret_backend_test_mod, true);
    secret_backend_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const secret_backend_tests = b.addTest(.{
        .name = "secret-backends-tests",
        .root_module = secret_backend_test_mod,
        // ReleaseSafe peaks above the aggregate estimates on both platforms:
        // 12.88 GB measured on x86_64-linux in the VOPR qualification lane,
        // above 10 GiB on macOS. Native Darwin Debug has its own measured
        // floor; other compilation profiles retain these authored claims.
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("secret-backends-tests", b.graph.host.result, target.result, optimize, @as(usize, switch (target.result.os.tag) {
            .macos => 13,
            else => if (optimize == .debug) 7 else 14,
        }) * 1024 * 1024 * 1024),
        .filters = &.{"secret backend"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_secret_backend_tests = addFilteredTestRunArtifact(b, secret_backend_tests);
    b.step("secret-backends-test", "Run distributed and serverless encrypted persistence tests").dependOn(&run_secret_backend_tests.step);

    const lite_native_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lite_native_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lite_native_test_mod, true);
    lite_native_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lite_native_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = selectTestFilters(b, &.{ "storage.lite.", "standalone.backup_inspection.", "standalone.data_sync." }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lite_native_tests = addFilteredTestRunArtifact(b, lite_native_tests);
    const lite_native_test_step = b.step("lite-native-test", "Run Lite native backend tests");
    lite_native_test_step.dependOn(&run_lite_native_tests.step);
    const storage_contention_bench = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = lite_native_test_mod,
        .filters = &.{"storage contention benchmark"},
    });
    b.step("storage-contention-benchmark", "Measure storage contention, retained SQL widening, lake renewals and HTTP response deadlines")
        .dependOn(&b.addRunArtifact(storage_contention_bench).step);
    const backup_preflight_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{ "backup preflight", "canonical JSON", "lite restore staging", "storage.backup_bundle_io.", "storage.backup_bundle." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("backup-preflight-test", "Verify read-only backup dependency inspection and preparation").dependOn(&addFilteredTestRunArtifact(b, backup_preflight_tests).step);
    const lite_reader_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lite_reader_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lite_reader_test_mod, true);
    const lite_reader_tests = b.addTest(.{
        .root_module = lite_reader_test_mod,
        .filters = selectTestFilters(b, &.{ "search.search.", "search.query.", "search.scorer.", "search.aggregation.", "datetime.", "index.", "merger.", "segment.", "segment_view.", "section.inverted.", "section.typed_doc_values.", "section.doc_values.", "section.vector_section." }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-bounded-reader-test", "Verify segment scratch reuse and stored search result ownership")
        .dependOn(&addFilteredTestRunArtifact(b, lite_reader_tests).step);
    const protected_lite_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{
            "protected Lite documents encrypt the actual document field",
            "protected Lite relational columns and public indexes",
            "protected Lite plaintext migration verifies every row",
            "encrypted full text scratch",
            "encrypted sparse scratch",
            "lite restore staging authenticates promotion scratch",
            "backup preflight encrypted positional inventory",
            "backup preflight plain and encrypted portable shards",
            "managed document term binding",
            "managed copy work shares cancellation",
            "managed public candidate selection",
            "lite encrypted snapshot rotation preserves",
            "lite encrypted native checkpoint file",
            "encrypted backup stream",
            "encrypted backup rewrap",
            "inspection retains small authenticated frames",
            "managed directory key enrollment reopens after crash",
            "managed directory key binds the owner and preserves store identity",
            "db republish managed primary enrolls a one-pass plaintext checkpoint",
            "directory native checkpoint credentials",
            "directory native checkpoint inventory",
            "index generation manifest",
            "index repair state",
            "secret record storage key envelope",
            "external lake range cache",
            "lake persistent encrypted ranges bind",
            "db portable resolver activation stops partial startup",
            "pins context hydration",
            "filters a named context ranking",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const protected_lite_run = addCuratedTestRunArtifact(b, protected_lite_tests, protected_lite_tests.filters);
    protected_lite_run.addArg("--require-no-skips");
    b.step("lite-protected-rows-test", "Verify protected document predicates, column projections and private migration")
        .dependOn(&protected_lite_run.step);
    const lite_storage_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{"storage.lite."},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-storage-test", "Run all Lite storage tests without unrelated imported suites").dependOn(&addFilteredTestRunArtifact(b, lite_storage_tests).step);
    const lite_allocator_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{ "lite allocator v4", "lite allocator proof read window", "lite encrypted backing pages", "lite reclamation", "lite group commit", "lite online vacuum" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-allocator-test", "Qualify revision-4 ownership, retirement and independent page reuse").dependOn(&addFilteredTestRunArtifact(b, lite_allocator_tests).step);
    const lite_reclamation_tests = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{ "lite reclamation", "lite raw value leases gate statement retention", "lite group commit", "lite online vacuum", "statement repair native graph", "WS4-for-graph:", "WS4-for-dense:", "insertWithMetadataStaged/deleteStaged publishes durable local and peer state" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-reclamation-test", "Qualify Lite owner reclamation, reader retention and storage pressure").dependOn(&addFilteredTestRunArtifact(b, lite_reclamation_tests).step);
    const portable_wal_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = lite_native_test_mod,
        .filters = &.{"portable WAL"},
    });
    const run_portable_wal_tests = b.addRunArtifact(portable_wal_tests);
    b.step("portable-wal-test", "Run hosted WAL durability and read-only tests").dependOn(&run_portable_wal_tests.step);
    lite_native_test_step.dependOn(&run_portable_wal_tests.step);
    const lite_benchmark = b.addTest(.{
        .root_module = lite_native_test_mod,
        .filters = &.{"lite throughput benchmark"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_lite_benchmark = b.addRunArtifact(lite_benchmark);
    run_lite_benchmark.addArgs(&.{ "--suite-filter", "lite throughput benchmark" });
    run_lite_benchmark.setEnvironmentVariable("ANTFLY_LITE_BENCH", "1");
    b.step("lite-native-benchmark", "Benchmark native Lite transaction, commit, and sorted read scaling").dependOn(&run_lite_benchmark.step);

    const cmd_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/cmd_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureCli(cmd_test_mod, true);
    // The local source test partition checks optional template capabilities.
    cmd_test_mod.addOptions("build_options", b.addOptions());
    cmd_test_mod.addImport("antfly-client", antfly_client_pkg_mod);
    const cmd_tests = b.addTest(.{
        .root_module = cmd_test_mod,
        .filters = &.{ "cmd.cli.", "client URL option", "client runtime" },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // Remote CLI Debug codegen measured about 1 GiB on macOS. Reserve
        // headroom without carrying the former physical-storage allowance.
        .max_rss = 3 * 1024 * 1024 * 1024,
    });
    const run_cmd_tests = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact(b, cmd_tests, cmd_tests.filters);
    const cmd_test_step = b.step("antfly-cmd-test", "Run Antfly command and client CLI tests");
    cmd_test_step.dependOn(&run_cmd_tests.step);
    const cli_output_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/cli_output_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    }) });
    cmd_test_step.dependOn(&b.addRunArtifact(cli_output_tests).step);
    const invocation_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/cli_invocation.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    cmd_test_step.dependOn(&b.addRunArtifact(invocation_tests).step);
    const storage_contract_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/storage_contract_main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = true,
    });
    test_imports.configure(b, storage_contract_mod, true);
    storage_contract_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    // This offline fixture uses the file codecs directly. Calls that require
    // the shared database or inference runtime must fail at link time.
    @import("../../../build_support/embedded/source_owner.zig").registerStorageIndependent(storage_contract_mod);
    const storage_contract = b.addExecutable(.{ .name = "antfly-storage-contract", .root_module = storage_contract_mod });
    b.step("antfly-storage-contract-bin", "Build the offline storage command process fixture").dependOn(&b.addInstallArtifact(storage_contract, .{}).step);

    const auth_directory_tests = b.addTest(.{
        .name = "auth-directory-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = &.{"auth directory protection"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-auth-directory-test", "Verify the encrypted auth store and standby seed installation").dependOn(&addFilteredTestRunArtifact(b, auth_directory_tests).step);

    const cli_contract_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/cli_contract_main.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureCli(cli_contract_mod, true);
    const cli_contract_options = b.addOptions();
    cli_contract_options.addOption(bool, "linked_runtime_boundaries", true);
    cli_contract_mod.addOptions("standalone_runtime_options", cli_contract_options);
    cli_contract_mod.addImport("antfly-client", antfly_client_pkg_mod);
    const cli_contract = b.addExecutable(.{ .name = "antfly-cli-contract", .root_module = cli_contract_mod });
    const install_cli_contract = b.addInstallArtifact(cli_contract, .{});
    b.step("antfly-cli-contract-bin", "Build the lightweight process fixture for the full remote CLI contract").dependOn(&install_cli_contract.step);
    const cli_agent_process_tests = b.addSystemCommand(&.{ "python3", "../scripts/ci/test_cli_agent_contract.py", "--binary" });
    cli_agent_process_tests.addArtifactArg(cli_contract);
    const cli_agent_test_step = b.step("antfly-cli-agent-test", "Run CLI unit, process delivery and paired benchmark contracts");
    cli_agent_test_step.dependOn(&cli_agent_process_tests.step);
    cli_agent_test_step.dependOn(cmd_test_step);
    const cli_evaluation_contract_tests = b.addSystemCommand(&.{ "python3", "-B", "-m", "unittest", "discover", "-s", "../scripts/ci", "-p", "test_cli_coding_agent_eval.py" });
    cli_agent_test_step.dependOn(&cli_evaluation_contract_tests.step);
    b.step("cli-agent-evaluation-test", "Verify coding-agent answer grading and token/cost usage attribution without model calls").dependOn(&cli_evaluation_contract_tests.step);
    const index_maintenance_cli_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = cmd_test_mod, .filters = &.{ "cmd.cli.maintenance.", "cmd.cli.index_maintenance_replay." } });
    b.step("antfly-index-maintenance-cli-test", "Run existing and relational index maintenance CLI contracts").dependOn(&addFilteredTestRunArtifact(b, index_maintenance_cli_tests).step);

    const maintenance_worker_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/maintenance_worker_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, maintenance_worker_test_mod, true);
    maintenance_worker_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    maintenance_worker_test_mod.addImport("antfly-zig", antfly_mod);
    maintenance_worker_test_mod.addImport("antfly-client", antfly_client_pkg_mod);
    // Stripped Debug on native ARM64 Linux peaked at 8,695,791,616 bytes for
    // maintenance and 8,168,898,560 for the graph tests. Round peak + 10% up.
    const stripped_native_arm64_linux_debug = b.graph.host.result.os.tag == .linux and b.graph.host.result.cpu.arch == .aarch64 and
        @import("../../../build_support/embedded/shared_library.zig").isStrippedArm64LinuxDebug(target.result, optimize, options.strip);
    const linux_graph_test_gib: usize = if (stripped_native_arm64_linux_debug) 9 else 7;
    const maintenance_worker_tests = b.addTest(.{
        .root_module = maintenance_worker_test_mod,
        .filters = &.{"testing.maintenance_worker.test.graph metric maintenance"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // This root includes the in-process HTTP service and storage runtime.
        // Mach-O optimized codegen measured 8.4 GiB; allow the same debug
        // headroom as the broad command root.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 13 else linux_graph_test_gib) * 1024 * 1024 * 1024,
    });
    const run_maintenance_worker_tests = addFilteredTestRunArtifact(b, maintenance_worker_tests);

    const lite_cmd_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lite_cmd_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lite_cmd_test_mod, true);
    lite_cmd_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lite_cmd_usermgr_storage_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    lite_cmd_usermgr_storage_mod.addImport("antfly_root", lite_cmd_test_mod);
    lite_cmd_usermgr_storage_mod.addImport("antfly_platform", platform_mod);
    lite_cmd_test_mod.addImport("usermgr_storage", lite_cmd_usermgr_storage_mod);
    lite_cmd_test_mod.addImport("antfly-zig", antfly_mod);
    lite_cmd_test_mod.addImport("antfly-client", antfly_client_pkg_mod);
    const lite_cmd_tests = b.addTest(.{
        .name = "lite-cmd-tests",
        // macOS Debug with the embedded storage graph measured 15.9 GiB.
        // Leave other targets on the aggregate's existing default budget.
        .max_rss = if (target.result.os.tag == .macos) 20 * 1024 * 1024 * 1024 else 0,
        .root_module = lite_cmd_test_mod,
        .filters = &.{ "cmd.lite", "testing.backup_restore" },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lite_cmd_tests = addFilteredTestRunArtifact(b, lite_cmd_tests);
    const lite_cmd_test_step = b.step("lite-cmd-test", "Run command tests owned by Antfly Lite profiles");
    lite_cmd_test_step.dependOn(&run_lite_cmd_tests.step);

    const recall_test_step = b.step("antfly-storage-vectorindex-recall-test", "Run HBC vector recall quality tests");

    // Managed Raft snapshot tests and full-cluster VOPR both call the real
    // storage owner. Isolate their provider links from ordinary unit tests.
    var full_cluster_vopr_consumer_mod_copies: std.AutoHashMap(*std.Build.Module, *std.Build.Module) = .init(b.allocator);
    const full_cluster_vopr_consumer_mod = @import("../../../build_support/antfly/test_partitions.zig").cloneModule(b, antfly_test_mod, &full_cluster_vopr_consumer_mod_copies);
    @import("../../../build_support/embedded/source_owner.zig").adopt(full_cluster_vopr_consumer_mod);
    const frame_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replication_application_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    frame_mod.addImport("raft_engine", raft_engine_mod);
    frame_mod.addImport("replication_checkpoint", antfly_imports.replication_checkpoint);
    const frame_filters = [_][]const u8{
        "single committed commands preserve the Ready batch frame",
        "committed frames reject unknown entry kinds and truncated payloads",
        "committed frames preserve every Raft Ready tag and byte offset",
    };
    const frame_tests = b.addTest(.{
        .name = "replication-application-frame-tests",
        .root_module = frame_mod,
        .filters = &frame_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const frame_run = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact(b, frame_tests, &frame_filters);
    b.step("replication-application-frame-test", "Verify shared command framing and Raft byte compatibility").dependOn(&frame_run.step);
    const raft_unit_default_filters = [_][]const u8{ "raft.", "trace files preserve overlapping producers" };
    const raft_unit_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "raft-unit-tests",
        .root_module = full_cluster_vopr_consumer_mod,
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("raft-unit-tests", b.graph.host.result, target.result, optimize, if (target.result.os.tag == .macos) 12 * 1024 * 1024 * 1024 else 0),
        .filters = selectTestFilters(b, &raft_unit_default_filters),
    });
    const run_raft_unit_tests = addFilteredTestRunArtifact(b, raft_unit_tests);
    const checkpoint_host_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{ "managed host default", "managed host routes metadata and data groups through distinct apply builders" },
    });
    b.step("antfly-system-catalog-host-test", "Run metadata checkpoint host persistence regressions").dependOn(&b.addRunArtifact(checkpoint_host_tests).step);

    const raft_read_gate_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_read_gate_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_read_gate_test_mod, true);
    const raft_read_gate_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_read_gate_test_mod,
        .filters = &.{"raft.read_gate."},
    });
    const run_raft_read_gate_tests = b.addRunArtifact(raft_read_gate_tests);
    b.step("raft-read-gate-test", "Run synchronous read ownership and restart identity contracts").dependOn(&run_raft_read_gate_tests.step);

    // The Antfly-rooted Raft tests below cover integration call sites but do
    // not collect tests declared by the raft library's own root module.
    const raft_runtime_default_filters = [_][]const u8{
        "http host reserves service workers through its runtime and rolls back overcommit",
        "raft peer TLS policy protects the owned transport and isolated workers",
        "managed raft progress driver advances independently and joins on stop",
        "managed raft progress driver wakes immediately when deferred apply owner opens",
        "managed raft progress driver coalesces request wakes without accelerating ticks",
        "managed raft progress driver retains stop across wake reset",
        "managed raft progress driver releases source ownership after startup refusal",
        "managed raft progress driver publishes source failure",
        "managed raft progress driver reports a wedged round unhealthy",
        "managed raft progress driver ignores a completed observed generation",
        "managed raft progress driver recovers readiness after a slow successful round",
        "managed raft progress driver stop interrupts a long cadence wait",
        "managed host service preserves leader-routed observation roles from transition ops",
        "managed host service seeds queued transitions from projected metadata store",
        "raft runtime cadence validates independent intervals",
        "hosted shard db adapter rediscovers median key after stale leader route",
        "shard operation adapter metadata runtime dispatches actions",
        "transition destination requires a stable healthy voter set",
        "transition retry jitter is bounded and desynchronizes services",
        "transition service",
        "raft.transition_service.test.",
        "raft scheduler ready priority cannot starve consensus ticks",
    };
    const raft_runtime_tests = b.addTest(.{
        .root_module = raft_runtime_test_mod,
        .filters = selectTestFilters(b, &raft_runtime_default_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_raft_runtime_tests = addFilteredTestRunArtifact(b, raft_runtime_tests);

    const managed_raft_recovery_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/managed_raft_recovery_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, managed_raft_recovery_mod, true);
    managed_raft_recovery_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    // The combined pgwire and storage suite exceeds the arm64 Mach-O
    // branch range. Let the native final linker insert branch islands.
    const managed_raft_recovery = @import("linked_tests.zig").add(b, .{
        .name = "managed-raft-recovery-tests",
        .root_module = managed_raft_recovery_mod,
        // The macOS Debug pgwire and storage fixtures peaked at 16.89 GB.
        .max_rss = if (b.graph.host.result.os.tag == .macos and target.result.os.tag == .macos and optimize == .debug) 18 * 1024 * 1024 * 1024 else 0,
        .filters = selectTestFilters(b, &.{
            "http host negotiates managed snapshots with enrolled peer roots",
            "managed bootstrap placement checks the local storage owner",
            "system catalog storage policy status crosses only the dedicated storage owner projection",
            "system catalog storage policy reads reject missing and unsolicited decisions",
            "native primary preparation requires an authenticated internal request",
            "native primary mount proof requires a service credential",
            "native primary point read requires a service credential",
            "native primary point write separates preproposal failure",
            "native backup transfer requires service authentication",
            "native restore replay requires a service credential",
            "managed cohort attestation requires a service credential",
            "native primary preparation coordinator requires setting authority",
            "native primary preparation rejects invalid selectors",
            "native primary readiness commits exact enrolled voters",
            "SQL relation lifetime native restore acceptance",
            "SQL relation lifetime captured retirement delivery",
            "FK generation publication coordinator resumes",
            "store capabilities fit each released metadata decoder",
            "split vector registration observes",
            "SQL native image attempts durably",
            "SQL native restore terminal delivery",
            "SQL native unpublished cancellation",
            "controlled data replica",
            "controlled native replica publishes the encrypted primary",
            "admitted encrypted native replica applies and replays ordered Raft batches",
            "native Raft link authenticates the committed range plan",
            "native primary startup sweep mounts only a locally prepared admitted range",
            "native backup repository publishes only complete current encrypted captures",
            "native backup transfer checks a split cipher prefix before accepting the body",
            "three voter encrypted Raft quorum",
            "managed replica WAL authenticates consensus entries",
            "managed replica WAL pairs",
            "managed replica WAL requires the committed change",
            "wal replica state commit-only Ready avoids sync",
            "wal replica state proves supersession",
            "wal replica state batches applied watermark persistence",
            "managed Raft rollback fixture",
            "ordinary Raft checkpoint round trips",
            "resolves snapshot policy for only the selected group",
            "linked metadata owner resolves a Raft snapshot format",
            "managed table birth binds hidden owner",
            "managed hidden table staging rolls back",
            "httpx managed replica rotation requires",
            "HTTP managed public document lookup",
            "HTTP public native encrypted lookup and batch follow the admitted voters",
            "HTTP public native encrypted CREATE resumes one reservation",
            "HTTP public native encrypted DROP binds the exact publication",
            "HTTP published native inventory follows normal public table permissions",
            "HTTP managed table principal issues live document and typed SQL point grants",
            "managed point read requires a service credential",
            "context statement issuer",
            "managed point ambiguous writes",
            "managed relational range stream",
            "managed coordinator retries only writes proven to have no effect",
            "managed point routing requires an unambiguous",
            "managed point write rechecks the admission cut",
            "managed cohort peer executor shares a bounded pool",
            "managed point progress follows checkpoint replacement",
            "managed point write budget is shared",
            "managed write recovery requires the original committed decision",
            "managed cohort peer envelopes",
            "managed cohort activation requires a valid response from every voter",
            "managed rotation readiness requires a fresh authenticated quorum",
            "retained primary reports preserve independent payload and wrapping ciphers",
            "retained cohort snapshot authenticates all four wrapping dependencies",
            "retained ordinary Raft state audits all three owners",
            "retained cohort selection binds the actual wrapper and validated fence",
            "managed cohort checkpoint offers bind the enrolled sender channel and message type",
            "FK retirement worker",
            "CDC initialization metadata",
            "CDC initialization attestation",
            "Source READY attestation",
            "subscription native transaction admission",
            "SQL logical replication capture receipts",
            "hosted initial FK retirement",
            "retirement ACK validates exact",
            "initial FK retirement ACK signature",
            "FK generation publication initial create reserves hidden identity",
            "managed table file acknowledgment",
            "managed table file journal",
            "managed table file authenticated reads",
            "managed table file initial cohort",
            "managed checkpoint proof",
            "managed checkpoint route digest",
            "retained public envelope keeps",
            "incomplete transfer enrollment",
            "ranked primary filters bind",
            "file checkpoint preserves metadata snapshot",
            "QuePaxa learner resumes interrupted copy",
            "QuePaxa packages protected native snapshots",
            "file replica catalog persists records across reopen",
            "managed checkpoint activation",
            "managed replacement control",
            "managed checkpoint snapshot retention",
            "managed checkpoint read capability",
            "managed checkpoint grant binds",
            "managed checkpoint snapshot routes negotiate",
            "Raft directory grant",
            "directory transfer distinguishes",
            "directory replacement grants",
            "hosted checkpoint signer",
            "hosted checkpoint floor",
            "checkpoint policy activation persists",
            "managed checkpoint rollout requires one leader",
            "managed checkpoint authority retains the ordinary wire shape",
            "store-root enrollment requires cluster admin",
            "managed relational activation survives cold reopen and rejects mismatched stores",
            "distributed txn activation",
            "SQL prepared native retirement",
            "SQL relation lifetime initial child",
            "hidden initial child descriptor",
            "initial child durable marker",
            "SQL relation lifetime FK receipts",
            "initial FK child receipt binds",
            "managed row recovery reconciles the primary receipt with the encrypted WAL projection",
            "managed conditional decoder activation",
            "managed multi-column row command",
            "httpx antfly lookup route preserves projection and headers",
        }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Initial FK placement exercises the catalog and storage apply paths
    // together and exceeds the default 16 MiB main stack in Debug.
    const managed_raft_recovery_tests = managed_raft_recovery.executable;
    if (optimize == .debug) managed_raft_recovery_tests.stack_size = 32 * 1024 * 1024;
    // The full recovery root links the physical storage and inference
    // libraries. Proof fixtures only need enrollment and transport code.
    const managed_proof_mod = b.createModule(.{
        .root_source_file = managed_raft_recovery_mod.root_source_file,
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, managed_proof_mod, true);
    managed_proof_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const managed_proof_tests = b.addTest(.{
        .root_module = managed_proof_mod,
        .filters = &.{
            "split vector registration",
            "metadata ordered artifact inventory guarded vector",
            "store capabilities fit each released metadata decoder",
            "store-root readiness",
            "QuePaxa proof decoder advertisement",
            "initial FK lost boot waits for every surviving parent range",
            "initial FK live child retires surviving parents",
            "metadata raft apply store snapshot key registry covers every durable projection class",
            "managed checkpoint snapshot retention",
            "retained cohort snapshot authenticates",
            "retained cohort selection binds",
            "retained primary reports preserve",
            "retained physical Raft generation",
            "retained ordinary Raft state audits",
            "wal replica state refuses a retained suffix",
            "wal replica state resumes deferred reclamation",
            "managed replica WAL pairs",
            "managed replacement control reports idle successor progress",
            "managed table file acknowledgment authenticates",
            "managed replica WAL requires the committed change",
            "managed cohort checkpoint offers",
            "managed cohort peer envelopes",
            "managed cohort membership barriers",
            "managed cohort activation requires",
            "managed rotation readiness requires",
            "managed checkpoint authority retains the ordinary wire shape",
            "Raft directory grant",
            "directory transfer distinguishes",
            "directory replacement grants",
            "hosted checkpoint signer",
            "hosted checkpoint floor",
            "checkpoint policy activation persists",
            "managed checkpoint rollout requires one leader",
            "managed checkpoint proof",
            "managed checkpoint route digest",
            "managed checkpoint activation",
            "managed checkpoint grant binds",
            "managed checkpoint snapshot routes negotiate",
            "managed conditional decoder activation",
        },
        .test_runner = managed_raft_recovery.object.test_runner,
    });
    b.step("antfly-managed-raft-proof-test", "Verify managed voter activation and checkpoint proofs without the recovery cluster")
        .dependOn(&b.addRunArtifact(managed_proof_tests).step);
    const run_managed_raft_recovery_tests = managed_raft_recovery.run(b);
    run_managed_raft_recovery_tests.addArgs(&.{ "--require-no-skips", "--timeout-ms=900000" });
    const install_managed_raft_recovery = b.addInstallBinFile(managed_raft_recovery_tests.getEmittedBin(), "managed-raft-recovery-tests");
    b.step("install-managed-raft-recovery-tests", "Install the Raft test driver for mixed-package recovery qualification").dependOn(&install_managed_raft_recovery.step);
    b.step("antfly-managed-raft-recovery-test", "Verify encrypted Raft quorum, enrollment, bootstrap and cold recovery").dependOn(&run_managed_raft_recovery_tests.step);

    const raft_restore_tests = b.addTest(.{
        .root_module = raft_restore_test_mod,
        .filters = &.{
            "host restores through an explicitly authorized bootstrap owner",
            "host restores backup bootstrap replicas from file-backed catalog on restart",
            "managed host restores backup bootstrap replicas from file-backed catalog on restart",
            "host does not perform path restore without a bootstrap authority owner",
            "host records backup restore bootstrap failure when no handler is available",
            "file replica catalog persists backup restore bootstrap records across reopen",
            "memory replica catalog point read owns its record and revision",
            "replica catalog frozen admission does not block behind a writer",
            "file replica catalog persists the metadata-issued initial FK root generation",
            "replica catalog rejects invalid backup restore authority and integrity bindings",
            "restore binding pins the authenticated native generation manifest",
            "portable restore staging honors cancellation and retries from an intact repository",
            "prepared native restore repair reuses target backend admission",
            "backup restore bootstrap adopts an exact imported generation while repair holds a reader",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_raft_restore_tests = b.addRunArtifact(raft_restore_tests);

    const raft_ready_continuation_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_engine_mod,
        .filters = &.{
            "multi raft drainReady continues async pipeline without starving peer",
            "multi raft drainReady does not retry a no-progress frontier",
            "multi raft drainReady reserves continuations for productive groups",
            "multi raft empty drain remains allocation free after group admission",
            "multi raft backpressure rejects async ready before cloning messages",
            "multi raft routes outbound snapshots through snapshot transport",
        },
    });
    const run_raft_ready_continuation_tests = addFilteredTestRunArtifact(b, raft_ready_continuation_tests);

    const raft_transport_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "raft integration module compiles", "raft.transport.", "raft.reconciler.", "http host shares its borrowed clock" },
    });
    const run_raft_transport_tests = addFilteredTestRunArtifact(b, raft_transport_tests);
    const run_unit_raft_transport_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, raft_transport_tests, &.{"raft.transport."});
    // Queued delivery lives in the harness root, outside antfly_test_mod's
    // reachable tests. Exercise its HTTP boundary in the transport gate too.
    const raft_queued_transport_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_harness_test_mod,
        .filters = &.{"virtual http network"},
    });
    const run_raft_queued_transport_tests = addFilteredTestRunArtifact(b, raft_queued_transport_tests);
    const graph_cleanup_runtime_tests = b.addTest(.{
        .root_module = data_implementation_module,
        .filters = &.{"graph endpoint cleanup routing"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Wire tests belong to the consumer owner: the implementation owner
    // intentionally excludes consumer suites through implementation_tests_only.
    const graph_cleanup_wire_tests = b.addTest(.{
        .root_module = data_consumer_module,
        .filters = &.{"raft batch round trips guarded graph owner replay afterimages"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_cleanup_runtime_step = b.step("graph-cleanup-runtime-test", "Run cleanup routing scalability and protocol regressions");
    graph_cleanup_runtime_step.dependOn(&addFilteredTestRunArtifact(b, graph_cleanup_runtime_tests).step);
    graph_cleanup_runtime_step.dependOn(&addFilteredTestRunArtifact(b, graph_cleanup_wire_tests).step);
    // Link the storage and runtime providers in the final link. The combined
    // LEANN closure exceeds the direct Debug Mach-O relocation range.
    const leann_regression_tests = @import("linked_tests.zig").add(b, .{
        .name = "leann-regression-tests",
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &.{ "leann", "LEANN replay publishes", "reembed", "chunked dense", "synchronous chunk", "synchronously builds chunk", "generated memo reuses only", "public table query handler preserves retryable", "preserves public query availability" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // The linked Debug runner otherwise uses the 8 MiB platform default
    // for the two-store standby catalog and projection recovery fixtures.
    if (optimize == .debug) leann_regression_tests.executable.stack_size = 32 * 1024 * 1024;
    b.step("leann-regression-test", "Run LEANN storage, provenance, split and recovery regressions")
        .dependOn(&leann_regression_tests.run(b).step);

    const leann_replication_runtime_tests = b.addTest(.{
        .root_module = data_implementation_module,
        .filters = &.{ "leann replication round", "leann dense artifact format admission", "raft proposal preserves isolated catalog admission", "raft proposal preserves guarded graph cleanup", "raft cleanup protocol preflight", "raft proposal binds context artifact output", "data raft apply rejects context artifact output", "graph endpoint cleanup routing worker requires" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const leann_replication_consumer_tests = @import("linked_tests.zig").add(b, .{
        .name = "leann-replication-consumer-tests",
        .root_module = data_consumer_module,
        .filters = leann_replication_runtime_tests.filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("leann-replication-runtime-test", "Run LEANN leader replication routing and protocol regressions")
        .dependOn(&@import("linked_tests.zig").runPair(b, leann_replication_consumer_tests, leann_replication_runtime_tests).step);

    const data_runtime_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = data_implementation_module,
        .filters = &.{
            "graph endpoint cleanup routing",
            "DataServer LSM maintenance",
            "DataServer store status",
            "data runtime runRound backs off retryable provision metadata failures",
            "data runtime provisioned root refresh worker backs off retryable metadata failures",
            "remote routing point reads retain restore identity",
            "remote routing point reads reuse a generation published",
            "data runtime split apply store seeding reuses cached source writer",
            "data raft retry checkpoints survive changed ready windows and publication failure",
        },
        .max_rss = production_vopr_compile_max_rss,
    });
    const run_data_runtime_vopr_tests = addFilteredTestRunArtifact(b, data_runtime_vopr_tests);

    // Snapshot artifact storage has its own root because Zig does not collect
    // tests from the implementation behind the transport compatibility alias.
    // Keep the target component-wide rather than naming an individual policy
    // regression so new storage contracts are discovered automatically.
    const raft_storage_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/raft_storage_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, raft_storage_test_mod, true);
    const raft_storage_runtime_filters = selectTestFilters(b, &.{
        "raft.storage.file_snapshot_store.",
        "raft.storage.native_snapshot.",
        "raft.storage.snapshot_payload_store.",
        "raft.storage.snapshot_payload_encryption.",
    });
    const raft_storage_tests = b.addTest(.{
        .root_module = raft_storage_test_mod,
        // Snapshot transport reaches the physical DB. Keep this suite scoped
        // to its owners instead of collecting every transitive engine test.
        .filters = compileFiltersWithAnchors(b, &.{"raft snapshot storage tests are reachable"}, raft_storage_runtime_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_raft_storage_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, raft_storage_tests, raft_storage_runtime_filters);
    const snapshot_publication_filters = &.{ "raft.storage.replica_state.", "raft.storage.wal_replica_state.", "raft.storage.snapshot_payload_store.", "raft.storage.snapshot_payload_encryption.", "raft.storage.snapshot_metadata." };
    const snapshot_publication_tests = b.addTest(.{
        .root_module = raft_storage_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"raft snapshot storage tests are reachable"}, snapshot_publication_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_snapshot_publication_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, snapshot_publication_tests, snapshot_publication_filters);
    run_snapshot_publication_tests.addArg("--require-no-skips");
    b.step("antfly-raft-snapshot-publication-test", "Verify snapshot payload publication, checkpoint joins and crash recovery")
        .dependOn(&run_snapshot_publication_tests.step);
    const raft_snapshot_maintenance_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_storage_test_mod,
        .filters = &.{
            "raft snapshot storage tests are reachable",
            "file snapshot maintenance uses borrowed scheduling",
        },
    });
    const run_raft_snapshot_maintenance_vopr_tests = b.addRunArtifact(raft_snapshot_maintenance_vopr_tests);
    const raft_snapshot_maintenance_vopr_step = b.step(
        "raft-snapshot-maintenance-vopr-test",
        "Run snapshot maintenance scheduling, wakeup, and shutdown contracts on VoprIo",
    );
    raft_snapshot_maintenance_vopr_step.dependOn(&run_raft_snapshot_maintenance_vopr_tests.step);

    // Keep this as the stable behavioral suffix of the declaration rather
    // than duplicating its descriptive worker-model prefix. The exact-filter
    // runner still fails when the regression is no longer declared.
    const http_low_fd_ratchet_filter = "recovers descriptors after cancellation storms";
    const http_low_fd_ratchet_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        // Compile the shared HTTP module for declaration reachability, but
        // execute only the process-level regression below. The wider common
        // and transport buckets contain high-cardinality socket tests that do
        // not fit inside this target's 256-descriptor process limit.
        .filters = &.{ "common.", http_low_fd_ratchet_filter },
    });
    const run_http_low_fd_ratchet_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        http_low_fd_ratchet_tests,
        &.{http_low_fd_ratchet_filter},
    );
    const http_low_fd_ratchet_test_step = b.step(
        "http-low-fd-ratchet-test",
        "Run the process-level low-FD HTTP worker ratchet regression",
    );
    http_low_fd_ratchet_test_step.dependOn(&run_http_low_fd_ratchet_tests.step);

    const lib_raft_harness_default_filters = [_][]const u8{
        "virtual http network exposes selected message transitions",
        "managed host simulation drives add and peer refresh through deterministic steps",
        "managed host simulation restores through both raft state backends",
        "managed host simulation keeps WAL replay debt bounded across repeated proposals",
        "managed host simulation removes routes and replicas across deterministic steps",
        "simulation harness module compiles",
        "cluster simulation validates mirrored merge pair invariants",
        "cluster simulation validates split transition enrichment invariants",
        "cluster simulation validates merge transition enrichment invariants",
        "cluster simulation drives split transition actions deterministically",
        "cluster simulation drives merge transition actions deterministically",
    };
    const lib_raft_harness_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_harness_test_mod,
        .filters = &lib_raft_harness_default_filters,
    });
    const run_lib_raft_harness_tests = addFilteredTestRunArtifact(b, lib_raft_harness_tests);
    const lib_raft_harness_test_step = b.step("lib-raft-harness-test", "Run the legacy Raft deterministic harness tests");
    lib_raft_harness_test_step.dependOn(&run_lib_raft_harness_tests.step);

    const lib_raft_chaos_default_filters = [_][]const u8{
        "managed host simulation restores through both raft state backends",
        "managed host simulation persists replica removal across restart for both raft state backends",
        "managed host simulation drops queued metadata updates across restart for both raft state backends",
        "managed host simulation does not persist proposals before a runtime round across both raft state backends",
        "managed http host simulation starts listener and applies deterministic metadata updates",
        "managed http host simulations elect and replicate over real HTTP",
        "managed http host simulation can remove and rejoin from HTTP snapshot fetch",
        "managed http cluster simulation",
        "http host simulation drives queued split transitions through the service lane",
        "http host simulation rolls back and retries queued split transitions through the service lane",
        "http host simulation removes queued split transition mid-flight",
        "http host simulation updates split transition to rollback mid-flight",
        "cluster simulation drives queued split transitions through service-owned metadata updates",
        "cluster simulation resumes queued split transitions after node restart",
        "cluster simulation ignores active split removal and rolls back explicitly across restart",
        "cluster simulation rolls back queued split transition mid-flight across node restart",
        "cluster simulation survives repeated same-id split overwrites across restart",
        "cluster simulation drives queued merge transitions through service-owned metadata updates",
        "http host simulation drives queued merge transitions through the service lane",
        "http host simulation rolls back and retries queued merge transitions through the service lane",
        "http host simulation removes queued merge transition mid-flight",
        "http host simulation updates merge transition to rollback mid-flight",
        "cluster simulation resumes queued merge transitions after node restart",
        "cluster simulation rolls back queued merge transition mid-flight across node restart",
        "cluster simulation survives repeated same-id merge overwrites across restart",
        "cluster simulation isolates concurrent",
        "cluster simulation drives multiple concurrent real transition ids through multiplexed runtime",
        "cluster simulation isolates overlapping same-id split overwrites while other transitions complete",
        "cluster simulation ignores active merge removal and rolls back explicitly across restart",
    };
    const lib_raft_chaos_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_harness_test_mod,
        .filters = &lib_raft_chaos_default_filters,
    });
    const run_lib_raft_chaos_tests = addFilteredTestRunArtifact(b, lib_raft_chaos_tests);
    const lib_raft_chaos_test_step = b.step("antfly-raft-chaos-test", "Run longer raft restart/HTTP simulation campaigns");
    lib_raft_chaos_test_step.dependOn(&run_lib_raft_chaos_tests.step);

    const lib_raft_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"raft VOPR"},
    });
    const run_lib_raft_vopr_tests = addFilteredTestRunArtifact(b, lib_raft_vopr_tests);
    const lib_raft_vopr_test_step = b.step("raft-vopr-test", "Run replayable per-group Raft VOPR campaigns");
    lib_raft_vopr_test_step.dependOn(&run_lib_raft_vopr_tests.step);

    const lib_lsm_backend_workload_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"lsm backend simulation"},
    });
    const run_lib_lsm_backend_workload_tests = addFilteredTestRunArtifact(b, lib_lsm_backend_workload_tests);
    const lib_lsm_backend_workload_test_step = b.step("lib-lsm-backend-workload-test", "Run legacy LSM backend storage workload tests");
    lib_lsm_backend_workload_test_step.dependOn(&run_lib_lsm_backend_workload_tests.step);

    const lib_lsm_backend_chaos_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"lsm backend compaction chaos campaign"},
    });
    const run_lib_lsm_backend_chaos_tests = addFilteredTestRunArtifact(b, lib_lsm_backend_chaos_tests);
    const lib_lsm_backend_chaos_test_step = b.step("antfly-storage-lsm-backend-chaos-test", "Run longer LSM backend compaction chaos campaigns");
    lib_lsm_backend_chaos_test_step.dependOn(&run_lib_lsm_backend_chaos_tests.step);

    const lib_lsm_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"LSM VOPR"},
    });
    const run_lib_lsm_vopr_tests = addFilteredTestRunArtifact(b, lib_lsm_vopr_tests);
    const lib_lsm_vopr_test_step = b.step("lsm-vopr-test", "Run replayable real-backend LSM VOPR campaigns");
    lib_lsm_vopr_test_step.dependOn(&run_lib_lsm_vopr_tests.step);
    const lib_standby_chaos_default_filters = [_][]const u8{
        "storage.hot_standby chaos crash during base backup preserves slot pin and catch-up boundary",
        "storage.hot_standby chaos crash after receive replays durable WAL before streaming resumes",
        "storage.hot_standby chaos rejects noncontiguous records and follows timeline switch across restart",
        "storage.hot_standby chaos crash during apply preserves remote write and blocks remote apply",
        "storage.hot_standby chaos crash after apply before ack reports durable progress on resume",
        "storage.hot_standby chaos primary restart preserves synchronous acknowledgement boundaries",
        "storage.hot_standby chaos lag retention forces reseed and former primary cannot rewind expired WAL",
        "storage.hot_standby chaos network partition requires fence before standby promotion",
        "storage.hot_standby statement audience primary effects",
        "storage.hot_standby DAG control records",
        "storage.hot_standby generated DAG journal",
    };
    const lib_standby_chaos_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &lib_standby_chaos_default_filters),
    });
    const run_lib_standby_chaos_tests = addFilteredTestRunArtifact(b, lib_standby_chaos_tests);
    const lib_standby_chaos_test_step = b.step("antfly-storage-hot-standby-chaos-test", "Run hot-standby crash and partition hardening tests");
    lib_standby_chaos_test_step.dependOn(&run_lib_standby_chaos_tests.step);
    const lib_standby_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"standby VOPR"},
    });
    const run_lib_standby_vopr_tests = addFilteredTestRunArtifact(b, lib_standby_vopr_tests);
    const lib_standby_vopr_test_step = b.step("standby-vopr-test", "Run replayable standby lifecycle VOPR campaigns");
    lib_standby_vopr_test_step.dependOn(&run_lib_standby_vopr_tests.step);
    const lib_ha_compat_default_filters = [_][]const u8{
        "storage.hot_standby compat decodes v1 replication record fixture",
        "storage.hot_standby compat keeps v1 replication record encoding stable",
        "storage.hot_standby compat decodes v1 timeline switch record fixture",
        "storage.hot_standby compat keeps v1 timeline switch encoding stable",
        "storage.hot_standby compat decodes v1 base backup and checkpoint record fixtures",
        "storage.hot_standby compat keeps v1 base backup and checkpoint encodings stable",
        "storage.hot_standby compat decodes v1 backup manifest fixture",
        "storage.hot_standby compat keeps v1 backup manifest encoding stable",
        "storage.hot_standby compat keeps v1 backup manifest file kind tags stable",
        "storage.hot_standby compat keeps v1 record kind tags stable",
    };
    const lib_ha_compat_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &lib_ha_compat_default_filters),
    });
    const run_lib_ha_compat_tests = addFilteredTestRunArtifact(b, lib_ha_compat_tests);
    const lib_ha_compat_test_step = b.step("antfly-storage-hot-standby-compat-test", "Run standby replication format compatibility tests");
    lib_ha_compat_test_step.dependOn(&run_lib_ha_compat_tests.step);

    const antfly_test_step = b.step("antfly-test", "Run default Antfly unit, VOPR, integration, chaos, and recall checks");

    const unit_test_step = b.step("antfly-unit-test", "Run hermetic unit and focused integration test buckets without metadata chaos simulations");
    // These dependency-free contracts span server and embedded modules.
    // Zig does not discover tests through their production module aliases.
    const tenant_step = b.step("antfly-tenant-placement-test", "Run tenant admission, partition, pool and search activity contracts");
    {
        const support = @import("../../../build_support/antfly/test_support.zig");
        const roots = [_][]const u8{
            "pkg/antfly-embedded/src/common/tenant_profile.zig",
            "pkg/antfly-embedded/src/sql/tenant_partitions_scale_test.zig",
            "pkg/antfly/src/api/sql/execution/tenant_pool.zig",
            "pkg/antfly/src/api/sql/execution/tenant_search_activity.zig",
        };
        var shards: [roots.len]support.OwnerTests = undefined;
        for (roots, &shards) |root, *shard| {
            shard.* = .{
                .artifact = b.addTest(.{
                    .root_module = b.createModule(.{ .root_source_file = b.path(root), .target = target, .optimize = optimize }),
                    .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
                }),
                .filters = &.{},
            };
        }
        support.addOwnerTestRuns(b, tenant_step, &shards, &.{});
    }
    unit_test_step.dependOn(tenant_step);
    unit_test_step.dependOn(&schema_submission_run.step);
    unit_test_step.dependOn(&index_candidate_run.step);
    unit_test_step.dependOn(&lifecycle_lock_run.step);
    unit_test_step.dependOn(&index_publication_run.step);
    unit_test_step.dependOn(&run_history_control_entry_tests.step);
    unit_test_step.dependOn(&run_transaction_completion_tests.step);
    unit_test_step.dependOn(&run_completion_plan_tests.step);
    unit_test_step.dependOn(&run_changefeed_control_tests.step);
    unit_test_step.dependOn(&run_changefeed_delivery_tests.step);
    unit_test_step.dependOn(&run_changefeed_projection_tests.step);
    unit_test_step.dependOn(&run_changefeed_projection_cursor_tests.step);
    unit_test_step.dependOn(&run_changefeed_json_tests.step);
    unit_test_step.dependOn(&run_pgoutput_tests.step);
    unit_test_step.dependOn(&run_pg_spool_codec_tests.step);
    unit_test_step.dependOn(&run_pg_spool_artifact_tests.step);
    unit_test_step.dependOn(&run_pg_spool_stream_tests.step);
    unit_test_step.dependOn(&run_changefeed_storage_tests.step);
    unit_test_step.dependOn(&run_changefeed_service_tests.step);
    unit_test_step.dependOn(&remote_content_adapter_run.step);
    unit_test_step.dependOn(&b.top_level_steps.get("aws-credentials-test").?.step);
    unit_test_step.dependOn(&b.top_level_steps.get("antfly-google-embedding-catalog-test").?.step);
    unit_test_step.dependOn(&b.top_level_steps.get("embedded-package-test").?.step);
    unit_test_step.dependOn(&run_secret_backend_tests.step);

    // Keep the Cloudflare host fixture on the same source-owner/import graph
    // as production consumers; hand-written CLI module lists miss SQL quota
    // recognition and allocator-reclamation dependencies after refactors.
    const cloudflare_host_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/serverless_host_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, cloudflare_host_mod, true);
    const cloudflare_host_tests = b.addTest(.{
        .root_module = cloudflare_host_mod,
        .filters = &.{ "serverless live", "serverless indexed", "serverless visibility", "serverless query cursors", "serverless mutation decoder", "serverless embedding checkpoints" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-cloudflare-host-test", "Run native Cloudflare host WAL, visibility and checkpoint contracts")
        .dependOn(&addFilteredTestRunArtifact(b, cloudflare_host_tests).step);

    const object_wal_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly/src/object_wal_test_root.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, object_wal_mod, true);
    const object_wal_tests = b.addTest(.{
        .root_module = object_wal_mod,
        // Cache imports reach the archive engine too. Keep this owner focused
        // on shared WAL storage, native admission and captured-cut contracts.
        .filters = selectTestFilters(b, &.{ "serverless indexed", "serverless multiprovider", "external lake shared collector registry", "external lake bounded WAL cuts", "external lake segmented WAL", "external lake WAL collection", "external lake unified WAL", "serverless object WAL whole-log" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-object-wal-test", "Run shared object WAL, lake adaptation and reclamation contracts")
        .dependOn(&addFilteredTestRunArtifact(b, object_wal_tests).step);

    const serverless_default_filters = [_][]const u8{"serverless"};
    const serverless_tests = b.addTest(.{
        // macOS ReleaseFast measured 10.74 GB for this root. Reserve realistic
        // compiler headroom for aggregate scheduling; Linux CI stays bounded.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 13 else 7) * 1024 * 1024 * 1024,
        .root_module = antfly_test_mod,
        // Keep module-discovery anchors reachable even for narrow runtime
        // selections; otherwise filtered-out module tests hide their imports.
        .filters = &serverless_default_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_serverless_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, serverless_tests, selectTestFilters(b, &serverless_default_filters));
    const multiprovider_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &serverless_default_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_multiprovider_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, multiprovider_tests, &.{ "multiprovider", "indexed WAL selection" });
    b.step("antfly-multiprovider-test", "Run shared provider revision, runtime ownership and indexed WAL selection contracts").dependOn(&run_multiprovider_tests.step);
    const serverless_test_step = b.step("antfly-serverless-test", "Run serverless and serverless transport tests");
    serverless_test_step.dependOn(&run_serverless_tests.step);

    // The page engine is shared with Lite/object-store users. Dependency
    // module tests need their own compilation root after the extraction.
    const ordered_tree_mod = b.createModule(.{ .root_source_file = b.path("lib/objectstore/src/ordered_tree.zig"), .target = target, .optimize = optimize });
    test_imports.configure(b, ordered_tree_mod, true);
    const ordered_tree_tests = b.addTest(.{ .root_module = ordered_tree_mod, .filters = &.{"serverless"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const run_ordered_tree_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, ordered_tree_tests, &.{"serverless"});
    serverless_test_step.dependOn(&run_ordered_tree_tests.step);
    b.step("antfly-ordered-tree-test", "Run shared immutable ordered page contracts").dependOn(&run_ordered_tree_tests.step);

    const object_store_test_step = b.step("antfly-object-store-test", "Run shared object transaction and commit protocols");
    object_store_test_step.dependOn(&run_ordered_tree_tests.step);
    for ([_]struct { path: []const u8, filter: []const u8 }{ .{ .path = "lib/objectstore/src/immutable_log.zig", .filter = "immutable log" }, .{ .path = "lib/objectstore/src/transactional_store.zig", .filter = "object-native" } }) |suite| {
        const mod = b.createModule(.{ .root_source_file = b.path(suite.path), .target = target, .optimize = optimize });
        test_imports.configure(b, mod, true);
        const tests = b.addTest(.{ .root_module = mod, .filters = &.{suite.filter}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
        const run = addFilteredTestRunArtifactWithRuntimeFilters(b, tests, &.{suite.filter});
        object_store_test_step.dependOn(&run.step);
        serverless_test_step.dependOn(&run.step);
    }

    const document_facts_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/serverless_facts_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, document_facts_test_mod, true);
    document_facts_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const document_facts_tests = b.addTest(.{
        .root_module = document_facts_test_mod,
        .filters = selectTestFilters(b, &.{"document facts"}),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_document_facts_tests = addFilteredTestRunArtifact(b, document_facts_tests);
    b.step("antfly-document-facts-test", "Run focused immutable document facts and scheduling tests").dependOn(&run_document_facts_tests.step);

    const ranking_tests = b.addTest(.{
        .name = "serverless-ranking-tests",
        .root_module = document_facts_test_mod,
        .filters = &.{ "serverless.query.top_docs.", "serverless.query.indexed_reader.", "serverless.query.exact_scan." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-serverless-ranking-test", "Run bounded serverless ranking, pagination and exact scan tests").dependOn(&addFilteredTestRunArtifact(b, ranking_tests).step);

    const publication_protocol_tests = b.addTest(.{
        .root_module = document_facts_test_mod,
        .filters = selectTestFilters(b, &.{ "publication input", "publication postings", "publication continuation", "native write plan", "native read plan" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_publication_protocol_tests = addFilteredTestRunArtifact(b, publication_protocol_tests);
    b.step("antfly-publication-protocol-test", "Run native publication continuation and read/write planning tests").dependOn(&run_publication_protocol_tests.step);
    serverless_test_step.dependOn(&run_publication_protocol_tests.step);

    const read_state_tests = b.addTest(.{
        .root_module = document_facts_test_mod,
        .filters = selectTestFilters(b, &.{ "native read plan", "indexed WAL document projection", "resident serving shard" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-read-state-test", "Run native read-state ownership, point projection and retention contracts").dependOn(&addFilteredTestRunArtifact(b, read_state_tests).step);

    const graph_page_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/graph_page_tree_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, graph_page_test_mod, true);
    graph_page_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const graph_page_tests = b.addTest(.{
        .root_module = graph_page_test_mod,
        .filters = selectTestFilters(b, &.{ "serverless.graph_segment.", "serverless graph", "serverless.artifacts.fs_store.", "serverless.build.lake_build_limits." }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_test_step = b.step("antfly-graph-test", "Run graph algorithms, topology, pages, query and recovery tests");
    const graph_pages_step = b.step("antfly-graph-pages-test", "Run immutable page publication and upload admission contracts");
    graph_pages_step.dependOn(&run_ordered_tree_tests.step);
    graph_pages_step.dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, graph_page_tests, selectTestFilters(b, &.{ "serverless.graph_segment.", "serverless graph", "serverless.artifacts.fs_store.", "serverless.build.lake_build_limits." })).step);

    const serverless_manifest_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/serverless_manifest_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, serverless_manifest_test_mod, true);
    serverless_manifest_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const serverless_manifest_tests = b.addTest(.{
        .root_module = serverless_manifest_test_mod,
        .filters = &.{
            "objectstore-backed manifest store supports publish and list",
            "serverless retention",
            "serverless manifest GC floor",
            "serverless fs manifest store",
            "serverless object manifest candidate",
            "scoped uploads",
            "manifest head CAS verifies a stat ETag when GET omits it",
            "objectstore-backed manifest store resolves conditional create races by content",
            "host object storage delegates through callbacks",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_serverless_manifest_tests = addFilteredTestRunArtifact(b, serverless_manifest_tests);
    const serverless_manifest_test_step = b.step("antfly-serverless-manifest-test", "Run focused serverless manifest object-store tests");
    serverless_manifest_test_step.dependOn(&run_serverless_manifest_tests.step);

    const serverless_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/serverless_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, serverless_runtime_test_mod, true);
    serverless_runtime_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const serverless_runtime_tests = b.addTest(.{
        .root_module = serverless_runtime_test_mod,
        .filters = selectTestFilters(b, &.{ "managed runtime", "external lake retained closure", "background publisher", "serverless named producers", "serverless S3 client pool" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_serverless_runtime_tests = addFilteredTestRunArtifact(b, serverless_runtime_tests);
    b.step("antfly-serverless-runtime-test", "Run focused serverless maintenance ownership and lifecycle tests").dependOn(&run_serverless_runtime_tests.step);

    const lake_scaffold_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_scaffold_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lake_scaffold_test_mod, true);
    lake_scaffold_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const source_transaction_lake_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_scaffold_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, source_transaction_lake_mod, true);
    const source_transaction_lake_source = source_transaction_lake_mod.import_table.get("antfly_local_sources").?;
    const source_transaction_lake_selection = b.addOptions();
    source_transaction_lake_selection.addOption([]const []const u8, "names", &.{"serverless_external_source_mod"});
    source_transaction_lake_source.addOptions("antfly_local_test_sources", source_transaction_lake_selection);
    const source_transaction_lake_tests = b.addTest(.{
        .root_module = source_transaction_lake_source,
        .filters = &.{ "lake native row commit", "serverless external source module compiles" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    source_transaction_step.dependOn(&b.addRunArtifact(source_transaction_lake_tests).step);
    const lake_scaffold_tests = b.addTest(.{
        // Measured macOS ReleaseSafe partition peak: 15.67 GB. Reserve headroom
        // for native lake API codegen rather than failing scheduler admission.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 18 else 10) * 1024 * 1024 * 1024,
        .root_module = lake_scaffold_test_mod,
        .filters = &.{ "lake", "parquet", "iceberg", "external source", "row fragment", "sidecar", "serverless.segment.sidecar_manifest.test." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_lake_scaffold_tests = addFilteredTestRunArtifact(b, lake_scaffold_tests);
    // Query-engine and SQL owners run their shared kernels and lake-named
    // regressions. Broad scaffold filters must not select those tests again.
    addRuntimeSkipTestFilters(run_lake_scaffold_tests, &.{ "encoding.roaring.test.", "sql.", "storage.rowsource.types.test.", "storage.typed_json.test.", "system_catalog.domain.test." });
    const lake_integration_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_integration_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    var lake_integration_imports = test_imports;
    lake_integration_imports.runtime = @import("lake_execution_tests.zig").sourceImports(b, antfly_imports);
    lake_integration_imports.configure(b, lake_integration_mod, true);
    lake_integration_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lake_integration_tests = b.addTest(.{
        .root_module = lake_integration_mod,
        .filters = selectTestFilters(b, &.{ "lake SQL", "external lake", "native public retained cover" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-integration-test", "Run public lake binding and SQL cursor integration tests").dependOn(&addFilteredTestRunArtifact(b, lake_integration_tests).step);
    const cypher_capture_tests = b.addTest(.{
        .root_module = lake_integration_mod,
        .filters = &.{ "external lake Cypher execution reads immutable native document and graph cuts", "statement cut cleanup protects readers and immediately frees admission", "lake SQL GRAPH_TABLE shared graph joins", "graph statements bind privacy versions before capturing owners", "graph readiness failures remain retryable" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-native-capture-test", "Verify immutable materialization and native capture capabilities")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_capture_tests).step);
    const distributed_sql_filters = &.{ "distributed SQL", "internal service strict" };
    const distributed_sql_tests = b.addTest(.{
        .root_module = lake_integration_mod,
        .filters = distributed_sql_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("distributed-sql-test", "Verify distributed lake SQL semantics, RPC, ownership and recovery")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, distributed_sql_tests, distributed_sql_filters).step);

    const lake_vacuum_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_vacuum_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lake_vacuum_mod, true);
    lake_vacuum_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lake_vacuum_tests = b.addTest(.{
        .root_module = lake_vacuum_mod,
        .filters = selectTestFilters(b, &.{ "external lake vacuum", "external lake expiring", "external lake bounded WAL retained cuts" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-vacuum-test", "Run bounded lake maintenance, fencing and recovery tests").dependOn(&addFilteredTestRunArtifact(b, lake_vacuum_tests).step);
    const text_frontier_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_text_frontier_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, text_frontier_mod, true);
    text_frontier_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const text_frontier_tests = b.addTest(.{
        .root_module = text_frontier_mod,
        .filters = selectTestFilters(b, &.{ "external lake composed prepared readers", "system catalog physical aliases retain live permission", "external lake global frontier", "external lake metadata navigation", "external lake bounded window profiles", "external lake exact segment admission", "external lake typed delivery", "external lake bounded transforms", "external lake bounded window lookahead", "external lake bounded WAL", "constant score" }),
        // The full external-lake Debug selection measured 12.92 GB on macOS;
        // optimized codegen peaks near 10 GB. Reserve compiler headroom so a
        // broader test filter can run without a failed RSS admission/recompile.
        .max_rss = @as(usize, if (optimize == .debug) (if (target.result.os.tag == .macos) 16 else 8) else 12) * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-text-frontier-test", "Verify metadata-only global admission, score bounds, ties and bounded profile aggregation")
        .dependOn(&addFilteredTestRunArtifact(b, text_frontier_tests).step);
    const native_source_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_native_source_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, native_source_mod, true);
    const native_source_filters = selectTestFilters(b, &.{
        "external lake execution",
        "external lake protected filesystem artifacts",
        "external lake immutable native files reopen",
    });
    const native_source_tests = b.addTest(.{
        .root_module = native_source_mod,
        .filters = native_source_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-native-source-test", "Verify native source memory bounds, immutable receipts and reopen")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, native_source_tests, native_source_filters).step);
    const recent_native_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_recent_native_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, recent_native_mod, true);
    const recent_native_tests = b.addTest(.{
        .root_module = recent_native_mod,
        .filters = &.{"external lake bounded WAL native"},
        .max_rss = 8 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lake-recent-native-test", "Verify cooperative recent dense/sparse construction cancellation")
        .dependOn(&addFilteredTestRunArtifact(b, recent_native_tests).step);
    const filtered_topk_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_filtered_topk_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, filtered_topk_mod, true);
    const filtered_topk_tests = b.addTest(.{
        .root_module = filtered_topk_mod,
        .filters = &.{ "producer top k", "logical value borrowed", "deferred membership refines", "PostingsIterator advanceTo", "observed physical ordering", "streaming boolean", "search.scorer.", "sparse exclusion masks", "public ordering seeks complete ties", "public tie row cursors", "warm tie pagination", "sparse predicate planning", "text statistics", "necessary term routing", "retained closure", "dynamic exact keys" },
        .max_rss = 8 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const filtered_topk_step = b.step("lake-filtered-topk-test", "Verify bounded native membership, exclusion masks and cached public ties");
    filtered_topk_step.dependOn(&addFilteredTestRunArtifact(b, filtered_topk_tests).step);
    // Rank cursors belong to the shared objectstore engine after extraction.
    // Keep their coverage in this lake gate without silently accepting an
    // empty local-owner selection or importing a second copy of the engine.
    const run_ordered_rank_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, ordered_tree_tests, &.{"rank cursors"});
    filtered_topk_step.dependOn(&run_ordered_rank_tests.step);
    const lake_renewal_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_renewal_benchmark.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lake_renewal_mod, true);
    const remote_renewals = b.addRunArtifact(b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = lake_renewal_mod,
        .filters = &.{"remote lake renewal benchmark"},
    }));
    remote_renewals.has_side_effects = true;
    b.step("remote-lake-renewal-benchmark", "Measure lake renewals against ANTFLY_LAKE_BENCH_URI").dependOn(&remote_renewals.step);
    const lake_refinement_bench_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/lake_refinement_bench_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, lake_refinement_bench_mod, true);
    lake_refinement_bench_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    const lake_refinement_bench = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = lake_refinement_bench_mod, .filters = &.{"native dictionary refinement benchmark"} });
    b.step("lake-native-refinement-bench", "Compare repeated and reused native Parquet dictionary decoding").dependOn(&b.addRunArtifact(lake_refinement_bench).step);
    const bitmap_seek_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/bitmap_seek_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    bitmap_seek_bench_mod.addImport("roaring", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/encoding/roaring.zig"),
        .target = target,
        .optimize = optimize,
    }));
    const bitmap_seek_bench = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = bitmap_seek_bench_mod, .filters = &.{"native bitmap lower-bound seek benchmark"} });
    b.step("lake-bitmap-seek-bench", "Measure fresh bitmap lower-bound probes across 50 million ordinals").dependOn(&b.addRunArtifact(bitmap_seek_bench).step);

    const lake_test_step = b.step("lake-test", "Run Antfly lake-native tests");
    lake_test_step.dependOn(&run_lake_scaffold_tests.step);
    unit_test_step.dependOn(&run_lake_scaffold_tests.step);

    const data_tests_addTests_result = data_tests.addTests(b, .{
        .target = target,
        .data_runtime_test_mod = data_consumer_module,
        .data_implementation_module = data_implementation_module,
        .data_storage_test_mod = data_storage_test_mod,
    });
    const run_lib_data_runtime_tests = data_tests_addTests_result.run_lib_data_runtime_tests;
    const run_lib_data_storage_tests = data_tests_addTests_result.run_lib_data_storage_tests;
    const reader_admission_step = b.step("antfly-store-reader-admission-test", "Verify durable decoder readiness and incarnation-bound schema reader advertisement");
    const reader_contract_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/common/schema_readers.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const reader_contract_run = b.addRunArtifact(reader_contract_tests);
    reader_admission_step.dependOn(&reader_contract_run.step);
    unit_test_step.dependOn(&reader_contract_run.step);
    for ([_]struct { module: *std.Build.Module, filters: []const []const u8 }{
        .{ .module = metadata_unit_baseline_mods[1], .filters = &.{ "system catalog schema reader readiness", "system catalog schema reader publication", "catalog projection schema reader facts" } },
        .{ .module = metadata_unit_baseline_mods[8], .filters = &.{"system catalog schema reader table"} },
        .{ .module = data_consumer_module, .filters = &.{"data runtime schema reader"} },
    }) |fixture| {
        const tests = b.addTest(.{
            .root_module = fixture.module,
            .filters = fixture.filters,
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        reader_admission_step.dependOn(&addFilteredTestRunArtifact(b, tests).step);
    }

    const db_tests_addTests_result = db_tests.addTests(b, .{
        .antfly_test_mod = antfly_test_mod,
    });
    const run_lib_db_txn_tests = db_tests_addTests_result.run_lib_db_txn_tests;
    const run_lib_db_enrichment_tests = db_tests_addTests_result.run_lib_db_enrichment_tests;
    const run_lib_db_result_shape_tests = db_tests_addTests_result.run_lib_db_result_shape_tests;

    const production_cluster_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/production_cluster_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    test_imports.configureConsumer(b, production_cluster_mod);
    production_cluster_mod.addImport("quepaxa", options.quepaxa);
    production_cluster_mod.addImport("antfly_admin_openapi", antfly_imports.admin_openapi);
    production_cluster_mod.addImport("antfly_internal_openapi", antfly_imports.internal_openapi);

    const statement_vopr_runner = if (antfly_imports.statement_terminal_trace)
        b.path("pkg/antfly-embedded/src/statement_test_runner.zig")
    else
        b.path("pkg/antfly-embedded/src/test_runner.zig");
    const public_document_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = statement_vopr_runner, .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{
            "metadata VOPR public read convergence",
            "metadata VOPR http cluster serves public lifecycle from a non-host node after public create",
            "metadata VOPR http cluster forwards public split flow from a non-host node after public create",
            "metadata VOPR http cluster uses live median key for automatic split planning",
            "metadata VOPR http cluster uses remote live median key when metadata leader is not a shard replica",
            "metadata VOPR http cluster serves public traffic across automatic split under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic split after leader restart under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic split after source leader restart under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic split after leader partition under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic split after metadata leader partition",
            "metadata VOPR http cluster forwards public merge flow from a non-host node after public create",
            "metadata VOPR http cluster forwards public table io after merge finalization from a non-host node",
            "metadata VOPR http cluster forwards public table io after independent range merge under a follower link partition",
            "metadata VOPR http cluster serves public traffic across automatic merge under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic merge after leader restart under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic merge after donor leader restart under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic merge after leader partition under delayed raft transport",
            "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader partition",
            "metadata VOPR http cluster serves public traffic across automatic merge without an injected fault",
            "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader restart",
            "metadata VOPR http cluster serves public traffic across automatic merge after donor group leader restart",
            "metadata VOPR http cluster serves public traffic across automatic merge after receiver group leader restart",
            "metadata VOPR http cluster recovers automatic merge after a lost receipt and two leader transfers",
            "metadata VOPR http cluster forwards public table io from a non-host node",
            "metadata VOPR http cluster forwards public table io across split ranges from a non-host node",
        },
        .max_rss = production_vopr_compile_max_rss,
    });

    const metadata_tests_addTests_result = metadata_tests.addTests(b, .{
        .public_document_vopr_tests = public_document_vopr_tests,
        .stripped_native_arm64_linux_debug = stripped_native_arm64_linux_debug,
        .target = target,
        .antfly_test_mod = antfly_test_mod,
        .metadata_storage_test_mod = metadata_unit_baseline_mods[metadata_unit_baseline_mods.len - 1],
    });
    const run_lib_metadata_vopr_data_tests = metadata_tests_addTests_result.run_lib_metadata_vopr_data_tests;
    const lib_metadata_runtime_filters = metadata_tests_addTests_result.lib_metadata_runtime_filters;
    const lib_metadata_test_step = metadata_tests_addTests_result.lib_metadata_test_step;
    const run_lib_metadata_vopr_virtual_smoke_tests = metadata_tests_addTests_result.run_lib_metadata_vopr_virtual_smoke_tests;
    const run_lib_metadata_vopr_tests = metadata_tests_addTests_result.run_lib_metadata_vopr_tests;
    const lib_metadata_vopr_chaos_tests = metadata_tests_addTests_result.lib_metadata_vopr_chaos_tests;
    const lib_metadata_vopr_transition_chaos_filters = metadata_tests_addTests_result.lib_metadata_vopr_transition_chaos_filters;
    const lib_metadata_vopr_public_chaos_filters = metadata_tests_addTests_result.lib_metadata_vopr_public_chaos_filters;
    const lib_metadata_vopr_placement_chaos_filters = metadata_tests_addTests_result.lib_metadata_vopr_placement_chaos_filters;
    const lib_metadata_vopr_public_integration_test_step = metadata_tests_addTests_result.lib_metadata_vopr_public_integration_test_step;

    const api_tests_addTests_result = api_tests.addTests(b, .{
        .production_cluster_mod = production_cluster_mod,
        .api_http_runtime_test_mod = api_http_runtime_test_mod,
        .vopr = vopr_mod,
        .optimize = optimize,
        .openapi_root_check = openapi_root_check,
        .antfly_imports = antfly_imports,
        .antfly_test_mod = antfly_test_mod,
        .run_lib_usermgr_tests = run_lib_usermgr_tests,
    });
    root_test_step.dependOn(api_tests_addTests_result.distributed_query_availability_step);
    const public_api_parity_step = api_tests_addTests_result.public_api_parity_step;
    const run_lib_api_auth_tests = api_tests_addTests_result.run_lib_api_auth_tests;
    const run_algebraic_dynamic_template_tests = api_tests_addTests_result.run_algebraic_dynamic_template_tests;
    const run_lib_api_connections_tests = api_tests_addTests_result.run_lib_api_connections_tests;
    const run_lib_api_storage_authority_tests = api_tests_addTests_result.run_lib_api_storage_authority_tests;
    changefeed_control_step.dependOn(&b.top_level_steps.get("native-history-consumer-test").?.step);
    unit_test_step.dependOn(&b.top_level_steps.get("native-history-consumer-test").?.step);
    const api_table_writes_docid_test_mod = api_tests_addTests_result.api_table_writes_docid_test_mod;
    const api_table_reads_docid_test_mod = api_tests_addTests_result.api_table_reads_docid_test_mod;
    const run_lib_api_docid_tests = api_tests_addTests_result.run_lib_api_docid_tests;
    const api_derived_coverage_test_mod = api_tests_addTests_result.api_derived_coverage_test_mod;
    const run_lib_api_derived_coverage_tests = api_tests_addTests_result.run_lib_api_derived_coverage_tests;
    const run_lib_serverless_docid_tests = api_tests_addTests_result.run_lib_serverless_docid_tests;
    const run_api_transactions_docid_tests = api_tests_addTests_result.run_api_transactions_docid_tests;
    const run_api_table_writes_docid_tests = api_tests_addTests_result.run_api_table_writes_docid_tests;
    const run_api_table_reads_docid_tests = api_tests_addTests_result.run_api_table_reads_docid_tests;
    const run_api_public_table_http_docid_tests = api_tests_addTests_result.run_api_public_table_http_docid_tests;
    const run_raft_transition_runtime_docid_tests = api_tests_addTests_result.run_raft_transition_runtime_docid_tests;
    const run_api_table_writes_production_regression_unit_tests = api_tests_addTests_result.run_api_table_writes_production_regression_unit_tests;
    const run_lib_docid_lifecycle_tests = api_tests_addTests_result.run_lib_docid_lifecycle_tests;
    const public_api_parity_tests = api_tests_addTests_result.public_api_parity_tests;

    const openapi_root_check_step = b.step("openapi-root-check", "Check that the bundled root OpenAPI spec matches the modular Zig specs");
    openapi_root_check_step.dependOn(&openapi_root_check.step);

    const run_lib_metadata_vopr_forwarding_integration_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        public_document_vopr_tests,
        &.{"forwards public table io"},
    );
    const lib_metadata_vopr_forwarding_integration_test_step = b.step("lib-metadata-vopr-forwarding-integration-test", "Run public table I/O forwarding integration tests only");
    lib_metadata_vopr_forwarding_integration_test_step.dependOn(&run_lib_metadata_vopr_forwarding_integration_tests.step);

    const lib_metadata_service_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "store observer ",
            "metadata service ",
            "cdc work permit ",
            "metadata proposal receipt ",
            "metadata reconciliation plan uses one terminal receipt for ordered apply",
            "metadata reconciliation sequential plans fence rejection proofs after a transition",
            "metadata reconciliation never appends an ordinary placement after hidden BEGIN races preflight",
            "table workflow cancellation stops before reconciliation lease work",
            "table workflow can drive real metadata service topology and split setup",
            "table workflow can drive placement intents through the real metadata control loop",
            "metadata http service catalog cache is independent from volatile projection traffic",
            "metadata http service linearizable reads leave elections to the cadence driver",
            "lifecycle listener detach drains callbacks and preserves unrelated listeners",
            "metadata.table mutation routing forwards only to a routable remote leader",
            "metadata http client forwards table create and drop to the internal route",
            "metadata http client status role survives response and parser release",
            "metadata http client rejects invalid forwarded table names before I/O",
            "metadata http client surfaces typed rejection for forwarded table mutations only with non-admission proof",
            "metadata http client preserves transport ambiguity for forwarded table mutations",
            "metadata http client preserves extension ownership across forwarding",
            "metadata http client preserves unrecognized server outcomes for forwarded table mutations",
            "metadata http client does not replay unmarked table mutation rejection proof",
            "metadata http client round-trips server endpoints",
            "metadata http client bounds graph publication readiness and requires a versioned identity",
            "metadata http client v0.2 snapshot fallback preserves proof budget and cancellation",
            "metadata http client paged snapshot bounds admission and releases after cancellation",
            "stamped definition replacement falls back to v0.2 text route",
            "definition replacement does not replay an ambiguous admitted request",
            "routed table mutation",
            "forwarded create body limit",
            "table mutation names preserve the public contract",
            "stored create table encoding",
            "raft mutation ",
            "table topology mutation ",
            "metadata http server preserves extension-owned table drop conflicts",
            "metadata http server replaces a table definition through compare-and-swap",
            "store registration preserves physical replica root identity",
            "store-root readiness returns only an exact durable v17 activation",
            "metadata node registration distinguishes definite decoder preflight from unknown rejection",
            "extension lifecycle proposal",
            "metadata.server.",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_service_tests = addFilteredTestRunArtifact(b, lib_metadata_service_tests);
    const lib_metadata_service_test_step = b.step("antfly-metadata-service-test", "Run metadata service/control-loop integration tests");
    lib_metadata_service_test_step.dependOn(&run_lib_metadata_service_tests.step);

    const catalog_contract_tests = b.addTest(.{
        .name = "catalog-contract-tests",
        .root_module = antfly_test_mod,
        .filters = &.{
            "every catalog operation declares",
            "catalog preparation waits for a published directory",
            "catalog delegation binds",
            "catalog delegation gates storage policy status before a replicated read",
            "SQL scope retirement population forwarding",
            "SQL pgwire native catalog forwarding",
            "SQL database defaults read authority",
            "routed table mutation ",

            "catalog routing preserves",
            "batch routing admission proves no attempt",
            "httpx owned response ",
            "retained read client admission retries",
            "retained read client preserves canonical",
            "retained read client never replays",
            "read admission never downgrades",
            "metadata mutation topology avoids diagnostics",
            "data raft ordered history hosted endpoints",
            "catalog backed router",
            "managed point write budget",
            "managed write recovery requires",
            "managed point read requires a service credential",
            "managed point ambiguous writes",
            "managed point route admission",
            "managed coordinator retries only writes proven to have no effect",
            "catalog admission separates",
            "catalog admission authenticates internal work",
            "catalog capabilities intersect",
            "catalog negotiation ignores",
            "metadata public api server carries auth",
            "metadata server joins the admin listener",
            // Selection is audited per filter. Name the independent checks
            // so one imported module cannot mask a missing sibling.
            "catalog maintenance bounds reconciliation",
            "catalog maintenance schedules every applicable workflow",
            "catalog maintenance pressure scan",
            "catalog publication preserves",
            "metadata service status reflects reconcile lease ownership",
            "catalog client binds",
            "logical collection admission preserves",
            "FK generation proof decoder gates",
            "catalog receipt activation binds",
            "catalog root control observes",
            "store-root enrollment status is a body-bound admin read",
            "SQL pgwire native metadata system catalog distinguishes preflight",
            "SQL pgwire native metadata system catalog mutation distinguishes pre-dispatch rejection",
            "SQL pgwire native metadata RPC preserves explicit submission evidence",
            "backup preparation preserves interruption errors",
            "catalog retirement resolves",
            "catalog recovery binds",
            "hosted catalog workflows inherit",
            "hosted catalog rejects scheduling hints",
            "hosted catalog sizes routed and colocated",
            "hosted catalog propagates peer TLS requirements",
            "hosted catalog derives SQL peer deadlines",
            "hosted catalog routes retained credentials",
            "metadata SQL session routing",
            "publication receipt admission ",
            "publication report checks roster",
            "subscription receipt RPC snapshot attestation requires",
            "subscription receipt RPC binds internal service",
            "backup cohort admission waits",
            "backup cohort ambiguous publication",
            "backup cohort recovery binds published owner seals",
            "backup cohort discovery pins",
            "api session maintenance fences publication",
            "api session maintenance skips revoked",
            "catalog restore dispatch recovers after a failed wake",
            "catalog restore dispatch proves native authority",
            "catalog restore progress cannot lose",
            "catalog restore progress suspends an original assignment",
            "catalog CDC schedule separates shutdown",
            "catalog CDC schedule resumes separate scans",
            "catalog CDC schedule checks assignment and cancellation",
            "SQL scope retirement population job admission",
            "restore admission fences queued controls",
            "catalog restore workers keep",
            "restore worker authority is fenced",
            "restore worker authority is forwarded",
            "restore job observation authorizes",
            "catalog table callbacks ",
            "authoritative catalog mutation boundaries",
            "stamped catalog mutations retain",
            "direct index deletion rejects extension-owned indexes",
            "direct index creation rejects extension-owned index names",
            "direct schema update rejects extension-owned data shapes",
            "catalog routing disposition is authority scoped",
            "catalog watch preserves the full cursor",
            "catalog watch separates readiness from routing",
            "catalog watch recognizes the three extension projections",
            "catalog convergence respects the first fence",
            "catalog convergence checks fresh voter reports",
            "catalog convergence blocks restoring ranges",
            "catalog convergence observes the dropped identity",
            "catalog convergence recovers transient reads",
            "catalog convergence observes progress during the read",
            "api http server dispatches extension lifecycle mutations",
            "api http server serves extension catalog reads",
            "extension lifecycle materializes",
            "extension lifecycle drops",
            "httpx antfly schema update returns full table status after projection",
            "httpx schema patch merges at the authority",
            "httpx schema validation pins authoritative",
            "schema projection detects",
            "schema projection expectation uses",
            "api http server create table with local writes",
            "catalog creation keeps the same recovery handle",
            "catalog creation observes only the exact",
            "initial foreign-key create distinguishes unknown admission",
            "FK publication distinguishes unavailable preflight",
            "api http server serves table create and drop",
            "tenant transaction reconciles a concurrent winner",
            "tenant transaction only retries proven refusals",
            "api restore rollback ",
            "api http server durability-pending restore preserves committed metadata",
            "busy staged restore owner retains its pinned attempt",
            "restore cutover readiness waits without exponential retry",
            "staged restore worker publishes a dependency complete mixed native cohort",
            "api http server table visibility helper prefers",
            "api http server drop table observes metadata absence",
            "api http server retries only pre-admission public table drop failures",
            "catalog receipt observation ",
            "table topology admission separates ",
            "catalog journal recovers an exact outcome",
            "catalog journal recovers SQL DDL before preview",
            "catalog index drop reads",
            "metadata lifecycle reconciles hidden generation",
            "metadata http server maps source split merge doc identity conflicts",
            "metadata extension operations stop canceled requests",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_catalog_contract_tests = addFilteredTestRunArtifact(b, catalog_contract_tests);
    run_catalog_contract_tests.addArg("--require-no-skips");
    // RemoteMetadataSource is exercised by the data consumer root. Keep
    // both roots in the same parity gate with independently audited filters.
    const catalog_remote_tests = @import("linked_tests.zig").add(b, .{
        .name = "catalog-remote-contract-tests",
        .root_module = data_consumer_module,
        .filters = &.{
            "remote metadata mutation",
            "remote metadata status source advertises exact table drop",
            "remote metadata routing negotiation",
            "remote metadata source retains mutation authority",
            "remote metadata source restore staging",
            "remote metadata changefeed port",
            "remote policy publication",
            "remote metadata neutral counter",
            "remote metadata source pins read affinity",
            "remote metadata source backs off between complete catalog passes",
            "remote graph routing ",
            "remote graph generation cancellation ",
            "remote graph cold snapshot affinity ",
            "privacy remote mutation forwarding",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_catalog_remote_tests = catalog_remote_tests.run(b);
    run_catalog_remote_tests.addArg("--require-no-skips");
    const catalog_contract_step = b.step("antfly-catalog-contract-test", "Verify shared catalog dispatch, admission, capabilities and recovery");
    catalog_contract_step.dependOn(&run_catalog_contract_tests.step);
    catalog_contract_step.dependOn(&run_catalog_remote_tests.step);

    const metadata_admission_proof_tests = b.addTest(.{
        .name = "metadata-admission-proof-tests",
        .root_module = antfly_test_mod,
        .filters = &.{
            "metadata node lifecycle preserves non-admission proof only before its first mutation",
            "metadata node registration separates its initial snapshot",
            "metadata node registration distinguishes definite decoder preflight from unknown rejection",
            "store report conflicts preserve non-application and unknown outcomes separately",
            "metadata reconciliation sequential plans fence rejection proofs after a transition",
            "metadata mutation non-admission classification excludes ambiguous authority failures",
            "metadata http client preserves transport ambiguity for forwarded table mutations",
            "metadata http client classifies a provably unsent table mutation",
            "metadata http client never replays ambiguous lifecycle writes",
            "metadata http client shares deadline and cancellation across retries",
            "metadata http client forwards table create and drop to the internal route",
            "metadata http client takes one exact table ID from a committed create reply",
            "metadata http client round-trips server endpoints",
            "metadata route authority client",
            "metadata snapshot first page allocation failure",
            "metadata http client does not replay schema mutations after ambiguous transport failures",
            "metadata http client preserves unrecognized server outcomes for forwarded table mutations",
            "metadata http client does not replay reallocation after ambiguous transport failures",
            "metadata http client uses the reallocation route and maps upgrade gating",
            "metadata http client replays reallocation only with explicit mutation non-admission proof",
            "privacy transport retries a stale connection only with proof of non-delivery",
            "index alias and table definition replacements retry only proved non-application",
            "metadata http server preserves extension-owned table drop conflicts",
            "metadata http client preserves extension ownership across forwarding",
            "metadata http server maps source split merge doc identity conflicts",
            "metadata authority retry classification is fail closed",
            "table workflow proves no topology submission on lease and placement read failure",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-metadata-admission-proof-test", "Verify compound metadata proposal outcomes and HTTP replay proofs")
        .dependOn(&addFilteredTestRunArtifact(b, metadata_admission_proof_tests).step);

    const cypher_status_protocol_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "metadata runtime status producer completion", "metadata service transition commands negotiate runtime status payload versions", "runtime status native authority cannot downgrade", "catalog projection capability counts", "metadata runtime store producer completion", "metadata runtime index source producer completion" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-status-protocol-test", "Verify graph publication and producer completion survive negotiated metadata transport")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_status_protocol_tests).step);

    const lib_metadata_logic_default_filters = [_][]const u8{
        "linearizable metadata read tracker",
        "metadata service cancels read barriers",
        "restore progress synchronization",
        "table provisioner reads restore progress through shard owner adapter",
        "metadata reconciler",
        "transition state",
        "metadata server ",
        "metadata admin maps retryable authority loss to service unavailable",
        "metadata merge request validation rejects incompatible doc identity namespaces",
        "metadata split request validation rejects stale doc identity namespace",
        "transition actions",
        "placement planner",
        "metadata control loop proposes desired transitions through the service seam",
        "metadata control loop plans placement intents",
        "metadata control loop installs service median key lookup for automatic split planning",
        "table manager ",
        "metadata state ",
        "transition controller ",
        "metadata module compiles",
        "metadata transition driver ",
        "metadata storage module compiles",
        "metadata cluster incarnation has one canonical JSON representation",
        "metadata authority retry classification is fail closed",
        "restore leadership preparation retries ambiguity without permitting mutation replay",
        "table workflow can build desired topology through the control loop seam",
        "table workflow doc identity guards reject active transition intents",
        "table workflow can remove a table topology from desired state",
        "table workflow can reconcile projected local placement intents",
        "metadata raft apply store ",
        "metadata transition decoders reject unknown enum values",
        "metadata store observer ",
        "metadata state machine projects transitions through metadata apply store",
        "table provisioner restores local shard data from metadata restore intent",
        "table provisioner restore rejects mismatched doc identity namespace",
        "table provisioner replaces embedding index when metadata incarnation changes",
        "table provisioner replaces full text index when metadata incarnation changes",
        "table provisioner preserves vector incarnations across JSON formatting",
        "table provisioner can admit resolver backfill without draining corpus work",
        "runtime schema progress requires every hosted range",
        "table provisioner accepts target schema index when retained read index has inflated doc count",
        "table provisioner runtime schema progress requires authoritative O(1) identity coverage",
        "catalog table topology is order independent and detects range mutation",
        "metadata route wire conversion preserves",
        "metadata snapshot first page allocation failure",
        "system catalog snapshot transfer pages retain one view",
        "metadata http server serves status and filtered admin routes",
        "metadata admin linearizable snapshot propagates request context",
        "metadata linearizable snapshot fences and frees one owned response",
        "metadata linearizable snapshot detects concurrent projection changes",
        "coherent linearizable snapshot retries a torn capture and preserves request context",
        "metadata http client signs internal routes without leaking authority to public routes",
        "metadata http client releases catalog retry scratch under the caller budget",
        "metadata http client requires a unique recognized SQL snapshot version",
        "metadata http client fetches one bounded linearizable snapshot",
        "stamped definition replacement falls back to v0.2 text route",
        "definition replacement does not replay an ambiguous admitted request",
        "metadata http client treats missing linearizable snapshot route as unsupported",
        "metadata http server accepts internal reallocate and split merge routes",
        "metadata http server returns 400 for invalid internal restore backup locations",
        "metadata http server returns retryable authority response when reconcile lease is not held",
    };
    const lib_metadata_logic_runtime_filters = selectTestFilters(b, &lib_metadata_logic_default_filters);
    // Metadata recovery reaches the storage ABI. Keep the provider link on
    // this executable so other users of antfly_test_mod stay independent.
    const lib_metadata_logic_tests = @import("linked_tests.zig").add(b, .{
        .name = "metadata-logic-tests",
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(
            b,
            &.{"metadata."},
            lib_metadata_logic_runtime_filters,
        ),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lib_metadata_logic_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lib_metadata_logic_tests.executable,
        lib_metadata_logic_runtime_filters,
    );
    const lib_metadata_logic_test_step = b.step("antfly-metadata-logic-test", "Run metadata logic/state/planner tests");
    lib_metadata_logic_test_step.dependOn(&run_lib_metadata_logic_tests.step);

    const lib_storage_default_filters = [_][]const u8{
        "storage.",
    };
    const lib_storage_runtime_filters = selectTestFilters(b, &lib_storage_default_filters);
    const catalog_payload_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "storage.mem_ordered.", "storage.native_catalog_backend." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const catalog_payload_run = addFilteredTestRunArtifact(b, catalog_payload_tests);
    catalog_payload_run.addArg("--require-no-skips");
    b.step("native-catalog-payload-test", "Verify immutable catalog payload lifetimes across transactions and snapshots").dependOn(&catalog_payload_run.step);
    const lib_storage_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = lib_storage_runtime_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const time_series_filters = selectTestFilters(b, &.{"time series"});
    const time_series_tests = b.addTest(.{
        .name = "time-series-tests",
        .root_module = antfly_test_mod,
        .filters = time_series_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Expanded native snapshot coverage peaks at 10.83 GB on macOS
    // ReleaseFast. Reserve 12 GiB for bounded compiler scheduling.
    time_series_tests.step.max_rss = @as(usize, if (target.result.os.tag == .macos) 12 else 8) * 1024 * 1024 * 1024;
    b.step("time-series-test", "Verify fixed temporal buckets, bounds and empty measurements").dependOn(&b.addRunArtifact(time_series_tests).step);
    const time_series_storage_tests = b.addTest(.{
        .name = "time-series-storage-tests",
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &.{ "date histogram", "storage.ttl.", "storage.backup_codec.", "storage.portable_backup.", "storage.retained_effects.", "storage.document_mutation_revision.", "storage.db.maintenance.ttl_runtime.", "time series portable document codec preserves signed TTL and write versions" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Portable archive and legacy histogram coverage peaks around 6.6 GB on
    // native macOS ReleaseFast. Reserve enough for bounded build scheduling.
    time_series_storage_tests.step.max_rss = 8 * 1024 * 1024 * 1024;
    b.step("time-series-storage-test", "Verify histogram limits, TTL metadata, retained replay, and portable archive compatibility").dependOn(&b.addRunArtifact(time_series_storage_tests).step);
    const time_series_runtime_tests = b.addTest(.{
        .name = "time-series-runtime-tests",
        .root_module = api_http_runtime_test_mod,
        .filters = time_series_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    // Expanded revision/recovery and retained-tail coverage measured a
    // 12.92 GB native macOS ReleaseFast peak. Reserve 16 GiB with headroom;
    // the physical local partition inherits this scheduling claim.
    time_series_runtime_tests.step.max_rss = @as(usize, if (target.result.os.tag == .macos) 16 else 8) * 1024 * 1024 * 1024;
    b.step("time-series-runtime-test", "Verify temporal predicate proof, owner fanout and fallback contracts").dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, time_series_runtime_tests, time_series_filters).step);

    const lib_storage_test_step = b.step("antfly-storage-test", "Run local and server storage tests");
    const pessimistic_lock_native_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"pessimistic locks native LSM"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_pessimistic_lock_native_tests = addFilteredTestRunArtifact(b, pessimistic_lock_native_tests);
    run_pessimistic_lock_native_tests.addArg("--require-no-skips");
    b.step("antfly-pessimistic-lock-native-test", "Qualify LSM/WAL lock receipts, abort atomicity and bounded cold prepared handoff")
        .dependOn(&run_pessimistic_lock_native_tests.step);

    const graph_ttl_migration_tests = b.addTest(.{
        .name = "graph-ttl-migration-tests",
        .root_module = antfly_test_mod,
        .filters = selectTestFilters(b, &.{ "graph ttl migration", "db graph ttl shared GC" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("graph-ttl-migration-test", "Run bounded graph expiry namespace migration and reader fences")
        .dependOn(&addFilteredTestRunArtifact(b, graph_ttl_migration_tests).step);

    const coordinated_read_set_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"relational index system coordinated read set"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-coordinated-read-set-test", "Verify merged page ownership and cursor failure lifetimes")
        .dependOn(&addFilteredTestRunArtifact(b, coordinated_read_set_tests).step);

    const hot_standby_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &hot_standby_test_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_hot_standby_tests = addFilteredTestRunArtifact(b, hot_standby_tests);
    const hot_standby_test_step = b.step("antfly-storage-hot-standby-test", "Run hot-standby storage tests");
    hot_standby_test_step.dependOn(&run_hot_standby_tests.step);

    const policy_follower_filters = &.{"row-policy Raft apply persists fail-closed intent and finalizes after restart"};
    const policy_follower_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = policy_follower_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-row-policy-follower-test", "Verify signed follower writes finalize committed policy installation")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, policy_follower_tests, policy_follower_filters).step);

    // cmd/standby.zig is owned by the distributed runtime unit. Keep its
    // focused parser root inside pkg/antfly/src so relative imports stay
    // within the Zig module boundary, without pulling the command back into
    // the CLI unit.
    const standby_cli_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/standby_cmd_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    // The root file-imports cli_root.zig, which reaches storage and runtime
    // sources that need the same module graph as the full test module.
    test_imports.configure(b, standby_cli_test_mod, true);
    standby_cli_test_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    standby_cli_test_mod.addImport("antfly-zig", antfly_mod);
    const standby_cli_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = standby_cli_test_mod,
        .filters = &.{"standby cmd"},
        .max_rss = if (target.result.os.tag == .macos) 14 * 1024 * 1024 * 1024 else 0,
    });
    const run_standby_cli_tests = b.addRunArtifact(standby_cli_tests);
    hot_standby_test_step.dependOn(&run_standby_cli_tests.step);

    const lsm_backend_runtime_filters = selectTestFilters(b, &.{"storage.lsm_backend."});
    const lsm_backend_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(
            b,
            &.{"lsm backend module tests are reachable"},
            lsm_backend_runtime_filters,
        ),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_lsm_backend_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        lsm_backend_tests,
        lsm_backend_runtime_filters,
    );
    const lsm_backend_test_step = b.step("lsm-backend-test", "Run LSM backend unit tests only");
    lsm_backend_test_step.dependOn(&run_lsm_backend_tests.step);

    if (target.result.os.tag == .linux or (antfly_imports.platform_link_libc and target.result.os.tag == .macos)) {
        var modules: [2]*std.Build.Module = undefined;
        for (&modules) |*module| {
            module.* = b.createModule(.{
                .root_source_file = b.path("pkg/antfly-embedded/src/storage_fd_cache_link_test.zig"),
                .target = target,
                .optimize = optimize,
                .link_libc = antfly_imports.platform_link_libc,
            });
            module.*.addImport("antfly_platform", platform_mod);
            module.*.addImport("antfly_hash", hash_mod);
            antfly_imports.configureRuntimeContracts(module.*);
        }
        const provider = b.addLibrary(.{ .name = "descriptor-admission-test-provider", .root_module = modules[0] });
        modules[1].linkLibrary(provider);
        const linked = b.addTest(.{
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
            .name = "descriptor-admission-link-tests",
            .root_module = modules[1],
            .filters = &.{"native fd admission is visible across separately compiled archives"},
        });
        const run = b.addRunArtifact(linked);
        b.step("storage-fd-admission-link-test", "Verify native descriptor accounting across archives").dependOn(&run.step);
        lsm_backend_test_step.dependOn(&run.step);
    }

    const lsm_checkpoint_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "lsm native checkpoint waits", "lsm journal checkpoints bound replay", "lsm backend deferred immutable backpressure waits" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lsm-native-checkpoint-test", "Verify complete native checkpoint cuts across concurrent immutable publication")
        .dependOn(&addFilteredTestRunArtifact(b, lsm_checkpoint_tests).step);

    const vector_migration_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "source vector migration", "offline migration rejects authoritative metadata" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("vector-migration-test", "Run source ownership migration and recovery tests").dependOn(&b.addRunArtifact(vector_migration_tests).step);

    const resource_budget_runtime_filters = [_][]const u8{
        "resource manager replay skip snapshots clean up every allocation failure",
        "resource manager records and snapshots replay-document-not-visible skips per owner and index",
        "default tokenizer cache budget is aligned with its resource slice",
        "default lake range cache queue budget keeps its stable resource identity",
        "identity allocation failure rolls back every memory ledger",
        "manager teardown retires live observer snapshots",
        "batch reservation is atomic across inference resource slices",
        "classified batch reservation distinguishes size from contention",
        "aggregate host memory admission is atomic across slices",
        "bounded observer growth grants aggregate slice and host capacity atomically",
        "owned split reservations prevent concurrent headroom theft",
        "owned split reservations reclaim before partial fallback",
        "owned split secondary credit transfers into a budgeted allocator",
        "pinned split credit survives idle allocation windows",
        "logical inference slices can charge only physical host memory",
        "mapped residency observations never consume inference host admission",
        "batch release accounting errors fail closed",
        "single release and observer mismatch cannot debit unrelated memory",
        "resource identity ledgers bound tombstones across churn and reject stale owners",
        "bounded oversized progress cannot bypass aggregate host memory",
        "resource manager observes over-budget external usage",
        "identity-aware cache admission rejects growth and always permits shrink",
        "resource manager evaluates projected admission with configured action",
        "resource manager bounds soft write throttling without waiting for compaction publication",
        "resource manager records index repair activation pause separately from cleanup",
        "catchUpIndex refuses to open an apply window after its deadline",
        "cache reports shared byte usage to resource manager",
        "cache falls back to a transient handle when retention exceeds the resource envelope",
        "cache transfers existing usage when resource manager changes",
        "shared LSM cache yields to foreground aggregate admission",
        "shared LSM resource reclaimer",
        "native read scratch pool",
        "leann managed reembed cache",
        "external lake native chunk reclamation",
        "lsm backend native WAL retention preserves disk pressure",
        "lsm backend accounts retained wal bytes in the resource manager",
        "lsm backend resource manager throttles projected immutable state",
        "lsm backend resource manager reclaims local durable state before rejecting",
        "lsm local byte budget evicts cache ownership but charges pinned payload until final release",
        "derived backlog tracker accounts payload and sequence ownership",
        "derived backlog tracker fails closed when sequence accounting allocation fails",
        "derived backlog tracker bounds sequence-only admission drain window",
        "derived backlog retires the ordered prefix and compacts after half is retired",
        "hbc shared cache namespaces entries",
        "hbc index reports shared cache ownership",
        "hbc shared cache evicts across namespaces under one resource budget",
        "hbc shared cache CLOCK refreshes recency on borrowed vector hits",
        "hbc shared vector replacement cannot return an older external value",
        "hbc vector fill captured before a committed mutation cannot repopulate stale data",
        "hbc shared detached leases remain physically accounted until release",
        "hbc standalone detached leases remain physically accounted until release",
        "hbc standalone cache yields to foreground aggregate admission",
        "hbc resource reclaimer never waits for an active cache owner",
        "hbc idle trim skips borrowed entries while releasing cold neighbors",
        "hbc shared cache idle trim",
        "posting patch cache",
        "hbc retains a bounded pool of concurrent search scratch",
        "resource pressure reclaims retained flat search scratch",
        "failed search scratch reservation keeps partially grown buffers accounted",
        "hbc concurrent vector admission samples at a full steady target",
        "hbc exact-route vector admission samples outside the search epoch",
        "hbc decoded residency lease reserves a complete query and bypasses mid-query sampling",
        "hbc sampled decoded residency evolves a full resident set within its byte target",
        "hbc decoded residency fails closed when pinned entries prevent precharge",
        "hbc route observation counts external distance timing once",
        "dense vector load session switches to retained LSM ownership before reservation overrun",
        "production external vector session evolves a saturated decoded resident set",
        "hbc shared cache reclaims exact vectors before protected routing nodes",
        "hbc shared cache reclaims an over-quota namespace for a borrowing peer",
        "hbc shared vector cache warms during concurrent search",
        "hbc external rerank loads metadata only for decoded vector misses",
        "hbc shared vector publication coalesces concurrent duplicate fills",
        "hbc retained node and quantized handles survive threaded eviction",
        "hbc vector artifact reads avoid duplicate LSM block residency only with retained vectors",
        "searchWithRequest applies filter prefix and distance bounds",
        "hbc cache reports byte usage to resource manager",
        "hbc search charges estimated quantized scan bytes to node admission",
        "dense search bandwidth admission is FIFO and work weighted",
        "dense search bandwidth admission removes cancelled waiters",
        "hbc resource manager reattachment is idempotent and transfers local cache usage",
        "hbc cache shrinks to resource budget under pressure",
        "resource manager derives elastic HBC cache-class policy from pressure",
        "resource manager bounds adaptive HBC benefit-per-byte targets",
        "adaptive HBC benefit retains miss cost through all-hit samples",
        "resource manager apportions reclaim across weighted cache owners",
        "resource manager invokes reclaimers without holding registry mutex",
        "resource manager grows optional cache reservations",
        "linked owner allocation probe",
        "linked owner page sample",
        "post-ingest trim",
        "foreground admission reclaims cache bytes and retries atomically",
        "classified batch chooses foreground requester when cache slice is first",
        "resource-managed mapped residency evicts cold segments and preserves hot mappings",
        "provisioned group storage derives all resource budgets",
        "provisioned dense native authority gate is fail-closed and monotonic",
        "provisioned lsm cache is an elastic share of the node envelope",
        "provisioned HBC cache is an elastic share of the node envelope",
        "standalone resource manager derives elastic storage cache envelopes",
        "effective process memory limit preserves source and clamps explicit requests",
        "resource manager capacity source is immutable after composition",
        "capacity percentage safety floor is capped on large volumes",
        "capacity reservation revalidation fails closed when available space falls",
        "resource manager quiet deadlines follow the supplied awake clock",
        "resource manager background deferral follows slice policy",
        "budgeted allocator admits before allocation and releases exact live bytes",
        "budgeted allocator reclamation is opt in and retries without raising limits",
        "budgeted allocator reclaim denial does not retry a busy cache",
        "budgeted allocator allows concurrent operations within the shared hard limit",
        "budgeted allocator amortizes manager reservations and releases idle credit",
    };
    // Retain the API declaration walk that owns provisioned_storage. Zig
    // compile filters otherwise prune that module before the exact runtime
    // filter can select its resource-budget test.
    const resource_budget_compile_filters = [_][]const u8{"api module compiles"} ++ resource_budget_runtime_filters;
    const resource_budget_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &resource_budget_compile_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_resource_budget_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        resource_budget_tests,
        &resource_budget_runtime_filters,
    );
    const filesystem_capacity_tests = b.addTest(.{
        .root_module = filesystem_capacity_test_mod,
        .filters = &.{"filesystem capacity probe reports the test volume"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_filesystem_capacity_tests = addFilteredTestRunArtifact(b, filesystem_capacity_tests);
    // Keep the filesystem probe in the default resource-budget lane instead of
    // adding another concurrently runnable unit-test process. The default unit
    // graph is intentionally broad, and an extra process here can turn short
    // listener/storage timing tests into load-dependent failures.
    run_resource_budget_tests.step.dependOn(&run_filesystem_capacity_tests.step);
    const resource_budget_test_step = b.step("resource-budget-test", "Run storage resource-manager accounting tests");
    resource_budget_test_step.dependOn(&run_resource_budget_tests.step);

    const dense_index_lifecycle_regression_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{
            "posting WAL capacity",
            "native posting initial acceleration",
            "db online vector publication",
            "db multi-source dense target",
            "db artifact dense target prefers current incarnation outcomes over stale name counter",
            "db dense target reads atomic outcome and source coverage snapshot",
            "db artifact dense reset waits for catalog readers before closing storage",
            "db dense enrichment republishes unchanged source hash from cached artifact after index reset",
            "db chunked dense enrichment replays cached artifacts after dense reset without re-embedding",
            "db restore dense rebuild publishes mixed progress before worker wait",
            "index repair state root-generation reset atomically rebinds replacement debt",
            "index repair state reads inherited v7 and v12 checkpoints",
            "index repair state rejects retired checkpoints with valid checksums",
            "index repair state persists through backend storage",
            "index repair state persists intent and provisional replay pin atomically",
            "index generation manifest is durable and fenced by identity",
            "db managed operator repair persists intent without running reconstruction inline",
            "index repair advance lease covers cancellation and deletion",
            "db restart reconciles activated dense repair without rebuilding",
            "db restart clears stale dense generation intent after clean checkpoint",
            "db missing activation certification rolls back to serviceable dense predecessor",
            "db missing activation certification exposes predecessor action required",
            "db failed activated dense generation rolls back to retained predecessor",
            "db root generation rollover preserves activated repair debt fail closed",
            "rollback action required atomically retires activation certification",
            "db repair capacity converts materialized shadow bytes into consumed reservation",
            "db automatic dense repair bootstraps missing coverage metadata",
            "db dense artifact rebuild bootstraps missing counter metadata",
            "db dense artifact rebuild force-resets corrupt external dense structure",
            "db asynchronous dense replay lag is not classified as repair debt",
            "db dense artifact rebuild rejects clean checkpoint for stale config identity",
            "db forced repair attaches to automatic generation intent idempotently",
            "db forced repair preserves missing-counter fail-closed classification",
            "db forced dense repair stays fail closed until background health proof",
            "db forced dense repair keeps structurally invalid generation fail closed",
            "db quarantined dense bootstrap tracks concurrent insert update and delete",
            "db inline dense generation remains rebuilding until outcomes cover the live corpus",
            "db dense shadow activation rejects surplus candidate coverage",
            "db document artifact child range batch atomically tracks dense artifact counters",
            "db ttl delete callback atomically removes dense artifacts and updates repair counters",
            "db replay skips a missing dense artifact after its source document was deleted",
            "db dense checksum failure on reopen preserves primary reads and journal debt",
            "db replay blocks dense embedding writes when artifact payload is missing",
            "db replay blocks and preserves corrupt dense embedding artifacts",
            "db repeated replay preserves nonblocking dense artifact repair intent",
            "db dense artifact surplus uses quarantined generation replacement",
            "db dense artifact planner does not let stale status override authoritative counter",
            "db dense artifact counter bootstrap combines snapshot with concurrent write delta",
            "db dense artifact counter bootstrap restarts from a fresh snapshot",
            "db dense artifact counter bootstrap fences stale concurrent attempt",
            "db malformed quarantined dense config does not block healthy artifact counters",
            "db query repair gate revalidates stale debt",
            "db status cannot reopen a quarantined generation from an older publication certificate",
            "db status retains certified canonical admission during shadow build handoff",
            "db managed admission recovers legacy terminal source coverage lag",
            "db initial replay repair retains certified canonical admission during shadow reconstruction",
            "db empty managed index does not invent generated coverage recovery debt",
            "db repair preflight retains a canonical generation completed after scheduler selection",
            "db coverage recovery admits a published generation after its admission marker retires",
            "db dense repair working set scales batch to resource budget",
            "db dense counter bootstrap admission respects soft background budget",
            "managed startup catch-up advances counterless incomplete dense repair",
            "provisioned leader admission rejects uncommitted writes under dense repair pressure",
            "api maintenance ",
            "bulk publication revalidates admission before every publish window",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_dense_index_lifecycle_regression_tests = addFilteredTestRunArtifact(b, dense_index_lifecycle_regression_tests);
    const dense_index_repair_job_tests = b.addTest(.{
        .root_module = api_artifact_reprocess_jobs_test_mod,
        .filters = &.{
            "forced index repair job dispatches force only once",
            "index repair job keeps degradation gauges as snapshots across retries",
            "named index repair cancellation remains nonterminal until durable controls finish",
            "named index repair cancellation restarts its durable traversal after job store recovery",
            "durable cancellation scan rotates past a backed off head window",
            "table repair job recovery quarantines corrupt primary without blocking service",
            "active repair job recovery quarantines malformed secondary entries",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_dense_index_repair_job_tests = addFilteredTestRunArtifact(b, dense_index_repair_job_tests);
    const dense_index_repair_status_tests = b.addTest(.{
        .root_module = api_derived_coverage_test_mod,
        .filters = &.{
            "dense native storage status aggregates conservatively and is public",
            "index status exposes compact repair state without internal diagnostics",
            "index status aggregation preserves actionable repair diagnostics for the requested incarnation",
            "actionable repair remains visible while retained generation stays queryable",
            "serviceable full text replacement remains queryable while rebuilding",
            "serviceable repair preserves sibling shard dense catch-up",
            "serviceable repair cannot mask sibling shard load failure",
            "index encoders preserve sibling replay debt during serviceable repair",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_dense_index_repair_status_tests = addFilteredTestRunArtifact(b, dense_index_repair_status_tests);
    b.step("antfly-posting-frontier-test", "Test publication status and shard coverage").dependOn(&run_dense_index_repair_status_tests.step);
    // These queue/admission selections are already compiled by the Data
    // consumer suite. Reuse that object and linked executable.
    const run_dense_index_repair_runtime_tests = b.addRunArtifact(data_tests_addTests_result.consumer.executable);
    addRuntimeTestFilters(b, run_dense_index_repair_runtime_tests, selectTestFilters(b, &.{
        "data runtime repair debt hook targets the affected group queue",
        "data runtime repair failures preserve durable backoff and increase retry delay",
        "index repair fallback backoff never blocks an exact durable wake",
    }));
    const dense_index_lifecycle_regression_step = b.step(
        "dense-index-lifecycle-regression-test",
        "Run focused durable dense-index repair and admission regressions",
    );
    dense_index_lifecycle_regression_step.dependOn(&run_dense_index_lifecycle_regression_tests.step);
    dense_index_lifecycle_regression_step.dependOn(&run_dense_index_repair_job_tests.step);
    dense_index_lifecycle_regression_step.dependOn(&run_dense_index_repair_status_tests.step);
    dense_index_lifecycle_regression_step.dependOn(&run_dense_index_repair_runtime_tests.step);

    const rabitq_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"frozen passage RaBitQ rebuild compares scoped top 100"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, rabitq_tests, "install-passage-rabitq-bench", "Build the scoped HBC precision comparison", "passage-rabitq-bench");
    const memory_cycle_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"fixed-size post-ingest memory cycles"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, memory_cycle_tests, "install-memory-cycle-bench", "Install the fixed-cardinality database retention benchmark", "memory-cycle-bench");
    b.step("antfly-memory-cycle-test", "Check allocation and generation lifetimes through repeated updates")
        .dependOn(&addFilteredTestRunArtifact(b, memory_cycle_tests).step);
    const passage_page_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "native dense constraints", "cold reverse ordinal misses", "db dense filter hydration only looks up required hit ordinals", "sorted local passage probes reuse a compressed block within the batch", "flat routed search leaves the unrelated upper tree cold", "filtered passage page projects top 100", "cold numeric range proof contention", "typed doc values coverage admission honors cancellation deadline and contention", "typed doc values coverage retries a failed", "eight cold proof readers", "contended immutable proof" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, passage_page_tests, "install-filtered-passage-bench", "Install the filtered passage query reproducer", "filtered-passage-bench");
    b.step("antfly-filtered-passage-test", "Measure eight filtered dense page queries against a reopened database")
        .dependOn(&addFilteredTestRunArtifact(b, passage_page_tests).step);
    const passage_replacement_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "document write progresses while vector writer waits for WAL capacity", "passage replay inventory", "passage replacement times final acknowledgement", "passage replacement distinguishes", "dense metadata prefetch includes legacy ordinal", "split matrix payload proof", "replay matrix reads exact native base", "production external scorers use bounded cache-first artifact batches", "native member bindings preserve updates deletes old readers and restart", "persisted merge bounds fan-in across split streams", "lsm scheduled shutdown retains published runs", "native suffix checkpoint preserves pinned readers", "shutdown cancels an optional posting checkpoint", "mapped text CRC", "cold mapped vector blocks validate every shard before admission", "cold reconstructed files", "native posting initial acceleration", "posting locality", "immutable posting delta embeds exact centroid replacements", "cold mapped vector blocks retain digest metadata", "source vector payloads published readers and WAL suffix progress with streaming payload sharing" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, passage_replacement_tests, "install-passage-replacement-bench", "Install the standalone dense catch-up benchmark", "passage-replacement-bench");
    const insert_route_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "coalesced batch insert keeps routed child nodes", "coalesced batch insert routes writes with quantized child scores" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, insert_route_tests, "install-hbc-insert-route-bench", "Install the replacement batch routing benchmark", "hbc-insert-route-bench");
    b.step("antfly-hbc-insert-route-test", "Check exact and quantized replacement batch routing")
        .dependOn(&addFilteredTestRunArtifact(b, insert_route_tests).step);
    const split_matrix_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"five qualification-sized leaf splits"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, split_matrix_tests, "install-split-matrix-bench", "Install just the replacement split matrix benchmark", "split-matrix-bench");
    b.step("antfly-split-matrix-test", "Exercise external vector loads for five replacement leaf splits")
        .dependOn(&addFilteredTestRunArtifact(b, split_matrix_tests).step);
    const segmented_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"segmented HBC compares independent"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-segmented-hbc-test", "Measure incremental, bulk and independent HBC builds and verify recall after reopen")
        .dependOn(&addFilteredTestRunArtifact(b, segmented_tests).step);
    const checkpoint_layout_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "native suffix checkpoint preserves pinned", "completed native publication defers to capture", "native posting initial acceleration is distinct", "append snapshot", "db guarded search traces", "primary scan skips external", "db scan includes embedding artifacts", "storage.posting ambiguous WAL seal", "storage.posting sealed", "storage.posting checkpoint retains newer sealed", "segmented HBC compares checkpoint layouts", "dense record boundaries preserve", "io threaded dense replay slices", "coalesced replay byte and time quanta", "native flat admission sums authenticated selected leaf costs", "query snapshot retains ANN membership", "dense search bandwidth", "scan rotation yields", "progressive scan growth", "checkpoint patch window", "independent maintenance short write slice", "independent maintenance compares full delta", "posting capacity rejection preserves exact", "posting WAL capacity recovery checkpoints", "posting WAL pre-write descriptor pressure", "independent maintenance lifecycle gate", "native posting row debt is revision scoped", "native posting row capture packs", "native posting row integration survives", "hbc local cache", "hbc cache reports", "hbc cache shrinks", "hbc resource manager reattachment", "spooled bulk local cache clocks" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, checkpoint_layout_tests, "install-checkpoint-layout-bench", "Install the checkpoint layout and lifecycle fixture for isolated device tests", "checkpoint-layout-bench");
    b.step("antfly-checkpoint-layout-test", "Compare full, delta and native row checkpoints at equal boundaries")
        .dependOn(&addFilteredTestRunArtifact(b, checkpoint_layout_tests).step);
    // Keep the ordinal lookup loop independent of ANN construction and
    // checkpoint scenario instantiation in the larger cold-split suite.
    const ordinal_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "dense bulk-ingest populates primary ordinal", "ordinal map budget keeps snapshot windows", "projection page cache ordinal prefix", "public HBC timings", "ordinal transition recall" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, ordinal_tests, "install-ordinal-lookup-bench", "Install the pinned ordinal lookup fixture", "ordinal-lookup-bench");
    b.step("antfly-ordinal-lookup-test", "Check pinned ordinal lookups and conversion to public query profiles")
        .dependOn(&addFilteredTestRunArtifact(b, ordinal_tests).step);
    const cold_split_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "lifetime scratch", "lifetime pressure", "post-ingest trim makes bounded progress", "linked owner allocation probe", "linked owner page sample", "checkpoint patch window posting memory", "ordinal map budget", "hbc retains a bounded pool", "HBC posting headroom", "HBC ordinal plane filters", "io threaded dense replay slices", "io threaded dense completion yields", "io threaded dense apply", "background posting checkpoint preserves concurrent same-sequence WAL tail", "db hybrid search does not hard-filter", "storage io reservations", "filtered catalog succession", "text merge resource pressure defers background merges", "completed native publication defers", "checkpoint publication during capture", "native suffix checkpoint preserves pinned readers", "native flat admission sums authenticated selected leaf costs", "progressive scan growth", "scan rotation yields", "dense search route", "native exact lookup costs", "hbc route observation counts", "hbc defaults to four bits and reopens one-bit indexes", "hbc search charges estimated quantized scan bytes", "resolveSearchEffort maps effort to leaf-aware HBC width", "checkpoint patch base pins only immutable values", "quantized patches resolve their logical base", "native posting row integration survives mutation checkpoint and reopen", "native posting row debt is revision scoped", "streaming split vector workspace", "replay matrix reads exact native base", "dense split matrix reads inline primary", "dense vector block physical order", "native vector block readiness", "independent maintenance", "cold dense ordinal fills", "dense bulk-ingest populates primary ordinal", "dense mapping commit failure rolls back", "resident writer resumes derived embeddings", "document write progresses while vector writer waits for WAL capacity", "owner schema reconciliation yields group admission", "prepared owner schema permits a durable vector write", "dense replacement publishes a vector acknowledged", "native member bindings preserve updates deletes old readers and restart", "detached posting metadata batch survives mutations tombstones and index destruction", "hbc external rerank completes saved locations before metadata fallback", "cold exact advice merges adjacent pages", "adaptive reads detect cold pages", "read dispatch profiling preserves request ownership", "bounded read workers process every request once", "adaptive read cost and available work", "cold algebraic schema reconciliation shares unchanged catalog", "idle graph directory discovery", "query snapshot retains ANN membership", "dense scoped snapshot keeps two tenant rankings", "DB query snapshot activates for public single-dense", "query snapshot eligibility declines residual", "idle artifact metadata maintenance admits new readers", "dense search bandwidth admission is FIFO and work weighted", "db apply fences wait through their borrowed runtime", "idle sparse compaction leaves shared admission", "sparse compaction discovery requires a full cohort", "posting WAL restart replays repeated base and quantized patches", "partitioned posting WAL recovery", "immutable posting delta embeds exact centroid replacements", "cold mapped vector blocks retain digest metadata", "native posting initial acceleration is distinct" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, cold_split_tests, "install-cold-split-tests", "Install dense maintenance and snapshot tests for a matched host", "cold-split-tests");
    b.step("antfly-cold-split-test", "Check dense maintenance reads and replay generation fences")
        .dependOn(&addFilteredTestRunArtifact(b, cold_split_tests).step);
    const dense_inline_coverage_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "db inline dense generation remains rebuilding until outcomes cover the live corpus", "applied sequence coalescer", "db dense artifact repair retains one source cut", "db vector indexes combine direct document and chunk-backed artifact sources", "dense repair read retains source cut", "dense repair primary matrix", "dense repair native WAL", "replay matrix reads exact native base", "db field vector repair", "db restart automatically resumes pinned explicit dense generation rebuild", "native rerank", "native read scratch pool", "native residual scratch", "dense vector load session caches decoded" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const dense_inline_coverage_run = addFilteredTestRunArtifact(b, dense_inline_coverage_tests);
    dense_inline_coverage_run.addArg("--require-no-skips");
    b.step("dense-inline-coverage-test", "Verify inline dense lifecycle completion preserves complete source coverage")
        .dependOn(&dense_inline_coverage_run.step);

    const vopr_contract_test_mod = b.createModule(.{
        .root_source_file = b.path("lib/vopr/src/root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    const vopr_contract_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = vopr_contract_test_mod });
    const run_vopr_contract_tests = b.addRunArtifact(vopr_contract_tests);
    const vopr_engine_test_step = b.step("vopr-engine-test", "Run the standalone VOPR engine and replay tests");
    vopr_engine_test_step.dependOn(&run_vopr_contract_tests.step);
    const vopr_contract_test_step = b.step("vopr-contract-test", "Run deterministic VOPR contract and replay-equivalence tests");
    vopr_contract_test_step.dependOn(&run_vopr_contract_tests.step);

    const vopr_benchmark_mod = b.createModule(.{
        .root_source_file = b.path("lib/vopr/src/benchmark_main.zig"),
        .target = target,
        .optimize = .safe,
    });
    vopr_benchmark_mod.addImport("vopr", b.dependency("vopr", .{ .target = target, .optimize = .safe }).module("vopr"));
    const vopr_benchmark = b.addExecutable(.{ .name = "vopr-benchmark", .root_module = vopr_benchmark_mod });
    const vopr_benchmark_step = b.step("vopr-benchmark", "Run deterministic VOPR search-efficiency benchmarks");
    vopr_benchmark_step.dependOn(&b.addRunArtifact(vopr_benchmark).step);

    const vopr_cli_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/vopr/cli.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    vopr_cli_mod.addImport("antfly", antfly_test_mod);
    vopr_cli_mod.addImport("vopr", vopr_mod);
    vopr_cli_mod.link_libc = true;
    // The CLI also owns physical storage scenarios. Link the public driver
    // as a consumer just like the direct production-cluster regression.
    const hosted_data = @import("linked_tests.zig").addObject(b, .{
        .name = "vopr-hosted-data",
        .root_module = production_cluster_mod,
        .test_runner = .{ .path = b.path("pkg/antfly/src/vopr/hosted_data_runner.zig"), .mode = .simple },
        .filters = &.{"VOPR hosted data adapter only"},
        .max_rss = production_vopr_compile_max_rss,
    }, vopr_cli_mod);
    vopr_cli_mod.addObject(hosted_data);
    // Antfly's VOPR scenarios deliberately use std.testing facilities.
    // A custom runner makes the test artifact behave as a normal command-line
    // program while retaining the harness-only compilation contract.
    const vopr_cli = b.addTest(.{
        .name = "vopr",
        .root_module = vopr_cli_mod,
        // The custom runner dispatches only this entrypoint. Do not compile
        // and optimize the imported unit-test inventory into the campaign
        // executable; scenario code remains reachable from the CLI itself.
        .filters = &.{"VOPR command entrypoint"},
        // The campaign still links the production storage/runtime graph.
        // Reserve its measured ReleaseSafe compile peak (about 18 GB) so the
        // bounded runner does not schedule another large compile alongside it.
        .max_rss = 20 * 1024 * 1024 * 1024,
        .test_runner = .{
            .path = b.path("pkg/antfly/src/vopr/cli_runner.zig"),
            .mode = .simple,
        },
    });
    const vopr_cli_meta_tests = b.addTest(.{
        .root_module = vopr_cli_mod,
        .filters = &.{"Antfly injected bug is discovered replayed reduced and promoted"},
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 16 else 7) * 1024 * 1024 * 1024,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_vopr_cli_meta_tests = b.addRunArtifact(vopr_cli_meta_tests);
    const vopr_meta_test_step = b.step("vopr-meta-test", "Prove Antfly VOPR discovery, replay, reduction, and promotion end to end");
    vopr_meta_test_step.dependOn(&run_vopr_cli_meta_tests.step);
    const vopr_cli_registry_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = vopr_cli_mod,
        .filters = &.{"VOPR scenario registry"},
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 16 else 7) * 1024 * 1024 * 1024,
    });
    const run_vopr_cli_registry_tests = b.addRunArtifact(vopr_cli_registry_tests);
    const vopr_registry_test_step = b.step("vopr-registry-test", "Record and exact-replay every context-free VOPR scenario through the CLI registry");
    vopr_registry_test_step.dependOn(&run_vopr_cli_registry_tests.step);

    const abort_regression_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"distributed txn"},
    });
    const abort_regression_step = b.step("antfly-transaction-abort-test", "Run transaction coordinator and bounded abort regressions");
    abort_regression_step.dependOn(&b.addRunArtifact(abort_regression_tests).step);

    const transaction_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"transaction VOPR exactly replays and emits a formal sidecar"},
    });
    const run_transaction_vopr_tests = b.addRunArtifact(transaction_vopr_tests);
    const transaction_vopr_test_step = b.step("transaction-vopr-test", "Run deterministic transaction VOPR and formal trace export tests");
    transaction_vopr_test_step.dependOn(&run_transaction_vopr_tests.step);

    const replicated_vopr = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/replicated_vopr_test_root.zig"),
        .target = target,
        .optimize = optimize,
        .strip = options.strip,
    });
    test_imports.configure(b, replicated_vopr, true);
    replicated_vopr.addOptions("consensus_vopr_options", options.consensus_vopr_options);
    const replicated_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = replicated_vopr,
        .filters = &.{
            "paired cluster VOPR",
            "distributed transaction lifecycle VOPR records and exact replays",
            "replayable Antfly VOPR sources pass the fail-closed determinism audit",
            "determinism manifest covers every exported Antfly VOPR source",
        },
    });
    const run_replicated_vopr_tests = b.addRunArtifact(replicated_vopr_tests);
    run_replicated_vopr_tests.addArg("--require-no-skips");
    const replicated_vopr_step = b.step("replicated-cluster-vopr-test", "Replay the same distributed campaigns through Raft and QuePaxa");
    replicated_vopr_step.dependOn(&run_replicated_vopr_tests.step);

    const distributed_transaction_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"distributed transaction lifecycle VOPR records and exact replays"},
    });
    const run_distributed_transaction_vopr_tests = b.addRunArtifact(distributed_transaction_vopr_tests);
    const distributed_transaction_vopr_test_step = b.step("distributed-transaction-vopr-test", "Run distributed transaction lifecycle VOPR campaigns");
    distributed_transaction_vopr_test_step.dependOn(&run_distributed_transaction_vopr_tests.step);
    distributed_transaction_vopr_test_step.dependOn(replicated_vopr_step);
    distributed_transaction_vopr_test_step.dependOn(&run_transaction_vopr_tests.step);
    distributed_transaction_vopr_test_step.dependOn(&run_lib_db_txn_tests.step);
    distributed_transaction_vopr_test_step.dependOn(&run_api_transactions_docid_tests.step);

    const data_plane_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"data plane microstep VOPR records and exact replays"},
    });
    const run_data_plane_vopr_tests = b.addRunArtifact(data_plane_vopr_tests);
    const data_plane_vopr_test_step = b.step("data-plane-vopr-test", "Run data-plane routing, persistence, apply, split, and read VOPR campaigns");
    data_plane_vopr_test_step.dependOn(&run_data_plane_vopr_tests.step);
    data_plane_vopr_test_step.dependOn(replicated_vopr_step);
    data_plane_vopr_test_step.dependOn(&run_lib_metadata_vopr_data_tests.step);
    data_plane_vopr_test_step.dependOn(&run_lib_raft_vopr_tests.step);

    const request_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"request lifecycle adapter records stable VoprIo safepoints"},
    });
    const run_request_lifecycle_vopr_tests = b.addRunArtifact(request_lifecycle_vopr_tests);
    const request_lifecycle_vopr_test_step = b.step(
        "request-lifecycle-vopr-test",
        "Run production request lifecycle suspension points on VoprIo",
    );
    request_lifecycle_vopr_test_step.dependOn(&run_request_lifecycle_vopr_tests.step);
    request_lifecycle_vopr_test_step.dependOn(&run_api_http_runtime_tests.step);
    data_plane_vopr_test_step.dependOn(&run_request_lifecycle_vopr_tests.step);

    const replication_backfill_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{
            "replication lifecycle adapter records stable VoprIo safepoints",
            "replication backfill service rates compose and heal across production snapshot and stream",
            "replication backfill VOPR exact replays every production recovery mode",
        },
    });
    const run_replication_backfill_vopr_tests = b.addRunArtifact(replication_backfill_vopr_tests);
    const replication_backfill_vopr_test_step = b.step(
        "replication-backfill-vopr-test",
        "Run production replication lifecycle suspension points and VOPR campaigns",
    );
    replication_backfill_vopr_test_step.dependOn(&run_replication_backfill_vopr_tests.step);

    const supervision_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"standalone serverless supervision VOPR exact replays lifecycle failures"},
    });
    const run_supervision_vopr_tests = b.addRunArtifact(supervision_vopr_tests);
    const supervision_vopr_test_step = b.step(
        "supervision-vopr-test",
        "Run standalone and serverless startup, failure, shutdown, deadline, and restart campaigns",
    );
    supervision_vopr_test_step.dependOn(&run_supervision_vopr_tests.step);

    const auth_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"user auth lifecycle VOPR exact replays rotate revoke reload and crash recovery"},
    });
    const run_auth_lifecycle_vopr_tests = b.addRunArtifact(auth_lifecycle_vopr_tests);
    const auth_lifecycle_vopr_test_step = b.step(
        "auth-lifecycle-vopr-test",
        "Run password, API-key, permission, row-filter, seed, revoke, reload, and crash campaigns",
    );
    auth_lifecycle_vopr_test_step.dependOn(&run_auth_lifecycle_vopr_tests.step);

    const data_server_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .max_rss = production_vopr_compile_max_rss,
        .filters = &.{
            "production DataServer public HTTP",
            "production HTTP lifecycle runs chunked keep-alive pipeline and stream on VoprIo",
            "DataServer VOPR background owner executes and cancels maintenance on VoprIo",
            "production DataServer replicated merge actions run on VoprIo",
        },
    });
    const run_data_server_vopr_tests = b.addRunArtifact(data_server_vopr_tests);
    const data_server_transition_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{
            "three production DataServers compose replicated merge and split across public writes failover and restart on VoprIo",
            "inline replicated split action failure releases its transition lane exactly once",
        },
    });
    const run_data_server_transition_vopr_tests = b.addRunArtifact(data_server_transition_vopr_tests);
    const data_server_transition_vopr_test_step = b.step(
        "data-server-transition-vopr-test",
        "Run the isolated three-owner replicated merge/split VOPR history",
    );
    data_server_transition_vopr_test_step.dependOn(&run_data_server_transition_vopr_tests.step);
    const data_server_vopr_test_step = b.step(
        "data-server-vopr-test",
        "Run production DataServer HTTP, ownership, and replicated merge/split actions on VoprIo",
    );
    data_server_vopr_test_step.dependOn(&run_data_server_vopr_tests.step);
    data_server_vopr_test_step.dependOn(&run_data_runtime_vopr_tests.step);
    data_server_vopr_test_step.dependOn(&run_data_server_transition_vopr_tests.step);
    data_server_vopr_test_step.dependOn(&run_request_lifecycle_vopr_tests.step);
    data_plane_vopr_test_step.dependOn(&run_data_server_vopr_tests.step);
    data_plane_vopr_test_step.dependOn(&run_data_runtime_vopr_tests.step);

    const serverless_object_store_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"serverless object store VOPR"},
    });
    const run_serverless_object_store_vopr_tests = b.addRunArtifact(serverless_object_store_vopr_tests);
    const serverless_object_store_vopr_test_step = b.step(
        "serverless-object-store-vopr-test",
        "Run real serverless object-store protocols with deterministic faults",
    );
    serverless_object_store_vopr_test_step.dependOn(&run_serverless_object_store_vopr_tests.step);

    const serverless_workflow_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{
            "serverless workflow service rates compose and heal across publish and compaction",
            "complete serverless workflow VOPR exact replays",
        },
    });
    const run_serverless_workflow_vopr_tests = b.addRunArtifact(serverless_workflow_vopr_tests);
    const serverless_workflow_vopr_test_step = b.step(
        "serverless-workflow-vopr-test",
        "Run claim, build, compaction, publication, visibility, and recovery histories",
    );
    serverless_workflow_vopr_test_step.dependOn(&run_serverless_workflow_vopr_tests.step);

    const db_index_race_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"DB index request races VOPR exact replays"},
        // The mounted DB race root reached 11,663,261,696 bytes on Darwin
        // Debug with the live resolver replays. Schedule it as a production
        // VOPR compile so it does not inherit the smaller generic test claim.
        .max_rss = production_vopr_compile_max_rss,
    });
    const run_db_index_race_vopr_tests = b.addRunArtifact(db_index_race_vopr_tests);
    const db_index_race_vopr_test_step = b.step(
        "db-index-race-vopr-test",
        "Run DB/index delete, materialization, capture, admission, cancellation, and shutdown races",
    );
    db_index_race_vopr_test_step.dependOn(&run_db_index_race_vopr_tests.step);

    const admission_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{
            "resource admission VOPR",
            "cross-service resource pressure VOPR",
        },
    });
    const run_admission_vopr_tests = b.addRunArtifact(admission_vopr_tests);
    const admission_vopr_test_step = b.step(
        "admission-vopr-test",
        "Run shared production resource admission, quota, cancellation, and recovery under deterministic VOPR contention",
    );
    admission_vopr_test_step.dependOn(&run_admission_vopr_tests.step);

    const provider_boundary_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"provider boundary VOPR exact replays"},
    });
    const run_provider_boundary_vopr_tests = b.addRunArtifact(provider_boundary_vopr_tests);
    const provider_boundary_vopr_test_step = b.step(
        "provider-boundary-vopr-test",
        "Run inference and PostgreSQL response-boundary fault campaigns",
    );
    provider_boundary_vopr_test_step.dependOn(&run_provider_boundary_vopr_tests.step);

    const composed_query_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"composed query lifecycle VOPR exact replays"},
    });
    const run_composed_query_vopr_tests = b.addRunArtifact(composed_query_vopr_tests);
    const composed_query_vopr_test_step = b.step(
        "composed-query-vopr-test",
        "Run vector, text, graph, and global-query assembly fault campaigns",
    );
    composed_query_vopr_test_step.dependOn(&run_composed_query_vopr_tests.step);

    const query_embedding_cache_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"query embedding cache VOPR exact replays"},
    });
    const run_query_embedding_cache_vopr_tests = b.addRunArtifact(query_embedding_cache_vopr_tests);
    const query_embedding_cache_vopr_test_step = b.step(
        "query-embedding-cache-vopr-test",
        "Run query embedding coalescing, cancellation, timeout, admission, TTL, LRU, pin, and service-rate races on VoprIo",
    );
    query_embedding_cache_vopr_test_step.dependOn(&run_query_embedding_cache_vopr_tests.step);

    // Every filtered full-cluster gate analyzes the same production-heavy
    // root, so use the shared reservation rather than per-mode estimates.
    const full_cluster_vopr_max_rss = production_vopr_compile_max_rss;
    const transaction_runtime_filters: []const []const u8 = &.{
        "raft single-group fast path retains ordinary graph transforms and rejects protected effects",
        "table transaction identities borrow runtime entropy and realtime",
        "table transaction recovery preserves fresh transactions on the runtime clock",
        "shared stateless batch retries borrow IO and preserve unknown outcomes",
        "provisioned stateless batch retries definite aborts to the production bound",
    };
    const transaction_runtime_regressions = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = compileFiltersWithAnchors(b, &.{"api module compiles"}, transaction_runtime_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("transaction-runtime-regression-test", "Check transaction identity, recovery clocks, and safe stateless retries").dependOn(&addCuratedTestRunArtifact(b, transaction_runtime_regressions, transaction_runtime_filters).step);
    const vopr_runtime_regression_tests = b.addTest(.{
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{
            "metadata VOPR split runtime preserves source identity namespace",
            "metadata VOPR source seeding preserves arbitrary keys and open range bounds",
            "public api linearizable read driver ignores a delayed earlier generation",
            "table transaction identities borrow runtime entropy and realtime",
            "table transaction recovery preserves fresh transactions on the runtime clock",
            "transaction attempt budgets follow the borrowed transport clock",
            "pre-decision context deadline has typed admission provenance",
            "internal transaction ingress establishes and validates pre-decision deadline",
            "table reads translate request deadlines into the routing clock",
            "catalog route fence dispatch is strict and fail closed",
            "metadata raft apply store catalog projection uses storage snapshot independently from apply mutex",
            "db modeled index repair adopts replacements with the serving allocator",
            "db implicit batch timestamps use the borrowed runtime clock",
            "db replay truncation waits for repair pins through borrowed VoprIo",
            "db apply fences wait through their borrowed runtime",
            "apply rw lock VOPR",
            "storage.db snapshot admission",
            "async dense catch-up token",
            "graph workers report retired ranges as topology unavailability",
            "full cluster production data plane VOPR bounded cutoff exact replay",
            "full cluster VOPR initializes teardown ownership on reused memory",
            "full cluster VOPR bounded startup cleanup exact replay",
            "full cluster VOPR exact replays the composed deployment and recovery",
            "full cluster VOPR exact replays resource pressure recovery",
            "shared stateless batch retries borrow IO and preserve unknown outcomes",
            "provisioned stateless batch retries definite aborts to the production bound",
        },
        .max_rss = full_cluster_vopr_max_rss,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_vopr_runtime_regressions = b.addRunArtifact(vopr_runtime_regression_tests);
    run_vopr_runtime_regressions.addPassthruArgs();
    const runtime_regressions = b.step("vopr-runtime-regression-test", "Run VOPR runtime ownership, clock, snapshot, and replay regressions");
    runtime_regressions.dependOn(&run_lib_metadata_vopr_data_tests.step);
    runtime_regressions.dependOn(&run_vopr_runtime_regressions.step);

    const standby_production_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{"production standby owners"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_standby_production_vopr_tests = b.addRunArtifact(standby_production_vopr_tests);
    b.step("standby-production-vopr-test", "Exercise production standby public writes, standby reads, and promotion on VoprIo").dependOn(&run_standby_production_vopr_tests.step);

    const standby_scaling_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{"production standby scaling VOPR exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_standby_scaling_vopr_tests = b.addRunArtifact(standby_scaling_vopr_tests);
    run_standby_scaling_vopr_tests.step.dependOn(&run_standby_production_vopr_tests.step);
    b.step("standby-scaling-vopr-test", "Replay production standby promotion with automatic split/merge and replica scale-out/drain").dependOn(&run_standby_scaling_vopr_tests.step);

    const full_cluster_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{
            "full cluster VOPR exact replays",
            "full cluster graph inflight restart cutoff drains parked hooks",
            "failed node replacement leaves a drainable empty slot",
            "metadata wrapper rejects empty node startup and restores external ownership after retry",
            "full cluster VOPR initializes teardown ownership on reused memory",
            "full cluster VOPR bounded startup cleanup exact replay",
        },
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_full_cluster_vopr_tests = b.addRunArtifact(full_cluster_vopr_tests);
    const full_cluster_vopr_test_step = b.step(
        "full-cluster-vopr-test",
        "Run one shared-scheduler metadata, data, serverless, HTTP, and client deployment history",
    );
    full_cluster_vopr_test_step.dependOn(&run_full_cluster_vopr_tests.step);
    full_cluster_vopr_test_step.dependOn(replicated_vopr_step);

    const full_cluster_graph_replay_soak_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{"full cluster VOPR graph inflight restart repeated exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    b.step("full-cluster-graph-replay-soak-test", "Repeat the graph restart recorded history and exact replay")
        .dependOn(&b.addRunArtifact(full_cluster_graph_replay_soak_tests).step);
    const full_cluster_graph_cutoff_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{"full cluster graph inflight restart cutoff drains parked hooks"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    b.step("full-cluster-graph-cutoff-test", "Verify graph restart hooks drain at a bounded replay cutoff")
        .dependOn(&b.addRunArtifact(full_cluster_graph_cutoff_tests).step);
    const full_cluster_node_replacement_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{
            "failed node replacement leaves a drainable empty slot",
            "metadata wrapper rejects empty node startup and restores external ownership after retry",
        },
        .max_rss = full_cluster_vopr_max_rss,
    });
    b.step("full-cluster-node-replacement-test", "Verify failed metadata replacement leaves a safe empty slot")
        .dependOn(&b.addRunArtifact(full_cluster_node_replacement_tests).step);

    const extension_lifecycle_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{ "extension lifecycle", "wasmtime v45" },
        .max_rss = full_cluster_vopr_max_rss,
    });
    b.step("extension-lifecycle-test", "Test extension catalog identity, lifecycle, and Wasmtime ABI contracts")
        .dependOn(&b.addRunArtifact(extension_lifecycle_tests).step);

    const resource_pressure_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = full_cluster_vopr_consumer_mod,
        .filters = &.{"full cluster VOPR exact replays resource pressure recovery"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    b.step("full-cluster-resource-pressure-vopr-test", "Replay public admission denial and recovery under node memory pressure")
        .dependOn(&b.addRunArtifact(resource_pressure_vopr_tests).step);

    const production_cluster_service_rate_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production service rates compose heal and exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_service_rate_vopr_tests = b.addRunArtifact(production_cluster_service_rate_vopr_tests);
    const production_cluster_service_rate_vopr_test_step = b.step(
        "production-cluster-service-rate-vopr-test",
        "Run composed DataServer, graph, and serverless reversible service-rate history",
    );
    production_cluster_service_rate_vopr_test_step.dependOn(&run_production_cluster_service_rate_vopr_tests.step);

    const production_cluster_query_cache_service_rate_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production query embedding cache deadline owner restart and exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_query_cache_service_rate_vopr_tests = b.addRunArtifact(production_cluster_query_cache_service_rate_vopr_tests);
    const production_cluster_query_cache_service_rate_vopr_test_step = b.step(
        "production-cluster-query-cache-deadline-restart-vopr-test",
        "Run the production ApiHttpServer cache through slowdown, deadline, DataServer restart, recomputation, and durable recovery",
    );
    production_cluster_query_cache_service_rate_vopr_test_step.dependOn(&run_production_cluster_query_cache_service_rate_vopr_tests.step);

    const production_cluster_serverless_fencing_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production generation progress conflict exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_serverless_fencing_vopr_tests = b.addRunArtifact(production_cluster_serverless_fencing_vopr_tests);
    const production_cluster_serverless_fencing_vopr_test_step = b.step(
        "production-cluster-serverless-fencing-vopr-test",
        "Run a stale enrichment generation and losing publication CAS beside live production metadata, DataServers, and public clients",
    );
    production_cluster_serverless_fencing_vopr_test_step.dependOn(&run_production_cluster_serverless_fencing_vopr_tests.step);

    const production_cluster_authenticated_tenant_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production authenticated tenant isolation exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_authenticated_tenant_vopr_tests = b.addRunArtifact(production_cluster_authenticated_tenant_vopr_tests);
    const production_cluster_authenticated_tenant_vopr_test_step = b.step(
        "production-cluster-authenticated-tenant-vopr-test",
        "Run two table-scoped identities through concurrent public writes, reads, bidirectional denials, and exact replay",
    );
    production_cluster_authenticated_tenant_vopr_test_step.dependOn(&run_production_cluster_authenticated_tenant_vopr_tests.step);

    const production_cluster_disk_capacity_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production disk capacity pressure exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_disk_capacity_vopr_tests = b.addRunArtifact(production_cluster_disk_capacity_vopr_tests);
    const production_cluster_disk_capacity_vopr_test_step = b.step(
        "production-cluster-disk-capacity-vopr-test",
        "Run a live DataServer capacity source through persistent-cache denial, healing, retry, and public-read continuity",
    );
    production_cluster_disk_capacity_vopr_test_step.dependOn(&run_production_cluster_disk_capacity_vopr_tests.step);

    const production_cluster_managed_index_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production managed index publication bounded lifecycle exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_managed_index_vopr_tests = b.addRunArtifact(production_cluster_managed_index_vopr_tests);
    const production_cluster_managed_index_vopr_test_step = b.step(
        "production-cluster-managed-index-vopr-test",
        "Run public managed-index pending readiness through DataServer reconstruction, durable repair, and all-node semantic recovery",
    );
    production_cluster_managed_index_vopr_test_step.dependOn(&run_production_cluster_managed_index_vopr_tests.step);

    const production_cluster_replication_backfill_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication backfill crosses public data raft and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_backfill_vopr_tests = b.addRunArtifact(production_cluster_replication_backfill_vopr_tests);
    const production_cluster_replication_backfill_vopr_test_step = b.step(
        "production-cluster-replication-backfill-vopr-test",
        "Run production snapshot and CDC batches through public HTTP, DataServer Raft, shared slowdown, and exact replay",
    );
    production_cluster_replication_backfill_vopr_test_step.dependOn(&run_production_cluster_replication_backfill_vopr_tests.step);

    const production_cluster_replication_schema_change_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication schema change resumes through public data raft and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_schema_change_vopr_tests = b.addRunArtifact(production_cluster_replication_schema_change_vopr_tests);
    const production_cluster_replication_schema_change_vopr_test_step = b.step(
        "production-cluster-replication-schema-change-vopr-test",
        "Run interrupted schema-change backfill, durable resume, public DataServer Raft visibility, and exact replay",
    );
    production_cluster_replication_schema_change_vopr_test_step.dependOn(&run_production_cluster_replication_schema_change_vopr_tests.step);

    const production_cluster_replication_owner_restart_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication target owner restarts resumes and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_owner_restart_vopr_tests = b.addRunArtifact(production_cluster_replication_owner_restart_vopr_tests);
    const production_cluster_replication_owner_restart_vopr_test_step = b.step(
        "production-cluster-replication-owner-restart-vopr-test",
        "Run replication through a stopped/reconstructed production DataServer owner and exact replay",
    );
    production_cluster_replication_owner_restart_vopr_test_step.dependOn(&run_production_cluster_replication_owner_restart_vopr_tests.step);

    const production_cluster_replication_source_crash_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication source session crashes resumes and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_source_crash_vopr_tests = b.addRunArtifact(production_cluster_replication_source_crash_vopr_tests);
    const production_cluster_replication_source_crash_vopr_test_step = b.step(
        "production-cluster-replication-source-crash-vopr-test",
        "Run replication through a failed/replaced source session and exact replay",
    );
    production_cluster_replication_source_crash_vopr_test_step.dependOn(&run_production_cluster_replication_source_crash_vopr_tests.step);

    const production_cluster_replication_cancellation_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication durable cancellation resumes and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_cancellation_vopr_tests = b.addRunArtifact(production_cluster_replication_cancellation_vopr_tests);
    const production_cluster_replication_cancellation_vopr_test_step = b.step(
        "production-cluster-replication-cancellation-vopr-test",
        "Run replication through durable checkpoint lease cancellation and exact replay",
    );
    production_cluster_replication_cancellation_vopr_test_step.dependOn(&run_production_cluster_replication_cancellation_vopr_tests.step);

    const production_cluster_replication_stale_owner_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication stale owner replays undurable batch and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_stale_owner_vopr_tests = b.addRunArtifact(production_cluster_replication_stale_owner_vopr_tests);
    const production_cluster_replication_stale_owner_vopr_test_step = b.step(
        "production-cluster-replication-stale-owner-vopr-test",
        "Reject a stale replication owner before checkpoint publication, replay idempotently, and exact replay",
    );
    production_cluster_replication_stale_owner_vopr_test_step.dependOn(&run_production_cluster_replication_stale_owner_vopr_tests.step);

    const production_cluster_replication_topology_change_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production replication metadata topology rotates cutover authority and exact replays"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_replication_topology_change_vopr_tests = b.addRunArtifact(production_cluster_replication_topology_change_vopr_tests);
    const production_cluster_replication_topology_change_vopr_test_step = b.step(
        "production-cluster-replication-topology-change-vopr-test",
        "Rotate exact-cutover authority through metadata Raft after a replicated source-catalog change and exact replay",
    );
    production_cluster_replication_topology_change_vopr_test_step.dependOn(&run_production_cluster_replication_topology_change_vopr_tests.step);

    const production_cluster_graph_hydration_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public graph hydration exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_hydration_vopr_tests = b.addRunArtifact(production_cluster_graph_hydration_vopr_tests);
    const production_cluster_graph_hydration_vopr_test_step = b.step(
        "production-cluster-graph-hydration-vopr-test",
        "Run public production-owner graph expansion, document hydration, and exact replay",
    );
    production_cluster_graph_hydration_vopr_test_step.dependOn(&run_production_cluster_graph_hydration_vopr_tests.step);

    const production_cluster_graph_cancellation_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public graph cancellation exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_cancellation_vopr_tests = b.addRunArtifact(production_cluster_graph_cancellation_vopr_tests);
    const production_cluster_graph_cancellation_vopr_test_step = b.step(
        "production-cluster-graph-cancellation-vopr-test",
        "Run public production-owner graph cancellation, recovery, and exact replay",
    );
    production_cluster_graph_cancellation_vopr_test_step.dependOn(&run_production_cluster_graph_cancellation_vopr_tests.step);

    const production_cluster_graph_cancellation_transport_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public graph cancellation under transport fault exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_cancellation_transport_vopr_tests = b.addRunArtifact(production_cluster_graph_cancellation_transport_vopr_tests);
    const production_cluster_graph_cancellation_transport_vopr_test_step = b.step(
        "production-cluster-graph-cancellation-transport-fault-vopr-test",
        "Run public graph cancellation with outstanding hydration under a scoped transport outage",
    );
    production_cluster_graph_cancellation_transport_vopr_test_step.dependOn(&run_production_cluster_graph_cancellation_transport_vopr_tests.step);

    // Both revocation scenarios instantiate the same full cluster. Share
    // one compilation while preserving independently runnable replay steps.
    const graph_revocation = "full cluster production public graph inflight authorization revocation exact replay";
    const global_revocation = "full cluster production public global query inflight authorization revocation exact replay";
    const production_revocation_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{ graph_revocation, global_revocation },
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_inflight_authorization_vopr_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, production_revocation_tests, &.{graph_revocation});
    const production_cluster_graph_inflight_authorization_vopr_test_step = b.step(
        "production-cluster-graph-inflight-authorization-vopr-test",
        "Run in-flight authenticated public cross-table graph revocation, recovery, and exact replay",
    );
    production_cluster_graph_inflight_authorization_vopr_test_step.dependOn(&run_production_cluster_graph_inflight_authorization_vopr_tests.step);

    const production_cluster_graph_stale_snapshot_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public graph stale snapshot retry exhaustion exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_stale_snapshot_vopr_tests = b.addRunArtifact(production_cluster_graph_stale_snapshot_vopr_tests);
    const production_cluster_graph_stale_snapshot_vopr_test_step = b.step(
        "production-cluster-graph-stale-snapshot-vopr-test",
        "Run public graph stale-snapshot retry exhaustion, recovery, and exact replay",
    );
    production_cluster_graph_stale_snapshot_vopr_test_step.dependOn(&run_production_cluster_graph_stale_snapshot_vopr_tests.step);

    const production_cluster_global_query_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public global query exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_global_query_vopr_tests = b.addRunArtifact(production_cluster_global_query_vopr_tests);
    const production_cluster_global_query_vopr_test_step = b.step(
        "production-cluster-global-query-vopr-test",
        "Run ordered, table-isolated public global NDJSON query dispatch through production owners",
    );
    production_cluster_global_query_vopr_test_step.dependOn(&run_production_cluster_global_query_vopr_tests.step);

    const production_cluster_global_query_cancellation_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public global query cancellation exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_global_query_cancellation_vopr_tests = b.addRunArtifact(production_cluster_global_query_cancellation_vopr_tests);
    const production_cluster_global_query_cancellation_vopr_test_step = b.step(
        "production-cluster-global-query-cancellation-vopr-test",
        "Cancel global NDJSON dispatch after its first result and prove no-partial recovery",
    );
    production_cluster_global_query_cancellation_vopr_test_step.dependOn(&run_production_cluster_global_query_cancellation_vopr_tests.step);

    const run_production_cluster_global_query_authorization_vopr_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, production_revocation_tests, &.{global_revocation});
    const production_cluster_global_query_authorization_vopr_test_step = b.step(
        "production-cluster-global-query-authorization-vopr-test",
        "Revoke live authority between global NDJSON results and prove fail-closed recovery",
    );
    production_cluster_global_query_authorization_vopr_test_step.dependOn(&run_production_cluster_global_query_authorization_vopr_tests.step);

    const production_cluster_global_query_transport_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public global query transport failure exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_global_query_transport_vopr_tests = b.addRunArtifact(production_cluster_global_query_transport_vopr_tests);
    const production_cluster_global_query_transport_vopr_test_step = b.step(
        "production-cluster-global-query-transport-vopr-test",
        "Cut the second table's production query link after the first result and prove fail-closed recovery",
    );
    production_cluster_global_query_transport_vopr_test_step.dependOn(&run_production_cluster_global_query_transport_vopr_tests.step);

    const production_cluster_global_query_owner_restart_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production public global query owner restart exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_global_query_owner_restart_vopr_tests = b.addRunArtifact(production_cluster_global_query_owner_restart_vopr_tests);
    const production_cluster_global_query_owner_restart_vopr_test_step = b.step(
        "production-cluster-global-query-owner-restart-vopr-test",
        "Destroy the second table's production owner after the first result and prove reconstruction recovery",
    );
    production_cluster_global_query_owner_restart_vopr_test_step.dependOn(&run_production_cluster_global_query_owner_restart_vopr_tests.step);

    const production_cluster_baseline_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = statement_vopr_runner, .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{
            "ordered merge pages bind bounds",
            "ordered merge refusal must still belong",
            "metadata VOPR statement activation requires the exact stable voter roster",
            "metadata VOPR canceled statement read stops before entering Raft",
            "metadata-only cluster preserves external data placements without shadow replicas",
            "full cluster production data plane baseline exact replay",
        },
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_baseline_vopr_tests = b.addRunArtifact(production_cluster_baseline_vopr_tests);
    b.step("production-cluster-baseline-vopr-test", "Exact-replay the production DataServer baseline").dependOn(&run_production_cluster_baseline_vopr_tests.step);
    const run_public_document_vopr_tests = b.addRunArtifact(public_document_vopr_tests);
    run_public_document_vopr_tests.addPassthruArgs();
    b.step("production-cluster-public-document-vopr-test", "Exercise native distributed CREATE, non-host IO, split and merge recovery on production data servers").dependOn(&run_public_document_vopr_tests.step);

    const production_cluster_bounded_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane VOPR bounded cutoff exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_bounded_vopr_tests = b.addRunArtifact(production_cluster_bounded_vopr_tests);
    // Each production composition may use most of its large RSS allowance.
    // Keep the smoke aggregate deterministic under constrained CI hosts by
    // running the two fresh-world replay processes serially.
    run_production_cluster_bounded_vopr_tests.step.dependOn(&run_production_cluster_baseline_vopr_tests.step);
    const production_cluster_deep_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane VOPR active split exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_deep_vopr_tests = b.addRunArtifact(production_cluster_deep_vopr_tests);
    const production_cluster_graph_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_vopr_tests = b.addRunArtifact(production_cluster_graph_vopr_tests);
    const production_cluster_graph_split_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_vopr_tests = b.addRunArtifact(production_cluster_graph_split_vopr_tests);
    const production_cluster_graph_split_transport_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split transport failure exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_transport_vopr_tests = b.addRunArtifact(production_cluster_graph_split_transport_vopr_tests);
    const production_cluster_graph_split_owner_restart_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split owner restart exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_owner_restart_vopr_tests = b.addRunArtifact(production_cluster_graph_split_owner_restart_vopr_tests);
    const production_cluster_graph_split_partial_write_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split partial write exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_partial_write_vopr_tests = b.addRunArtifact(production_cluster_graph_split_partial_write_vopr_tests);
    const production_cluster_graph_split_resource_pressure_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split resource pressure exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_resource_pressure_vopr_tests = b.addRunArtifact(production_cluster_graph_split_resource_pressure_vopr_tests);
    const production_cluster_join_split_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{
            "full cluster production data plane distributed join active split exact replay",
            "production distributed join oracle accepts broadcast without a shuffle ledger",
        },
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_join_split_vopr_tests = b.addRunArtifact(production_cluster_join_split_vopr_tests);
    const production_cluster_durable_join_takeover_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane durable shuffle join finalizer takeover exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_takeover_vopr_tests = b.addRunArtifact(production_cluster_durable_join_takeover_vopr_tests);
    const production_cluster_durable_join_cancellation_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle join cancellation exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_cancellation_vopr_tests = b.addRunArtifact(production_cluster_durable_join_cancellation_vopr_tests);
    const production_cluster_durable_join_worker_retry_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle partition worker failover exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_worker_retry_vopr_tests = b.addRunArtifact(production_cluster_durable_join_worker_retry_vopr_tests);
    const production_cluster_durable_join_owner_restart_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle partition owner reconstruction exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_owner_restart_vopr_tests = b.addRunArtifact(production_cluster_durable_join_owner_restart_vopr_tests);
    const production_cluster_durable_join_retry_exhaustion_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle overlapping fault retry exhaustion exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_retry_exhaustion_vopr_tests = b.addRunArtifact(production_cluster_durable_join_retry_exhaustion_vopr_tests);
    const production_cluster_durable_join_cancellation_overlap_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle cancellation under overlapping faults exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_cancellation_overlap_vopr_tests = b.addRunArtifact(production_cluster_durable_join_cancellation_overlap_vopr_tests);
    const production_cluster_durable_join_cancellation_owner_restart_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production durable shuffle cancellation with owner reconstruction exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_durable_join_cancellation_owner_restart_vopr_tests = b.addRunArtifact(production_cluster_durable_join_cancellation_owner_restart_vopr_tests);
    const production_cluster_graph_split_overlapping_faults_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split overlapping link resource faults exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_overlapping_faults_vopr_tests = b.addRunArtifact(production_cluster_graph_split_overlapping_faults_vopr_tests);
    const production_cluster_graph_split_socket_pressure_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_cluster_mod,
        .filters = &.{"full cluster production data plane graph active split socket pressure exact replay"},
        .max_rss = full_cluster_vopr_max_rss,
    });
    const run_production_cluster_graph_split_socket_pressure_vopr_tests = b.addRunArtifact(production_cluster_graph_split_socket_pressure_vopr_tests);
    // Stackful VoprIo fibers do not use Zig's persistent std.zig.Server test
    // protocol: after a successful test body the server runner can report a
    // spurious subprocess failure, while the same binary and seed pass in
    // normal test mode. Run these production-sized gates as ordinary
    // exit-code-checked subprocesses. `.inherit` also takes the build graph's
    // global stdio lock, preventing two large fresh-world replays from sharing
    // the host at once.
    inline for (.{
        run_production_cluster_baseline_vopr_tests,
        run_production_cluster_bounded_vopr_tests,
        run_production_cluster_deep_vopr_tests,
        run_production_cluster_graph_vopr_tests,
        run_production_cluster_graph_split_vopr_tests,
        run_production_cluster_graph_split_transport_vopr_tests,
        run_production_cluster_graph_split_owner_restart_vopr_tests,
        run_production_cluster_graph_split_partial_write_vopr_tests,
        run_production_cluster_graph_split_resource_pressure_vopr_tests,
        run_production_cluster_join_split_vopr_tests,
        run_production_cluster_durable_join_takeover_vopr_tests,
        run_production_cluster_durable_join_cancellation_vopr_tests,
        run_production_cluster_durable_join_worker_retry_vopr_tests,
        run_production_cluster_durable_join_owner_restart_vopr_tests,
        run_production_cluster_durable_join_retry_exhaustion_vopr_tests,
        run_production_cluster_durable_join_cancellation_overlap_vopr_tests,
        run_production_cluster_durable_join_cancellation_owner_restart_vopr_tests,
        run_production_cluster_graph_split_overlapping_faults_vopr_tests,
        run_production_cluster_graph_split_socket_pressure_vopr_tests,
        run_production_cluster_service_rate_vopr_tests,
        run_production_cluster_query_cache_service_rate_vopr_tests,
        run_production_cluster_serverless_fencing_vopr_tests,
        run_production_cluster_authenticated_tenant_vopr_tests,
        run_production_cluster_replication_backfill_vopr_tests,
        run_production_cluster_replication_schema_change_vopr_tests,
        run_production_cluster_replication_owner_restart_vopr_tests,
        run_production_cluster_replication_source_crash_vopr_tests,
        run_production_cluster_replication_cancellation_vopr_tests,
        run_production_cluster_replication_stale_owner_vopr_tests,
        run_production_cluster_replication_topology_change_vopr_tests,
        run_production_cluster_graph_hydration_vopr_tests,
        run_production_cluster_graph_cancellation_vopr_tests,
        run_production_cluster_graph_cancellation_transport_vopr_tests,
        run_production_cluster_graph_stale_snapshot_vopr_tests,
        run_production_cluster_global_query_vopr_tests,
        run_production_cluster_global_query_cancellation_vopr_tests,
        run_production_cluster_global_query_transport_vopr_tests,
        run_production_cluster_global_query_owner_restart_vopr_tests,
    }) |run_production_cluster_test| {
        // addRunArtifact appends cache-dir, seed, and --listen arguments after
        // the artifact; simple mode needs only the artifact itself.
        run_production_cluster_test.argv.shrinkRetainingCapacity(1);
        run_production_cluster_test.stdio = .inherit;
    }
    const production_cluster_vopr_smoke_test_step = b.step(
        "production-cluster-vopr-smoke-test",
        "Exact-replay the production DataServer deployment baseline and bounded lifecycle",
    );
    production_cluster_vopr_smoke_test_step.dependOn(&run_production_cluster_baseline_vopr_tests.step);
    production_cluster_vopr_smoke_test_step.dependOn(&run_production_cluster_bounded_vopr_tests.step);
    const production_cluster_vopr_deep_test_step = b.step(
        "production-cluster-vopr-deep-test",
        "Exact-replay the complete metadata-driven production DataServer split history",
    );
    production_cluster_vopr_deep_test_step.dependOn(&run_production_cluster_deep_vopr_tests.step);
    const production_cluster_graph_vopr_test_step = b.step(
        "production-cluster-graph-vopr-test",
        "Exact-replay a depth-two public graph across production DataServer owners",
    );
    production_cluster_graph_vopr_test_step.dependOn(&run_production_cluster_graph_vopr_tests.step);
    const production_cluster_graph_split_vopr_test_step = b.step(
        "production-cluster-graph-split-vopr-test",
        "Exact-replay public graph queries before, during, and after a production DataServer active split",
    );
    production_cluster_graph_split_vopr_test_step.dependOn(&run_production_cluster_graph_split_vopr_tests.step);
    const production_cluster_graph_split_transport_vopr_test_step = b.step(
        "production-cluster-graph-split-transport-vopr-test",
        "Exact-replay a fail-closed public graph transport cut during a production DataServer active split",
    );
    production_cluster_graph_split_transport_vopr_test_step.dependOn(&run_production_cluster_graph_split_transport_vopr_tests.step);
    const production_cluster_graph_split_owner_restart_vopr_test_step = b.step(
        "production-cluster-graph-split-owner-restart-vopr-test",
        "Exact-replay a fail-closed remote production DataServer restart during a public graph active split",
    );
    production_cluster_graph_split_owner_restart_vopr_test_step.dependOn(&run_production_cluster_graph_split_owner_restart_vopr_tests.step);
    const production_cluster_graph_split_partial_write_vopr_test_step = b.step(
        "production-cluster-graph-split-partial-write-vopr-test",
        "Exact-replay a scoped short graph HTTP write during a production DataServer active split",
    );
    production_cluster_graph_split_partial_write_vopr_test_step.dependOn(&run_production_cluster_graph_split_partial_write_vopr_tests.step);
    const production_cluster_graph_split_resource_pressure_vopr_test_step = b.step(
        "production-cluster-graph-split-resource-pressure-vopr-test",
        "Exact-replay production DataServer memory denial and recovery during a public graph active split",
    );
    production_cluster_graph_split_resource_pressure_vopr_test_step.dependOn(&run_production_cluster_graph_split_resource_pressure_vopr_tests.step);
    const production_cluster_join_split_vopr_test_step = b.step(
        "production-cluster-join-split-vopr-test",
        "Exact-replay a public distributed join before, during, and after a production DataServer active split",
    );
    production_cluster_join_split_vopr_test_step.dependOn(&run_production_cluster_join_split_vopr_tests.step);
    const production_cluster_durable_join_takeover_vopr_test_step = b.step(
        "production-cluster-durable-join-takeover-vopr-test",
        "Exact-replay durable shuffle finalizer takeover after an unacknowledged persisted result",
    );
    production_cluster_durable_join_takeover_vopr_test_step.dependOn(&run_production_cluster_durable_join_takeover_vopr_tests.step);
    const production_cluster_durable_join_cancellation_vopr_test_step = b.step(
        "production-cluster-durable-join-cancellation-vopr-test",
        "Exact-replay public cancellation propagating into an outstanding durable-shuffle partition worker",
    );
    production_cluster_durable_join_cancellation_vopr_test_step.dependOn(&run_production_cluster_durable_join_cancellation_vopr_tests.step);
    const production_cluster_durable_join_worker_retry_vopr_test_step = b.step(
        "production-cluster-durable-join-worker-retry-vopr-test",
        "Exact-replay durable-shuffle partition failover across production worker groups",
    );
    production_cluster_durable_join_worker_retry_vopr_test_step.dependOn(&run_production_cluster_durable_join_worker_retry_vopr_tests.step);
    const production_cluster_durable_join_owner_restart_vopr_test_step = b.step(
        "production-cluster-durable-join-owner-restart-vopr-test",
        "Exact-replay durable partition-owner process destruction, reconstruction, and failover",
    );
    production_cluster_durable_join_owner_restart_vopr_test_step.dependOn(&run_production_cluster_durable_join_owner_restart_vopr_tests.step);
    const production_cluster_durable_join_retry_exhaustion_vopr_test_step = b.step(
        "production-cluster-durable-join-retry-exhaustion-vopr-test",
        "Exact-replay durable join retry exhaustion under overlapping resource and network faults",
    );
    production_cluster_durable_join_retry_exhaustion_vopr_test_step.dependOn(&run_production_cluster_durable_join_retry_exhaustion_vopr_tests.step);
    const production_cluster_durable_join_cancellation_overlap_vopr_test_step = b.step(
        "production-cluster-durable-join-cancellation-overlap-vopr-test",
        "Exact-replay durable join cancellation under overlapping resource and network faults",
    );
    production_cluster_durable_join_cancellation_overlap_vopr_test_step.dependOn(&run_production_cluster_durable_join_cancellation_overlap_vopr_tests.step);
    const production_cluster_durable_join_cancellation_owner_restart_vopr_test_step = b.step(
        "production-cluster-durable-join-cancellation-owner-restart-vopr-test",
        "Exact-replay durable join cancellation followed by production owner destruction and reconstruction",
    );
    production_cluster_durable_join_cancellation_owner_restart_vopr_test_step.dependOn(&run_production_cluster_durable_join_cancellation_owner_restart_vopr_tests.step);
    const production_cluster_graph_split_overlapping_faults_vopr_test_step = b.step(
        "production-cluster-graph-split-overlapping-faults-vopr-test",
        "Exact-replay overlapping graph transport and all-owner memory faults during an active split",
    );
    production_cluster_graph_split_overlapping_faults_vopr_test_step.dependOn(&run_production_cluster_graph_split_overlapping_faults_vopr_tests.step);
    const production_cluster_graph_split_socket_pressure_vopr_test_step = b.step(
        "production-cluster-graph-split-socket-pressure-vopr-test",
        "Exact-replay a selected production listener socket denial and recovery during an active split",
    );
    production_cluster_graph_split_socket_pressure_vopr_test_step.dependOn(&run_production_cluster_graph_split_socket_pressure_vopr_tests.step);
    const production_cluster_vopr_test_step = b.step(
        "production-cluster-vopr-test",
        "Run every focused production DataServer cluster history through v53",
    );
    production_cluster_vopr_test_step.dependOn(production_cluster_vopr_smoke_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_vopr_deep_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_transport_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_owner_restart_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_partial_write_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_resource_pressure_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_disk_capacity_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_managed_index_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_join_split_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_takeover_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_cancellation_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_worker_retry_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_owner_restart_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_retry_exhaustion_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_cancellation_overlap_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_durable_join_cancellation_owner_restart_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_overlapping_faults_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_split_socket_pressure_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_service_rate_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_query_cache_service_rate_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_serverless_fencing_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_authenticated_tenant_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_backfill_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_schema_change_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_owner_restart_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_source_crash_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_cancellation_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_stale_owner_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_replication_topology_change_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_hydration_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_cancellation_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_cancellation_transport_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_inflight_authorization_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_graph_stale_snapshot_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_global_query_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_global_query_cancellation_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_global_query_authorization_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_global_query_transport_vopr_test_step);
    production_cluster_vopr_test_step.dependOn(production_cluster_global_query_owner_restart_vopr_test_step);

    const generation_reranking_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"generation and reranking"},
    });
    const run_generation_reranking_vopr_tests = b.addRunArtifact(generation_reranking_vopr_tests);
    const generation_reranking_vopr_test_step = b.step(
        "generation-reranking-vopr-test",
        "Run local/remote generation and reranking fallback, replacement, validation, timeout, and cancellation histories on VoprIo",
    );
    generation_reranking_vopr_test_step.dependOn(&run_generation_reranking_vopr_tests.step);

    const distributed_query_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"distributed query VOPR exact replays"},
    });
    const run_distributed_query_vopr_tests = b.addRunArtifact(distributed_query_vopr_tests);
    const distributed_query_vopr_test_step = b.step(
        "distributed-query-vopr-test",
        "Run distributed graph planning, fanout, hydration, topology, snapshot, and cancellation histories on VoprIo",
    );
    distributed_query_vopr_test_step.dependOn(&run_distributed_query_vopr_tests.step);

    const parquet_cache_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"persistent Parquet cache VOPR exact replays"},
    });
    const run_parquet_cache_vopr_tests = b.addRunArtifact(parquet_cache_vopr_tests);
    const parquet_cache_vopr_test_step = b.step("parquet-cache-vopr-test", "Run persistent Parquet cache faults and crash recovery on VoprIo");
    parquet_cache_vopr_test_step.dependOn(&run_parquet_cache_vopr_tests.step);

    const provisioning_startup_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"provisioning startup VOPR exact replays"},
    });
    const run_provisioning_startup_vopr_tests = b.addRunArtifact(provisioning_startup_vopr_tests);
    const provisioning_startup_vopr_test_step = b.step("provisioning-startup-vopr-test", "Run startup admission, provisioning, retry, and crash histories on VoprIo");
    provisioning_startup_vopr_test_step.dependOn(&run_provisioning_startup_vopr_tests.step);

    const restore_admission_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "restore admission VOPR exact replays", "catalog projection point reads retain restore admission identity" },
    });
    const run_restore_admission_vopr_tests = b.addRunArtifact(restore_admission_vopr_tests);
    const restore_admission_vopr_test_step = b.step("restore-admission-vopr-test", "Run three by three restore import and owner admission interleavings on VoprIo");
    restore_admission_vopr_test_step.dependOn(&run_restore_admission_vopr_tests.step);

    const generation_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"generation lifecycle VOPR exact replays"},
    });
    const run_generation_lifecycle_vopr_tests = b.addRunArtifact(generation_lifecycle_vopr_tests);
    const generation_lifecycle_vopr_test_step = b.step(
        "generation-lifecycle-vopr-test",
        "Run generation publication, rollback, recovery, cleanup, and lock histories on VoprIo",
    );
    generation_lifecycle_vopr_test_step.dependOn(&run_generation_lifecycle_vopr_tests.step);

    const backfill_marker_discovery_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"backfill marker discovery VOPR exact replays"},
    });
    const run_backfill_marker_discovery_vopr_tests = b.addRunArtifact(backfill_marker_discovery_vopr_tests);
    const backfill_marker_discovery_vopr_test_step = b.step(
        "backfill-marker-discovery-vopr-test",
        "Run metadata marker discovery, ownership, corruption, recheck, and throttle histories on VoprIo",
    );
    backfill_marker_discovery_vopr_test_step.dependOn(&run_backfill_marker_discovery_vopr_tests.step);

    const config_extension_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"config extension lifecycle VOPR exact replays"},
    });
    const run_config_extension_lifecycle_vopr_tests = b.addRunArtifact(config_extension_lifecycle_vopr_tests);
    const config_extension_lifecycle_vopr_test_step = b.step(
        "config-extension-lifecycle-vopr-test",
        "Run cold config, secret rotation, refresh rollback, and extension activation histories on VoprIo",
    );
    config_extension_lifecycle_vopr_test_step.dependOn(&run_config_extension_lifecycle_vopr_tests.step);

    const secret_lifecycle_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"secrets VOPR model exact replays"},
    });
    const run_secret_lifecycle_tests = b.addRunArtifact(secret_lifecycle_tests);
    b.step("secrets-vopr-test", "Replay secret persistence, CAS, rotation, outage and crash histories").dependOn(&run_secret_lifecycle_tests.step);
    const secrets_test_step = b.step("secrets-test", "Qualify native adapters, Lite persistence, and replayable lifecycle");
    secrets_test_step.dependOn(&run_secret_backend_tests.step);
    secrets_test_step.dependOn(&run_lib_common_secrets_tests.step);
    secrets_test_step.dependOn(&run_secret_lifecycle_tests.step);
    const lite_secret_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = lite_native_test_mod, .filters = &.{"lite secrets"} });
    const run_lite_secret_tests = b.addRunArtifact(lite_secret_tests);
    b.step("lite-secrets-test", "Qualify Lite secret embedding, durability and restore rules").dependOn(&run_lite_secret_tests.step);
    secrets_test_step.dependOn(&run_lite_secret_tests.step);

    const embedded_lite_lifecycle_vopr_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/vopr/embedded_lite_lifecycle.zig"),
        .target = target,
        .optimize = optimize,
    });
    embedded_lite_lifecycle_vopr_mod.link_libc = true;
    embedded_lite_lifecycle_vopr_mod.addImport("vopr", vopr_mod);
    embedded_lite_lifecycle_vopr_mod.addImport("embedded_db_surface", embedded_db_mod);
    embedded_lite_lifecycle_vopr_mod.addImport("embedded_support", embedded_support_mod);
    const embedded_lite_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embedded_lite_lifecycle_vopr_mod,
        .filters = &.{
            "embedded and Lite lifecycle exact replay",
            "Lite native and VoprIo produce the same logical checkpoint",
        },
    });
    const run_embedded_lite_lifecycle_vopr_tests = b.addRunArtifact(embedded_lite_lifecycle_vopr_tests);

    const capi_lite_lifecycle_vopr_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/vopr/capi_lite_lifecycle.zig"),
        .target = target,
        .optimize = optimize,
    });
    capi_lite_lifecycle_vopr_mod.link_libc = true;
    capi_lite_lifecycle_vopr_mod.addImport("vopr", vopr_mod);
    capi_lite_lifecycle_vopr_mod.addImport("antfly_capi", capi_mod);
    capi_lite_lifecycle_vopr_mod.addImport("antfly_capi_storage_root", capi_root_mod);
    const capi_lite_lifecycle_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = capi_lite_lifecycle_vopr_mod,
        .filters = &.{"C API Lite lifecycle exact replay"},
    });
    const run_capi_lite_lifecycle_vopr_tests = b.addRunArtifact(capi_lite_lifecycle_vopr_tests);
    const embedded_lite_lifecycle_vopr_test_step = b.step(
        "embedded-lite-lifecycle-vopr-test",
        "Run embedded, C ABI, and native Lite lifecycle, restore, callback, crash, and differential histories",
    );
    embedded_lite_lifecycle_vopr_test_step.dependOn(&run_embedded_lite_lifecycle_vopr_tests.step);
    embedded_lite_lifecycle_vopr_test_step.dependOn(&run_capi_lite_lifecycle_vopr_tests.step);

    const vopr_determinism_audit_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{
            "replayable Antfly VOPR sources pass the fail-closed determinism audit",
            "determinism manifest covers every exported Antfly VOPR source",
        },
    });
    const run_vopr_determinism_audit_tests = b.addRunArtifact(vopr_determinism_audit_tests);
    const vopr_determinism_audit_step = b.step(
        "vopr-determinism-audit",
        "Reject uncontrolled entropy, clocks, host I/O, iteration, native libraries, and unstable identities in replayable VOPR adapters",
    );
    vopr_determinism_audit_step.dependOn(&run_vopr_determinism_audit_tests.step);

    const external_lake_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"external lake VOPR exact replays"},
    });
    const run_external_lake_vopr_tests = b.addRunArtifact(external_lake_vopr_tests);
    const external_lake_vopr_test_step = b.step("external-lake-vopr-test", "Run composed Iceberg discovery, Parquet query, cache, version, deletion, retry, eviction, and restart histories");
    external_lake_vopr_test_step.dependOn(&run_external_lake_vopr_tests.step);

    const media_runtime_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"media provider VOPR exact replays"},
    });
    const run_media_runtime_vopr_tests = b.addRunArtifact(media_runtime_vopr_tests);
    const media_runtime_vopr_test_step = b.step("media-runtime-vopr-test", "Run production media HTTP, retry, timeout, cancellation, replacement, and cleanup histories on VoprIo");
    media_runtime_vopr_test_step.dependOn(&run_media_runtime_vopr_tests.step);

    const upgrade_compatibility_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"upgrade compatibility VOPR exact replays"},
    });
    const run_upgrade_compatibility_vopr_tests = b.addRunArtifact(upgrade_compatibility_vopr_tests);
    const upgrade_compatibility_vopr_test_step = b.step("upgrade-compatibility-vopr-test", "Run explicit Antfly product storage and serverless artifact compatibility histories");
    upgrade_compatibility_vopr_test_step.dependOn(&run_upgrade_compatibility_vopr_tests.step);

    const derived_workflow_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"derived workflow VOPR records and exact replays"},
    });
    const run_derived_workflow_vopr_tests = b.addRunArtifact(derived_workflow_vopr_tests);
    const derived_workflow_vopr_test_step = b.step("derived-workflow-vopr-test", "Run enrichment, indexing, repair, and compaction VOPR campaigns");
    derived_workflow_vopr_test_step.dependOn(&run_derived_workflow_vopr_tests.step);
    derived_workflow_vopr_test_step.dependOn(&run_lib_db_enrichment_tests.step);
    derived_workflow_vopr_test_step.dependOn(&run_dense_index_lifecycle_regression_tests.step);
    derived_workflow_vopr_test_step.dependOn(&run_dense_index_repair_job_tests.step);
    derived_workflow_vopr_test_step.dependOn(&run_dense_index_repair_runtime_tests.step);

    const backup_restore_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"backup restore lifecycle VOPR records and exact replays"},
    });
    const run_backup_restore_vopr_tests = b.addRunArtifact(backup_restore_vopr_tests);
    const backup_restore_vopr_test_step = b.step("backup-restore-vopr-test", "Run backup publication, retention, restore, activation, and GC VOPR campaigns");
    backup_restore_vopr_test_step.dependOn(&run_backup_restore_vopr_tests.step);
    backup_restore_vopr_test_step.dependOn(&run_api_restore_jobs_tests.step);
    backup_restore_vopr_test_step.dependOn(&run_portable_backup_tests.step);
    backup_restore_vopr_test_step.dependOn(&run_raft_restore_tests.step);
    backup_restore_vopr_test_step.dependOn(api_tests_addTests_result.standalone_backup_restore_step);
    backup_restore_vopr_test_step.dependOn(&run_lib_standby_vopr_tests.step);

    const clock_fault_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{"clock lease TTL fault VOPR records and exact replays"},
    });
    const run_clock_fault_vopr_tests = b.addRunArtifact(clock_fault_vopr_tests);
    const clock_fault_vopr_test_step = b.step("clock-fault-vopr-test", "Run wall-clock, monotonic-clock, lease, retention, and TTL fault VOPR campaigns");
    clock_fault_vopr_test_step.dependOn(&run_clock_fault_vopr_tests.step);
    clock_fault_vopr_test_step.dependOn(&run_lib_db_txn_tests.step);
    clock_fault_vopr_test_step.dependOn(&run_lib_standby_vopr_tests.step);

    const domain_vopr_test_step = b.step("domain-vopr-test", "Run all cross-domain Antfly VOPR protocol campaigns");
    domain_vopr_test_step.dependOn(&run_distributed_transaction_vopr_tests.step);
    domain_vopr_test_step.dependOn(replicated_vopr_step);
    domain_vopr_test_step.dependOn(&run_data_plane_vopr_tests.step);
    domain_vopr_test_step.dependOn(&run_derived_workflow_vopr_tests.step);
    domain_vopr_test_step.dependOn(&run_backup_restore_vopr_tests.step);
    domain_vopr_test_step.dependOn(&run_clock_fault_vopr_tests.step);

    const vopr_runtime_adapter_filters = &.{
        "VOPR durable job",
        "backend runtime durable owner lifecycle",
        "backend runtime borrows backend-agnostic std.Io lanes",
        "ttl runtime executes production pass on borrowed VoprIo",
        "transaction recovery executes production pass on borrowed VoprIo",
        "background maintenance services lifecycle runs on borrowed VoprIo",
        "generation publication replays durable identities on borrowed VoprIo",
        "db replay truncation waits for repair pins through borrowed VoprIo",
        "db apply fences wait through their borrowed runtime",
        "apply rw lock VOPR",
        "storage.db snapshot admission",
        "async dense catch-up token",
        "replicated split destination seeds inherited doc identity before range publication",
        "replicated merge retains its resident writer while graph ownership cleanup is pending",
        "table provisioner materializes metadata indexes into hosted group dbs",
    };
    const vopr_runtime_adapter_selected_filters = selectTestFilters(b, vopr_runtime_adapter_filters);
    const vopr_runtime_adapter_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        // The physical-owner adapter root peaks at 11.49 GB on native macOS
        // ReleaseSafe; reserve enough memory before admitting compilation.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 12 else 10) * 1024 * 1024 * 1024,
        // These named module tests make the schema admission regressions
        // reachable; runtime filtering executes only the selected tests.
        .filters = compileFiltersWithAnchors(b, &.{ "api module compiles", "metadata module compiles" }, vopr_runtime_adapter_selected_filters),
    });
    const run_vopr_runtime_adapter_tests = b.step("vopr-owner-adapters-test", "Run deterministic runtime adapters across embedded and server owners");
    const vopr_runtime_adapter_test_step = b.step("vopr-runtime-test", "Run Antfly background-service adapters on the deterministic VOPR runtime");
    vopr_runtime_adapter_test_step.dependOn(run_vopr_runtime_adapter_tests);
    vopr_runtime_adapter_test_step.dependOn(&run_data_runtime_vopr_tests.step);
    derived_workflow_vopr_test_step.dependOn(run_vopr_runtime_adapter_tests);

    b.step("vopr-build", "Install the VOPR campaign and replay executable").dependOn(&b.addInstallArtifact(vopr_cli, .{}).step);

    const run_vopr_cli = b.addRunArtifact(vopr_cli);
    run_vopr_cli.addArg("run");
    run_vopr_cli.addPassthruArgs();
    const vopr_run_step = b.step("vopr-run", "Run one deterministic generated VOPR history");
    vopr_run_step.dependOn(&run_vopr_cli.step);

    const replay_vopr_cli = b.addRunArtifact(vopr_cli);
    replay_vopr_cli.addArg("replay");
    replay_vopr_cli.addPassthruArgs();
    const vopr_replay_step = b.step("vopr-replay", "Replay one exact VOPR artifact");
    vopr_replay_step.dependOn(&replay_vopr_cli.step);

    const campaign_vopr_cli = b.addRunArtifact(vopr_cli);
    campaign_vopr_cli.addArg("campaign");
    campaign_vopr_cli.addPassthruArgs();
    const vopr_campaign_step = b.step("vopr-campaign", "Run a bounded parallel VOPR campaign");
    vopr_campaign_step.dependOn(&campaign_vopr_cli.step);

    const reduce_vopr_cli = b.addRunArtifact(vopr_cli);
    reduce_vopr_cli.addArg("reduce");
    reduce_vopr_cli.addPassthruArgs();
    const vopr_reduce_step = b.step("vopr-reduce", "Reduce a VOPR failure while preserving its fingerprint");
    vopr_reduce_step.dependOn(&reduce_vopr_cli.step);

    const promote_vopr_cli = b.addRunArtifact(vopr_cli);
    promote_vopr_cli.addArg("promote");
    promote_vopr_cli.addPassthruArgs();
    const vopr_promote_step = b.step("vopr-promote", "Promote a reviewed reduced VOPR failure fixture");
    vopr_promote_step.dependOn(&promote_vopr_cli.step);

    const tla_vopr_cli = b.addRunArtifact(vopr_cli);
    tla_vopr_cli.addArg("tla");
    tla_vopr_cli.addPassthruArgs();
    const vopr_tla_step = b.step("vopr-tla", "Exact-replay a VOPR artifact and export TLA+ Raft NDJSON");
    vopr_tla_step.dependOn(&tla_vopr_cli.step);

    const explain_vopr_cli = b.addRunArtifact(vopr_cli);
    explain_vopr_cli.addArg("explain");
    explain_vopr_cli.addPassthruArgs();
    const vopr_explain_step = b.step("vopr-explain", "Exact-replay a failing VOPR artifact and render its semantic causal slice");
    vopr_explain_step.dependOn(&explain_vopr_cli.step);

    const debug_vopr_cli = b.addRunArtifact(vopr_cli);
    debug_vopr_cli.addArg("debug");
    debug_vopr_cli.addPassthruArgs();
    const vopr_debug_step = b.step("vopr-debug", "Inspect a replay-validated VOPR artifact at a choice prefix");
    vopr_debug_step.dependOn(&debug_vopr_cli.step);

    const results_vopr_cli = b.addRunArtifact(vopr_cli);
    results_vopr_cli.addArg("results");
    results_vopr_cli.addPassthruArgs();
    const vopr_results_step = b.step("vopr-results", "Render exact-replayed VOPR results as stable JSON and static HTML");
    vopr_results_step.dependOn(&results_vopr_cli.step);

    const events_vopr_cli = b.addRunArtifact(vopr_cli);
    events_vopr_cli.addArg("events");
    events_vopr_cli.addPassthruArgs();
    const vopr_events_step = b.step("vopr-events", "Validate or run a saved event-set query over exact-replayed VOPR histories");
    vopr_events_step.dependOn(&events_vopr_cli.step);

    const recipe_vopr_cli = b.addRunArtifact(vopr_cli);
    recipe_vopr_cli.addArg("recipe");
    recipe_vopr_cli.addPassthruArgs();
    const vopr_recipe_step = b.step("vopr-recipe", "Build a reduction, causal, counterfactual, query, and collector debug package");
    vopr_recipe_step.dependOn(&recipe_vopr_cli.step);

    const index_vopr_cli = b.addRunArtifact(vopr_cli);
    index_vopr_cli.addArg("index");
    index_vopr_cli.addPassthruArgs();
    const vopr_index_step = b.step("vopr-index", "Update and query the deterministic local VOPR run/results index");
    vopr_index_step.dependOn(&index_vopr_cli.step);

    const corpus_merge_vopr_cli = b.addRunArtifact(vopr_cli);
    corpus_merge_vopr_cli.addArg("corpus-merge");
    corpus_merge_vopr_cli.addPassthruArgs();
    const vopr_corpus_merge_step = b.step("vopr-corpus-merge", "Exact-replay and deterministically merge local, CI, and nightly VOPR corpora");
    vopr_corpus_merge_step.dependOn(&corpus_merge_vopr_cli.step);

    const vopr_test_step = b.step("vopr-test", "Run the fast deterministic Antfly VOPR suites");
    vopr_test_step.dependOn(&run_raft_snapshot_maintenance_vopr_tests.step);
    vopr_test_step.dependOn(&run_vopr_contract_tests.step);
    vopr_test_step.dependOn(&run_transaction_vopr_tests.step);
    vopr_test_step.dependOn(&run_distributed_transaction_vopr_tests.step);
    vopr_test_step.dependOn(replicated_vopr_step);
    vopr_test_step.dependOn(&run_data_plane_vopr_tests.step);
    vopr_test_step.dependOn(&run_request_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_replication_backfill_vopr_tests.step);
    vopr_test_step.dependOn(&run_supervision_vopr_tests.step);
    vopr_test_step.dependOn(&run_auth_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_data_server_vopr_tests.step);
    vopr_test_step.dependOn(&run_data_runtime_vopr_tests.step);
    vopr_test_step.dependOn(&run_serverless_object_store_vopr_tests.step);
    vopr_test_step.dependOn(&run_serverless_workflow_vopr_tests.step);
    vopr_test_step.dependOn(&run_db_index_race_vopr_tests.step);
    vopr_test_step.dependOn(&run_admission_vopr_tests.step);
    vopr_test_step.dependOn(&run_provider_boundary_vopr_tests.step);
    vopr_test_step.dependOn(&run_composed_query_vopr_tests.step);
    vopr_test_step.dependOn(&run_query_embedding_cache_vopr_tests.step);
    vopr_test_step.dependOn(&run_full_cluster_vopr_tests.step);
    vopr_test_step.dependOn(&run_standby_scaling_vopr_tests.step);
    vopr_test_step.dependOn(production_cluster_vopr_smoke_test_step);
    vopr_test_step.dependOn(&run_generation_reranking_vopr_tests.step);
    vopr_test_step.dependOn(&run_distributed_query_vopr_tests.step);
    vopr_test_step.dependOn(&run_parquet_cache_vopr_tests.step);
    vopr_test_step.dependOn(&run_provisioning_startup_vopr_tests.step);
    vopr_test_step.dependOn(&run_restore_admission_vopr_tests.step);
    vopr_test_step.dependOn(&run_generation_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_backfill_marker_discovery_vopr_tests.step);
    vopr_test_step.dependOn(&run_config_extension_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_secret_lifecycle_tests.step);
    vopr_test_step.dependOn(&run_embedded_lite_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_capi_lite_lifecycle_vopr_tests.step);
    vopr_test_step.dependOn(&run_vopr_determinism_audit_tests.step);
    vopr_test_step.dependOn(&run_external_lake_vopr_tests.step);
    vopr_test_step.dependOn(&run_media_runtime_vopr_tests.step);
    vopr_test_step.dependOn(&run_upgrade_compatibility_vopr_tests.step);
    vopr_test_step.dependOn(&run_derived_workflow_vopr_tests.step);
    vopr_test_step.dependOn(&run_backup_restore_vopr_tests.step);
    vopr_test_step.dependOn(&run_clock_fault_vopr_tests.step);
    vopr_test_step.dependOn(run_vopr_runtime_adapter_tests);
    vopr_test_step.dependOn(&run_lib_metadata_vopr_virtual_smoke_tests.step);
    vopr_test_step.dependOn(&run_lib_metadata_vopr_tests.step);
    vopr_test_step.dependOn(&run_lib_metadata_vopr_data_tests.step);
    vopr_test_step.dependOn(&run_lib_raft_vopr_tests.step);
    vopr_test_step.dependOn(&run_lib_standby_vopr_tests.step);
    vopr_test_step.dependOn(&run_lib_raft_harness_tests.step);
    vopr_test_step.dependOn(&run_vopr_cli_meta_tests.step);
    vopr_test_step.dependOn(&run_vopr_cli_registry_tests.step);

    const integration_test_step = b.step("antfly-integration-test", "Run focused real HTTP and public API integration suites");
    integration_test_step.dependOn(lib_metadata_vopr_public_integration_test_step);
    integration_test_step.dependOn(&run_lib_metadata_vopr_forwarding_integration_tests.step);
    // Both aggregates share this run node, so the default test DAG executes
    // the stateful parity suite once. The focused alias remains independent.
    integration_test_step.dependOn(public_api_parity_step);
    // These are the same run nodes as the focused aliases: real owner
    // lifecycle coverage must execute in CI, without duplicate DAG campaigns.
    for (api_tests_addTests_result.run_sql_owner_lifecycle_tests) |run| {
        integration_test_step.dependOn(&run.step);
    }
    // Keep document-identity regressions in the owning integration suite.
    // The mixed lifecycle artifact remains intact so removing its public
    // shortcut does not discard metadata, cache, or distributed-query cases.
    integration_test_step.dependOn(&run_lib_docid_lifecycle_tests.step);
    integration_test_step.dependOn(&run_lib_serverless_docid_tests.step);
    integration_test_step.dependOn(&run_api_transactions_docid_tests.step);
    integration_test_step.dependOn(&run_api_table_reads_docid_tests.step);
    integration_test_step.dependOn(&run_api_table_writes_docid_tests.step);
    integration_test_step.dependOn(&run_api_public_table_http_docid_tests.step);

    const chaos_test_step = b.step("antfly-chaos-test", "Run bounded generated chaos campaigns with labeled progress");
    var chaos_progress_tail: ?*std.Build.Step = null;
    chaos_progress_tail = chainLabeledRun(b, distributed_transaction_vopr_tests, "distributed-transaction-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, data_plane_vopr_tests, "data-plane-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, derived_workflow_vopr_tests, "derived-workflow-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, backup_restore_vopr_tests, "backup-restore-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, clock_fault_vopr_tests, "clock-fault-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, lib_metadata_vopr_chaos_tests, "lib-metadata-vopr-chaos-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, lib_raft_vopr_tests, "raft-vopr-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, lib_lsm_backend_chaos_tests, "lib-lsm-backend-chaos-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, lib_standby_chaos_tests, "antfly-storage-hot-standby-chaos-test", chaos_progress_tail);
    chaos_progress_tail = chainLabeledRun(b, lib_standby_vopr_tests, "standby-vopr-test", chaos_progress_tail);
    chaos_test_step.dependOn(chaos_progress_tail.?);

    const vopr_soak_test_step = b.step("vopr-soak-test", "Run standby/scaling/Raft/data VOPR search campaigns and metadata/Raft native differentials");
    const vopr_soak_histories = b.option(u64, "vopr-soak-histories", "Histories per VOPR soak campaign") orelse 100;
    const vopr_soak_production_histories = b.option(u64, "vopr-soak-production-histories", "Histories in the production standby/scaling soak campaign") orelse 2;
    const vopr_soak_seed = b.option(u64, "vopr-soak-seed", "Base seed for VOPR soak campaigns") orelse 0xa17f_5500;
    const vopr_soak_artifacts = b.option([]const u8, "vopr-soak-artifacts", "Persistent directory for VOPR soak reports and replay corpus") orelse "zig-out/vopr-soak";
    var vopr_soak_progress_tail: ?*std.Build.Step = null;
    // One worker makes corpus-guided selection reproducible as a campaign,
    // in addition to each history's independent exact-replay guarantee.
    for ([_][]const u8{
        "standby",                     "raft",                           "distributed-data",         "standby-scaling",
        "replicated-transaction-raft", "replicated-transaction-quepaxa", "replicated-topology-raft", "replicated-topology-quepaxa",
        "replicated-recovery-raft",    "replicated-recovery-quepaxa",    "replicated-worker-raft",   "replicated-worker-quepaxa",
    }) |scenario| {
        const histories = if (std.mem.eql(u8, scenario, "standby-scaling")) vopr_soak_production_histories else vopr_soak_histories;
        const campaign = b.addRunArtifact(vopr_cli);
        campaign.addArgs(&.{
            "campaign",                      "--scenario",               scenario,
            "--histories",                   b.fmt("{d}", .{histories}), "--seed",
            b.fmt("{d}", .{vopr_soak_seed}), "--workers",                "1",
            "--fail-on-findings",            "--artifact-dir",           b.pathJoin(&.{ vopr_soak_artifacts, scenario }),
            "--defer-diagnostics",
        });
        if (vopr_soak_progress_tail) |previous| campaign.step.dependOn(previous);
        vopr_soak_progress_tail = &campaign.step;
    }
    // Retain the existing broad differential coverage during consolidation.
    // Native HTTP/storage tests do not acquire exact replay by being in this tier.
    vopr_soak_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-transition-chaos-test", lib_metadata_vopr_transition_chaos_filters, vopr_soak_progress_tail);
    vopr_soak_progress_tail = metadata_tests.chainPublicChaosTests(b, public_document_vopr_tests, lib_metadata_vopr_public_chaos_filters, vopr_soak_progress_tail);
    vopr_soak_progress_tail = chainLabeledFilteredTests(b, antfly_test_mod, "lib-metadata-vopr-placement-chaos-test", lib_metadata_vopr_placement_chaos_filters, vopr_soak_progress_tail);
    vopr_soak_progress_tail = chainLabeledRun(b, lib_raft_chaos_tests, "lib-raft-chaos-test", vopr_soak_progress_tail);
    vopr_soak_test_step.dependOn(vopr_soak_progress_tail.?);

    const template_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/template_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, template_test_mod, true);
    const lib_template_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = template_test_mod,
        .filters = b.option([]const []const u8, "template-test-filter", "Compile only selected template test names") orelse &.{},
    });
    // template_remote imports Antfly runtime ABI tests, whose intentional
    // error paths use the repository runner's expected-log accounting.
    const run_lib_template_tests = addAntflyTestRunArtifact(b, lib_template_tests);
    const lib_template_test_step = b.step("antfly-template-test", "Run template rendering tests");
    lib_template_test_step.dependOn(&run_lib_template_tests.step);

    const audio_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/audio_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, audio_test_mod, true);
    const lib_audio_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = audio_test_mod,
    });
    const run_lib_audio_tests = b.addRunArtifact(lib_audio_tests);
    const lib_audio_test_step = b.step("antfly-audio-test", "Run audio transcribing and synthesizing runtime tests");
    lib_audio_test_step.dependOn(&run_lib_audio_tests.step);
    // Library tests must run at their own module boundary; imports in the
    // integration root alone do not discover their provider contracts.
    inline for (.{ antfly_imports.transcribing, antfly_imports.synthesizing }) |module| {
        const provider_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = module });
        lib_audio_test_step.dependOn(&b.addRunArtifact(provider_tests).step);
    }
    const standalone_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/standalone_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    var standalone_runtime_imports = test_imports;
    standalone_runtime_imports.runtime.build_options = standalone_runtime_build_options;
    standalone_runtime_imports.configure(b, standalone_runtime_test_mod, true);
    standalone_runtime_test_mod.addImport("antfly_openapi_specs", standalone_runtime_imports.runtime.embedded_openapi);
    const usermgr_storage_standalone_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_standalone_runtime_test_mod.addImport("antfly_root", standalone_runtime_test_mod);
    usermgr_storage_standalone_runtime_test_mod.addImport("antfly_platform", platform_mod);
    standalone_runtime_test_mod.addImport("usermgr_storage", usermgr_storage_standalone_runtime_test_mod);
    // Catalog point reads reach the durable storage-owner ABI, including its
    // handle cleanup. Isolate this root so linking the production provider
    // does not change unrelated standalone/restore test compositions.
    const system_catalog_standalone_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/standalone_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    standalone_runtime_imports.configure(b, system_catalog_standalone_test_mod, true);
    system_catalog_standalone_test_mod.addImport("antfly_openapi_specs", standalone_runtime_imports.runtime.embedded_openapi);
    const catalog_usermgr_storage_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    catalog_usermgr_storage_mod.addImport("antfly_root", system_catalog_standalone_test_mod);
    catalog_usermgr_storage_mod.addImport("antfly_platform", platform_mod);
    system_catalog_standalone_test_mod.addImport("usermgr_storage", catalog_usermgr_storage_mod);
    const system_catalog_standalone_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"system catalog"},
    });
    // The broad catalog filters also select testInitialFkHiddenPlacement.
    // Debug retains the catalog, cold owners and hybrid receipts in one
    // frame, exceeding the default 16 MiB main stack on macOS.
    if (optimize == .debug) {
        for ([_]*std.Build.Step.Compile{
            initial_fk_admission_tests,
            hidden_quepaxa_placement_tests,
            system_catalog_tests,
            relation_namespace_tests,
            system_catalog_store_tests,
            system_catalog_api_tests,
            system_catalog_transport_tests,
            api_http_runtime_tests,
            system_catalog_standalone_tests,
        }) |runner| runner.stack_size = 32 * 1024 * 1024;
    }
    const memory_standalone_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = system_catalog_standalone_test_mod, .filters = &.{"native memory ownership"} });
    memory_metadata_step.dependOn(&b.addRunArtifact(memory_standalone_tests).step);
    const prepared_catalog_standalone_tests = b.addTest(.{
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"system catalog prepared ordinary DDL"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const prepared_catalog_standalone_run = addFilteredTestRunArtifact(b, prepared_catalog_standalone_tests);
    prepared_catalog_standalone_run.addArg("--require-no-skips");
    const prepared_catalog_inventory = b.addRunArtifact(prepared_catalog_standalone_tests);
    prepared_catalog_inventory.addArg("--list-tests");
    const prepared_catalog_audit = b.addSystemCommand(&.{"python3"});
    prepared_catalog_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    prepared_catalog_audit.addArgs(&.{ "--filter", "system catalog prepared ordinary DDL submits exact native outcomes through standalone recovery", "--inventory" });
    prepared_catalog_audit.addFileArg2(prepared_catalog_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    prepared_catalog_standalone_run.step.dependOn(&prepared_catalog_audit.step);
    const sql_catalog_command_step = b.step("antfly-sql-catalog-command-test", "Qualify prepared ordinary catalog submission and exact standalone cold outcomes");
    sql_catalog_command_step.dependOn(&prepared_catalog_standalone_run.step);
    sql_catalog_command_step.dependOn(sql_command_fence_step);
    ordinary_catalog_step.dependOn(sql_catalog_command_step);
    const standalone_scope_tests = b.addTest(.{
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{ "SQL scope retirement standalone", "system catalog standalone setting publication", "standalone catalog restore receipt progress preserves routes until structural publication" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const standalone_scope_run = addFilteredTestRunArtifact(b, standalone_scope_tests);
    standalone_scope_run.addArg("--require-no-skips");
    b.step("antfly-standalone-scope-retirement-test", "Verify native scope reservation and catalog settings through standalone cold owners").dependOn(&standalone_scope_run.step);
    const system_catalog_standalone_step = b.step("antfly-system-catalog-standalone-test", "Run standalone catalog checkpoint and rollback tests");
    system_catalog_standalone_step.dependOn(&b.addRunArtifact(system_catalog_standalone_tests).step);
    // Same physical source module and linked provider as the broad catalog
    // gate; a strict focused runner cannot report success by skipping it.
    const sequence_seed_tests = b.addTest(.{
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{ "system catalog standalone paired sequence seed", "system catalog standalone startup migrates old relation seals" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sequence_seed_run = addFilteredTestRunArtifactWithRuntimeFilters(b, sequence_seed_tests, &.{ "system catalog standalone paired sequence seed", "system catalog standalone startup migrates old relation seals" });
    sequence_seed_run.addArg("--require-no-skips");
    b.step("antfly-system-catalog-sequence-seed-test", "Verify paired native sequence seeds through staged materialization and cold standalone startup")
        .dependOn(&sequence_seed_run.step);
    const standalone_alias_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"index alias standalone"},
    });
    b.step("antfly-index-alias-catalog-test", "Verify index alias CAS, deletion guards, rollback and restart").dependOn(&b.addRunArtifact(standalone_alias_tests).step);
    const standalone_ddl_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{ "system catalog standalone relation coordinator", "system catalog standalone storage policy reads" },
    });
    b.step("antfly-standalone-pgwire-ddl-test", "Run standalone relation publication and guarded DDL tests").dependOn(&addFilteredTestRunArtifact(b, standalone_ddl_tests).step);
    const standalone_privacy_binding_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"privacy standalone compact bindings refresh on policy publication and survive progress"},
    });
    b.step("antfly-standalone-privacy-binding-test", "Verify compact privacy bindings across standalone publication and progress").dependOn(&addFilteredTestRunArtifact(b, standalone_privacy_binding_tests).step);
    const standalone_cors_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"standalone CORS"},
    });
    b.step("antfly-standalone-cors-test", "Verify public CORS defaults and explicit operator overrides").dependOn(&addFilteredTestRunArtifact(b, standalone_cors_tests).step);
    const standalone_cdc_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = system_catalog_standalone_test_mod,
        .filters = &.{"standalone cdc"},
    });
    b.step("antfly-standalone-cdc-test", "Run standalone PostgreSQL CDC scheduling and status tests").dependOn(&addFilteredTestRunArtifact(b, standalone_cdc_tests).step);

    // This filter set boots the real CLI/standalone and Lite server paths
    // (HA, hot-standby, Lite adoption, ...), which reach the real
    // storage-kernel owner through api/kernel_owner_source.zig the same way
    // production does, regardless of the control-only source selection.
    // Clone standalone_runtime_test_mod instead of reusing it directly so
    // only this one compile carries the storage owner archive; root
    // composition links it below rather than every standalone runtime
    // consumer (standalone_restore_tests and the separately linked catalog root).
    const lib_standalone_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path(@import("test_owner_names.zig").standalone_runtime_source),
        .target = target,
        .optimize = optimize,
    });
    standalone_runtime_imports.configure(b, lib_standalone_runtime_test_mod, true);
    lib_standalone_runtime_test_mod.addImport("antfly_openapi_specs", standalone_runtime_imports.runtime.embedded_openapi);
    const usermgr_storage_lib_standalone_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_lib_standalone_runtime_test_mod.addImport("antfly_root", lib_standalone_runtime_test_mod);
    usermgr_storage_lib_standalone_runtime_test_mod.addImport("antfly_platform", platform_mod);
    lib_standalone_runtime_test_mod.addImport("usermgr_storage", usermgr_storage_lib_standalone_runtime_test_mod);
    const lib_standalone_runtime_tests = b.addTest(.{
        .name = @import("test_owner_names.zig").standalone_runtime,
        .root_module = lib_standalone_runtime_test_mod,
        .filters = selectTestFilters(b, &.{
            "standalone runtime module compiles",
            "standalone HA key withdrawal waits for replay before promotion",
            "index alias standalone",
            "privacy standalone progress retains routing and join planning generations",
            "privacy standalone compact bindings refresh on policy publication and survive progress",
            "standalone metadata admission observes cancellation",
            "standalone lifecycle read cancels",
            "standalone.runtime.test.system catalog",
            "catalog.domain.",
            "standalone runtime local generator accepts media url data uris",
            "standalone runtime local dense embed preserves borrowed binary media",
            "standalone inference response cancellation retires host ownership",
            "standalone provider adapters carry caller progress and document storage",
            "standalone encoded reader ABI round trips borrowed payloads",
            "standalone raster reader ABI preserves borrowed strided pages and identity",
            "standalone runtime local generator preflights mixed resident media exactly",
            "standalone runtime local generator refuses decode allocation beyond preflight",
            "standalone inference middleware reuses public API authentication",
            "standalone CORS middleware",
            "standalone runtime local replica reconcile permit blocks only active startup catch-up",
            "standalone runtime parses experimental flag",
            "standalone runtime antfarm",
            "standalone startup checkpoint readiness requires applied and safe-read progress",
            "standalone activated seed bootstraps exact standby checkpoint and rejects older progress",
            "parse cli accepts config path",
            "parse cli accepts secret store path",
            "parse cli accepts ARD identity flags",
            "parse cli accepts canonical host port and models dir flags",
            "parse cli preserves registry variants and recognizes explicit preload backends",
            "parse cli accepts HA primary runtime flags",
            "parse cli accepts HA primary sync policy flags",
            "promoted HA primary retains exact predecessor startup provenance",
            "parse cli accepts HA standby runtime flags",

            "standalone HA standby replication flags require upstream and slot",
            "standalone HA string classifier distinguishes missing padded and valid values",
            "standalone HA runtime rejects ambiguous role flags",
            "standalone hot-standby startup migrates a legacy layout before opening local handles",
            "standalone hot-standby startup migration is a no-op with no hot-standby paths configured",
            "standalone continuous HA mutation guard follows role lifecycle",
            "antfly config uses cli override before common config",
            "standalone memory budget conversion rejects overflow",
            "standalone open file preflight supports constrained deployments",
            "standalone public api caps keep alive request reuse",
            "standalone public api body limit matches common http listener",
            "standalone public ready endpoint fails closed before API initialization",
            "standalone public HTTP server is restart-safe and uses public API request body limit",
            "only native checkpoint resume admits large streamed uploads",
            "standalone rejects configured server TLS instead of serving plaintext",
            "standalone Lite transaction sessions survive file reopen",
            "durable session mutations publish only after persistence succeeds",
            "durable session limits bound count and encoded record size",
            "parse cli accepts inference budget overrides",
            "standalone preserves effective process envelope provenance for inference",
            "standalone kernel JIT mode precedence is CLI then environment then config",
            "inference config falls back to common config",
            "inference admission bridge charges combined native residency to resource manager",
            "standalone tokenizer bridge enforces growth and permits exact teardown",
            "standalone local inference lifetime distinguishes deadline from upstream cancellation",
            "standalone resolves the default secret store before full config parsing",
            "standalone without config supplies default artifact collection policy",
            "standalone runtime secret store follows projected symlink rotation",
            "standalone runtime secret store writes preserve symlinks across target rotation",
            "standalone default secret store follows projected symlink rotation",
            "embedded provider lifetime rejects new calls and joins admitted calls",
            "standalone runtime resolves paths from common storage base dir",
            "standalone runtime resolves extension package store env before local default",
            "standalone Lite enforces one shard and one replica",
            "standalone table storage defaults persist",
            "standalone Lite adoption preserves deterministic embedded document identity",
            "standalone validates effective Lite CLI and config settings",
            "standalone metadata rolls back an undurable catalog mutation",
            "standalone native index owner catalog calls",
            "standalone shared catalog resumes private restore and publishes atomically",
            "standalone standby catalog create rejects before contended locks",
            "offline migration rejects authoritative metadata",
            "standalone catalog remote apply outage preserves committed creation and retry authority",
            "standalone catalog restore receipt progress preserves routes until structural publication",
            "standalone metadata replay refreshes colliding revisions and only publishes complete effects",
            "standalone native SQL connection enrolls the real durable producer before lending temporary ownership",
            "standalone metadata advertises a linearizable owned snapshot",
            "standalone catalog journal preserves imported policy publication as fail closed",
            "standalone schema mutation supports atomic merge patch and version CAS",
            "standalone routing watch does not report absence after one probe",
            "standalone routing watch confirms absence before deadline and retries after expiry",
            "standalone metadata catalog source provides compact routing",
            "standalone metadata rejects corrupt catalog without double-freeing owned paths",
            "standalone metadata policy requires protected Lite and an explicit HA keyring",
            "standalone protected metadata captures both port routes and reopens the installed authority",
            "standalone checkpoint target retains generation and rejects malformed protection",
            "standalone metadata finalizes schema migration from resident runtime evidence",
            "standalone unified server lifecycle propagates startup failure",
            "runtime lease watchdog publishes active self-fenced proof from exact expired lease",
            "runtime lease watchdog fetch and validation failures publish no bootstrap capability",
            "runtime lease watchdog retains a bounded Kubernetes response budget",
            "runtime lease watchdog prefers a DNS-verified Kubernetes API host and retains the injected port",
            "Lease executor rejects unscoped request shapes",
            "Lease executor accepts optional CertificateRequest with projected CA and verified hostname",
            "Lease executor requires hybrid key exchange even with optional CertificateRequest",
            "Lease executor accepts TLS 1.2 optional CertificateRequest",
            "Lease executor rejects optional CertificateRequest hostname mismatch",
        }),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // This root intentionally links the complete standalone runtime and
        // embedded inference ABI. With native policy coordinator/owner paths,
        // macOS Debug codegen peaked at 21.98 GB; reserve scheduling headroom.
        // This is a compile-memory scheduling claim, not a service limit.
        // Native Linux has its own measured inline-inference owner profile.
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("standalone-runtime-owner-tests", b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 24 else 7) * 1024 * 1024 * 1024),
    });
    const standalone_config_tests = b.addTest(.{
        .name = "standalone-config-tests",
        .root_module = lib_standalone_runtime_test_mod,
        .filters = &.{"standalone without config supplies default artifact collection policy"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, 8) * 1024 * 1024 * 1024,
    });
    b.step("antfly-standalone-config-test", "Verify standalone default and explicit artifact collection policy")
        .dependOn(&addCuratedTestRunArtifact(b, standalone_config_tests, &.{"standalone without config supplies default artifact collection policy"}).step);
    const lib_standalone_runtime_test_step = b.step("antfly-standalone-runtime-test", "Run focused standalone runtime tests");
    // Bind the inline provider BEFORE cloning the consumer graph. A late
    // original provider import would introduce a second inference-host type.
    lib_standalone_runtime_test_mod.addImport("antfly_inference_native_exports", options.native_inference.root_module);
    const native_schema_submission_tests = @import("linked_tests.zig").add(b, .{
        .name = "native-schema-submission-tests",
        .root_module = lib_standalone_runtime_test_mod,
        .filters = &.{"standalone native index owner catalog calls preserve authority and capability barriers"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 18 else if (target.result.os.tag == .linux and target.result.cpu.arch == .x86_64) 14 else 7) * 1024 * 1024 * 1024,
    });
    if (options.antfly_imports.shared_inference_core)
        @import("../../../build_support/embedded/source_owner.zig").registerLocalProvider(native_schema_submission_tests.executable.root_module, options.native_inference);
    const native_schema_submission_run = native_schema_submission_tests.run(b);
    native_schema_submission_run.addArg("--require-no-skips");
    const native_schema_submission_inventory = b.addRunArtifact(native_schema_submission_tests.executable);
    native_schema_submission_inventory.addArg("--list-tests");
    const native_schema_submission_audit = b.addSystemCommand(&.{"python3"});
    native_schema_submission_audit.addFileArg2(b.path("tools/audit_test_selection.py"), .{ .make_absolute = true });
    native_schema_submission_audit.addArgs(&.{ "--filter", "standalone native index owner catalog calls preserve authority and capability barriers", "--inventory" });
    native_schema_submission_audit.addFileArg2(native_schema_submission_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    native_schema_submission_run.step.dependOn(&native_schema_submission_audit.step);
    schema_submission_run.step.dependOn(&native_schema_submission_run.step);
    const run_lib_standalone_runtime_tests = addFilteredTestRunArtifact(b, lib_standalone_runtime_tests);
    lib_standalone_runtime_test_step.dependOn(&run_lib_standalone_runtime_tests.step);
    // Real hidden-owner publication crosses the storage-kernel C ABI. Give
    // these fixtures their own control-only source profile, separate from
    // the resident storage owners used by the runtime and restore slices.
    const standalone_initial_fk_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/standalone_runtime_control_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    standalone_runtime_imports.configure(b, standalone_initial_fk_test_mod, true);
    standalone_runtime_imports.runtime.storage_boundary.configureProfile(standalone_initial_fk_test_mod, true, true, .all);
    standalone_initial_fk_test_mod.addImport("antfly_openapi_specs", standalone_runtime_imports.runtime.embedded_openapi);
    const usermgr_storage_initial_fk_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_initial_fk_test_mod.addImport("antfly_root", standalone_initial_fk_test_mod);
    usermgr_storage_initial_fk_test_mod.addImport("antfly_platform", platform_mod);
    standalone_initial_fk_test_mod.addImport("usermgr_storage", usermgr_storage_initial_fk_test_mod);
    const standalone_native_activation_tests = b.addTest(.{
        .root_module = standalone_initial_fk_test_mod,
        .filters = &.{
            "standalone native startup activates actual root",
            "standalone native root ownership excludes",
            "native FK provision recovers the exact hybrid predecessor",
            "native initial FK provisions an empty physical owner",
            "SQL native initial foreign-key boot admission binds",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 18 else 7) * 1024 * 1024 * 1024,
    });
    // Debug retains independent copies of the signed enrollment, creation
    // and receipt JSON values in the checkpoint/replay fixture. Match the
    // Debug server's stack for this test executable.
    if (optimize == .debug) standalone_native_activation_tests.stack_size = 32 * 1024 * 1024;
    const standalone_native_activation_run = addFilteredTestRunArtifact(b, standalone_native_activation_tests);
    standalone_native_activation_run.addArg("--require-no-skips");
    b.step("antfly-standalone-native-activation-test", "Verify real native startup enrollment, cancellation and interrupted reporter recovery")
        .dependOn(&standalone_native_activation_run.step);
    const standalone_initial_fk_tests = b.addTest(.{
        .root_module = standalone_initial_fk_test_mod,
        .filters = &.{
            "fence-deferred owner preserves control admission without exposing stale public catalog",
            "standalone native root ownership excludes independent catalogs until shutdown",
            "standalone native startup activates actual root",
            "standalone physical root lease",
            "standalone initial self FK private owners publish two ranges after restart",
            "standalone initial external MATCH PARTIAL FK publishes native parent receipts after restart",
            "standalone initial external MATCH PARTIAL FK cancellation retires private child after restart",
            "standalone native TRUNCATE external FK and graph publish after restart",
            "standalone ordinary FK publication uses durable native receipts after restart",
            "standalone public SQL CASCADE retires mutual FK owners",
            "standalone table restore admission observes cancellation",
            "standalone SQL prepared transactions preserve node-zero ownership and row decisions across cold reopen",
            "standalone ordinary schema migration never acquires native FK ownership",
            "standalone canceled initial self FK retires exact private owners after restart",
            "system catalog resolver curation standalone record commits retain large destination definitions",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 18 else 7) * 1024 * 1024 * 1024,
    });
    // The public CASCADE and cold-recovery fixture holds multiple native
    // owners on its Debug call stack, beyond the macOS main thread default.
    if (optimize == .debug) standalone_initial_fk_tests.stack_size = 32 * 1024 * 1024;
    const standalone_sql_prepared_run = b.addRunArtifact(standalone_initial_fk_tests);
    standalone_sql_prepared_run.addArgs(&.{ "--test-filter", "standalone SQL prepared transactions preserve node-zero ownership and row decisions across cold reopen", "--require-no-skips" });
    b.step("antfly-standalone-sql-prepared-test", "Verify public standalone prepared rows, local ownership and complete cold resolution").dependOn(&standalone_sql_prepared_run.step);
    // These fixtures use resident DB owners, not the control-only source in
    // the initial-FK executable. Keep them linked but never silently skipped.
    const standalone_policy_ha_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/standalone_runtime_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    standalone_runtime_imports.configure(b, standalone_policy_ha_test_mod, true);
    standalone_runtime_imports.runtime.storage_boundary.configureProfile(standalone_policy_ha_test_mod, false, true, .all);
    standalone_policy_ha_test_mod.addImport("antfly_openapi_specs", standalone_runtime_imports.runtime.embedded_openapi);
    const usermgr_storage_policy_ha_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
        .target = target,
        .optimize = optimize,
    });
    usermgr_storage_policy_ha_test_mod.addImport("antfly_root", standalone_policy_ha_test_mod);
    usermgr_storage_policy_ha_test_mod.addImport("antfly_platform", platform_mod);
    standalone_policy_ha_test_mod.addImport("usermgr_storage", usermgr_storage_policy_ha_test_mod);
    const standalone_policy_ha_tests = b.addTest(.{
        .root_module = standalone_policy_ha_test_mod,
        .filters = &.{
            "standalone schema finalizer defers fenced tables",
            "native standalone policy publication installs exact owner phases and resumes after restart",
            "native HA policy publication replays metadata and owner phases and resumes after restart",
            // These fixtures borrow the native system keyspace. Run them in
            // the linked owner lane, where storage handle cleanup is available.
            "system catalog imports released row journal once into native authority",
            "system catalog borrowed journal writes bounded deltas and recovers an ambiguous sync",
            "system catalog native authority writes bounded deltas and recovers logical bindings",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 18 else 7) * 1024 * 1024 * 1024,
    });
    const inference_host_test_step = b.step("antfly-inference-host-test", "Run inference host ABI, transport and preload conversion regressions");
    inline for (.{
        test_imports.runtime.inference_bridge,
        test_imports.runtime.inference_provider_failure,
        test_imports.runtime.inference_worker_wire,
    }) |module| {
        const run = b.addRunArtifact(b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = module }));
        lib_standalone_runtime_test_step.dependOn(&run.step);
        inference_host_test_step.dependOn(&run.step);
    }
    const device_budget_host_root = b.createModule(.{ .root_source_file = b.path("pkg/inference/src/test_device_budget_host.zig"), .target = target, .optimize = optimize });
    device_budget_host_root.addImport("antfly_inference_engine", test_imports.runtime.inference_engine);
    device_budget_host_root.addImport("inference_server", test_imports.runtime.inference_server);
    device_budget_host_root.link_libc = true;
    const device_budget_host_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "inference-device-budget-host-tests",
        .root_module = device_budget_host_root,
        // This fixture owns two engine-host tests, not every test reachable
        // through the production inference module. CPU builds compile only
        // their capability skips; retain the existing CUDA compiler claim.
        .filters = &.{"CUDA production engine"},
        .max_rss = if (options.inference_enable_cuda) 24 * 1024 * 1024 * 1024 else 1536 * 1024 * 1024,
    });
    const run_device_budget_host_tests = b.addRunArtifact(device_budget_host_tests);
    if (!options.inference_enable_cuda) run_device_budget_host_tests.step.max_rss = 256 * 1024 * 1024;
    b.step("inference-device-budget-host-test", "Verify CUDA device ownership through the production engine host").dependOn(&run_device_budget_host_tests.step);
    inference_host_test_step.dependOn(&run_device_budget_host_tests.step);
    lib_standalone_runtime_test_step.dependOn(&run_device_budget_host_tests.step);
    b.step("install-inference-device-budget-host-tests", "Install the production CUDA budget tests for hardware qualification").dependOn(&b.addInstallArtifact(device_budget_host_tests, .{ .dest_sub_path = "inference-device-budget-host-tests" }).step);
    const inference_host_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = test_imports.runtime.inference_host,
        .filters = &.{
            "commit requirements sparse host operation preserves execution revision",
            "local generate message conversion preserves tool history and admission",
            "local generate message conversion gives video its own field and rejects mixed media",
            "local generate video reaches a Gemma 4 model through the linked provider",
            "inference worker",
            "standalone inference host placement",
            "standalone chunk minimum content",
            "native model chunk requests inherit configured ceilings",
            "native model chunk configured ceilings survive the real provider ABI",
            "native model chunk executes WAV through provider ABI without probes",
            "native call policy is scoped",
            "memory admission diagnostics retain",
            "session manager load clones preserve",
            "standalone numeric result ABI",
            "standalone raster embedding control",
            "encoded reader ABI enforces resolved model capabilities",
            "linked generator validates concrete MIME and decoded pixels",
            "standalone prompt cache detaches resource observer before owner teardown",
            "standalone inference keep alive parses compound durations and zero",
            "standalone preload bridge preserves A4B residency controls",
            "standalone data directory does not change the default models directory",
            "standalone linked inference ABI validates the supported function-table prefix",
            "linked rerank documents become server content parts with attachment references",
            "linked embedding groups retain one ordered input and borrowed media",
            "linked embedding large image parity across public and grouped inputs",
            "linked embedding audio MIME hints match public and native grouped vectors",
            "document execution manifests retain raw duplex body mode",
            "native checkpoint route manifest preserves binary upload and export streaming",
            "native checkpoint worker upload honors cancellation counts and cumulative ceiling",
        },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024,
    });
    const run_inference_host_tests = b.addRunArtifact(inference_host_tests);
    // Qualification reads external fixture/model paths at execution time.
    // A prior opt-out must never cache a skip over a later live invocation.
    run_inference_host_tests.has_side_effects = true;
    const native_chunk_execution_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = test_imports.runtime.inference_host,
        .filters = &.{"native model chunk executes WAV through provider ABI without probes"},
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024,
    });
    const native_chunk_execution_run = b.addRunArtifact(native_chunk_execution_tests);
    native_chunk_execution_run.has_side_effects = true;
    b.step("inference-native-chunk-execution-test", "Execute native provider input/page/replay with an explicitly supplied real audio model")
        .dependOn(&native_chunk_execution_run.step);
    lib_standalone_runtime_test_step.dependOn(&run_inference_host_tests.step);
    inference_host_test_step.dependOn(&run_inference_host_tests.step);
    // Keep the complete API worker fixture out of the inference-heavy runtime
    // object. Compile this narrow integration slice independently so adding
    // restore coverage does not inflate every standalone runtime test build.
    const standalone_restore_tests = b.addTest(.{
        // Keep this high-memory owner independently addressable by
        // -Dmemory-overrides on single-job qualification hosts.
        .name = "standalone-staged-restore-tests",
        .root_module = standalone_runtime_test_mod,
        .filters = &.{"standalone shared"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = @as(usize, if (target.result.os.tag == .macos) (if (optimize == .debug) 28 else 16) else 7) * 1024 * 1024 * 1024,
    });
    const run_standalone_restore_tests = b.addRunArtifact(standalone_restore_tests);
    run_standalone_restore_tests.addArgs(&.{ "--suite-filter", "standalone shared" });
    b.step("antfly-standalone-staged-restore-test", "Run shared standalone restore authority and mixed import regressions").dependOn(&run_standalone_restore_tests.step);

    const raft_test_step = b.step("antfly-raft-test", "Run raft integration unit tests");
    raft_test_step.dependOn(&frame_run.step);
    raft_test_step.dependOn(&run_raft_unit_tests.step);
    raft_test_step.dependOn(&run_raft_read_gate_tests.step);
    raft_test_step.dependOn(&run_raft_runtime_tests.step);
    raft_test_step.dependOn(&run_raft_restore_tests.step);
    raft_test_step.dependOn(&run_managed_raft_recovery_tests.step);
    raft_test_step.dependOn(&run_raft_library_tests.step);
    raft_test_step.dependOn(&run_raft_ready_continuation_tests.step);
    raft_test_step.dependOn(&run_raft_storage_tests.step);
    raft_test_step.dependOn(&run_raft_transition_runtime_docid_tests.step);

    const raft_runtime_test_step = b.step("antfly-raft-runtime-test", "Run focused managed Raft runtime tests");
    raft_runtime_test_step.dependOn(&run_raft_runtime_tests.step);
    raft_runtime_test_step.dependOn(&run_raft_ready_continuation_tests.step);

    const raft_host_progress_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "raft integration module compiles", "host drops stale inbound", "host queues live snapshot", "persistence completion wake" },
    });
    b.step("antfly-raft-host-progress-test", "Run host progress notification and bounded inbound drain regressions").dependOn(&b.addRunArtifact(raft_host_progress_tests).step);

    const raft_restore_test_step = b.step("antfly-raft-restore-test", "Run focused Raft restore authority and restart tests");
    raft_restore_test_step.dependOn(&run_raft_restore_tests.step);

    const scheduler_bench = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        // Retain the module reachability anchors as well as the workload;
        // otherwise Zig can report passing tests without importing the driver.
        .filters = &.{ "raft integration module compiles", "raft transport module compiles", "http driver module compiles", "http frame driver scheduler workload benchmark" },
    });
    b.step("antfly-http-scheduler-bench", "Measure peer scheduling after node backlogs drain").dependOn(&b.addRunArtifact(scheduler_bench).step);
    const raft_transport_test_step = b.step("antfly-raft-transport-test", "Run raft transport and route reconciliation unit tests");
    raft_transport_test_step.dependOn(&run_raft_transport_tests.step);
    raft_transport_test_step.dependOn(&run_raft_queued_transport_tests.step);

    const server_db_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/server_db_integration_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_imports.configure(b, server_db_test_mod, true);
    const statement_recovery_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        .filters = &.{"transaction recovery never sends a timeline abort"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("statement-recovery-test", "Verify that timeline decisions require ordered recovery").dependOn(&addFilteredTestRunArtifact(b, statement_recovery_tests).step);
    // Graph ownership cleanup moved to the server integration root. Audit
    // selections across both owners so this regression stays in the suite.
    const graph_adapter_filters = &.{"graph ownership cleanup runs on borrowed VoprIo before replicated merge"};
    const graph_adapter_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        // The native macOS Debug integration root peaks at 10.94 GB.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 12 else 10) * 1024 * 1024 * 1024,
        .filters = graph_adapter_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_support.zig").addOwnerTestRuns(b, run_vopr_runtime_adapter_tests, &.{
        .{ .artifact = vopr_runtime_adapter_tests, .filters = vopr_runtime_adapter_filters },
        .{ .artifact = graph_adapter_tests, .filters = graph_adapter_filters },
    }, &.{});
    const local_recovery_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        .filters = &.{"local transaction recovery"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const completion_recovery_maintenance_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        .filters = &.{ "transaction recovery completion", "transaction recovery never presumes abort", "transaction recovery delegates stale coordinator", "replicated recovery is coordinator-owned" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("completion-recovery-maintenance-test", "Verify retained completion scheduling and preserve legacy maintenance").dependOn(&addFilteredTestRunArtifact(b, completion_recovery_maintenance_tests).step);
    b.step("antfly-local-transaction-recovery-test", "Run local transaction recovery regressions").dependOn(&addFilteredTestRunArtifact(b, local_recovery_tests).step);
    const server_db_filters = [_][]const u8{ "storage.server_db_integration_test.", "storage.server_transaction_recovery.", "storage.artifact_upload_recovery.", "storage.server_coordinated_ttl.", "storage.server_query_visibility.", "storage.server_document_child_range.", "storage.server_group_metadata.", "api.context_host." };
    const server_db_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        .filters = &server_db_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_server_db_tests = addCuratedTestRunArtifact(b, server_db_tests, &server_db_filters);
    // Recovery and replicated-commit fixtures live in the server test root.
    // Keep them in the DB transaction gate through their actual owner module.
    run_lib_db_txn_tests.step.dependOn(&run_server_db_tests.step);
    b.step("antfly-server-db-test", "Run server ordered apply and transaction recovery integration tests").dependOn(&run_server_db_tests.step);
    // Server integration owns an independent aggregate slice. Do not send a
    // local-root caller filter to it; the dedicated server gate narrows its
    // suite, and the storage gate validates filters across both inventories.
    const run_unit_server_db_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, server_db_tests, &server_db_filters);
    unit_test_step.dependOn(&run_unit_server_db_tests.step);
    @import("../../../build_support/antfly/test_support.zig").addOwnerTestRuns(b, lib_storage_test_step, &.{
        .{ .artifact = lib_storage_tests, .filters = &lib_storage_default_filters },
        .{ .artifact = server_db_tests, .filters = &server_db_filters },
    }, &release_scale_test_filters);

    const raft_storage_test_step = b.step("antfly-raft-storage-test", "Run Raft snapshot artifact storage tests");
    raft_storage_test_step.dependOn(&run_raft_storage_tests.step);

    unit_test_step.dependOn(&run_lib_generating_runtime_tests.step);
    unit_test_step.dependOn(&run_lib_reranking_runtime_tests.step);
    unit_test_step.dependOn(&run_lib_common_tests.step);
    unit_test_step.dependOn(&run_lib_common_config_tests.step);
    unit_test_step.dependOn(&run_lib_preload_model_spec_tests.step);
    unit_test_step.dependOn(&run_lib_common_secrets_tests.step);
    unit_test_step.dependOn(&run_secret_store_abi_tests.step);
    unit_test_step.dependOn(&run_runtime_io_abi_tests.step);
    unit_test_step.dependOn(&run_scan_sink_tests.step);
    unit_test_step.dependOn(&run_shard_ops_tests.step);

    unit_test_step.dependOn(&run_api_http_runtime_tests.step);
    // These sources became shared modules; imported modules do not contribute
    // tests to the facade root. Keep their contracts in the aggregate gate.
    const shared_inference_contract_step = b.step("antfly-inference-contract-test", "Run shared inference work and provider contracts");
    const redirect_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/inference/provider_redirect_test.zig"),
        .target = target,
        .optimize = optimize,
    });
    redirect_test_mod.addImport("httpx", antfly_imports.httpx);
    redirect_test_mod.addImport("google", antfly_imports.google);
    redirect_test_mod.addImport("inference_types", antfly_imports.inference_types);
    redirect_test_mod.addImport("openai", antfly_imports.inference_openai);
    redirect_test_mod.addImport("local", antfly_imports.inference_local);
    redirect_test_mod.addImport("vertex", antfly_imports.inference_vertex);
    redirect_test_mod.addImport("bedrock", antfly_imports.inference_bedrock);
    redirect_test_mod.addImport("list_models", antfly_imports.inference_list_models);
    redirect_test_mod.addImport("capabilities", antfly_imports.inference_remote_capabilities);
    const redirect_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = redirect_test_mod });
    const run_redirect_tests = b.addRunArtifact(redirect_tests);
    b.step("antfly-provider-redirect-test", "Verify inference and discovery never forward credentials or input through redirects")
        .dependOn(&run_redirect_tests.step);
    shared_inference_contract_step.dependOn(&run_redirect_tests.step);
    unit_test_step.dependOn(&run_redirect_tests.step);

    const capability_discovery_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = antfly_imports.inference_remote_capabilities });
    const run_capability_discovery_tests = b.addRunArtifact(capability_discovery_tests);
    b.step("antfly-inference-capability-discovery-test", "Run remote capability discovery and activation contracts").dependOn(&run_capability_discovery_tests.step);
    shared_inference_contract_step.dependOn(&run_capability_discovery_tests.step);
    unit_test_step.dependOn(&run_capability_discovery_tests.step);

    inline for (.{ antfly_imports.cache_budget, antfly_imports.inference_types, antfly_imports.inference_work, antfly_imports.inference_local, antfly_imports.inference_vertex }) |mod| {
        const tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = mod });
        const run = b.addRunArtifact(tests);
        shared_inference_contract_step.dependOn(&run.step);
        unit_test_step.dependOn(&run.step);
        lib_generating_runtime_test_step.dependOn(&run.step);
        if (mod == antfly_imports.inference_local) lib_managed_embedder_test_step.dependOn(&run.step);
    }
    unit_test_step.dependOn(&run_public_limits_tests.step);
    unit_test_step.dependOn(&run_runtime_contract_tests.step);
    unit_test_step.dependOn(&run_query_embedding_cache_tests.step);
    unit_test_step.dependOn(&run_lib_usermgr_tests.step);
    // raft. already discovers the read-gate contracts; retain their focused target.
    unit_test_step.dependOn(&run_usermgr_abi_tests.step);

    unit_test_step.dependOn(&run_embedded_tests.step);
    unit_test_step.dependOn(&run_antfly_embedded_pkg_tests.step);
    unit_test_step.dependOn(&run_capi_tests.step);
    // The storage engine artifact owns Lite native tests; keep lite-native-test focused.
    unit_test_step.dependOn(&run_cmd_tests.step);
    unit_test_step.dependOn(&run_lite_cmd_tests.step);
    unit_test_step.dependOn(&run_unit_introducer_tests.step);
    unit_test_step.dependOn(&run_serverless_tests.step);
    unit_test_step.dependOn(&run_lib_data_runtime_tests.step);
    // Data storage has its own root module, so the root-module `storage.` union
    // cannot discover these split, snapshot, and replica-state contracts. Share
    // the focused artifact with the aggregate to run the curated bucket once.
    unit_test_step.dependOn(&run_lib_data_storage_tests.step);
    unit_test_step.dependOn(&run_lib_api_docid_tests.step);
    unit_test_step.dependOn(&run_lib_db_result_shape_tests.step);
    // The Raft unit artifact owns this transition regression; its focused target remains.
    unit_test_step.dependOn(&run_lib_api_auth_tests.step);
    unit_test_step.dependOn(&run_algebraic_dynamic_template_tests.step);
    unit_test_step.dependOn(&run_api_artifact_reprocess_jobs_tests.step);
    unit_test_step.dependOn(&run_api_restore_jobs_tests.step);
    unit_test_step.dependOn(&run_api_document_runs_tests.step);
    unit_test_step.dependOn(&run_document_runs_protocol_tests.step);
    // The storage support artifact owns portable backup; keep its focused target.
    unit_test_step.dependOn(public_api_parity_step);
    unit_test_step.dependOn(&run_lib_template_tests.step);
    unit_test_step.dependOn(&run_lib_audio_tests.step);
    unit_test_step.dependOn(&run_provider_default_tests.step);
    unit_test_step.dependOn(lib_standalone_runtime_test_step);
    // The aggregate's storage HA shard owns the library tests. Keep only the
    // command-root coverage that the shard cannot discover; `antfly-storage-hot-standby-test` remains
    // available as the convenient focused target containing both artifacts.
    unit_test_step.dependOn(&run_standby_cli_tests.step);
    unit_test_step.dependOn(&run_raft_unit_tests.step);
    // The broad Raft owner excludes transport; its dedicated run owns that
    // namespace in the aggregate while the focused target also tests routes.
    unit_test_step.dependOn(&run_unit_raft_transport_tests.step);
    unit_test_step.dependOn(&run_raft_snapshot_maintenance_vopr_tests.step);
    unit_test_step.dependOn(&run_raft_runtime_tests.step);
    unit_test_step.dependOn(&run_raft_restore_tests.step);
    unit_test_step.dependOn(&run_managed_raft_recovery_tests.step);
    // The standalone Raft library owns the ready-continuation selection.
    // Preserve its focused target without repeating it in the aggregate.

    const storage_vopr_runtime_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/storage_sim_runtime_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureRuntimeContracts(storage_vopr_runtime_test_mod);
    storage_vopr_runtime_test_mod.addImport("storage_engine_errors", antfly_imports.storage_boundary.engine_errors);
    storage_vopr_runtime_test_mod.addImport("antfly_platform", platform_mod);
    storage_vopr_runtime_test_mod.addImport("antfly_hash", hash_mod);
    storage_vopr_runtime_test_mod.addImport("antfly_pdf", pdf_mod);
    const storage_vopr_runtime_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = storage_vopr_runtime_test_mod,
        .filters = &.{ "storage.sim_runtime.", "storage.background_runtime.", "common.maintenance_scheduler." },
    });
    const run_storage_vopr_runtime_tests = b.addRunArtifact(storage_vopr_runtime_tests);
    const storage_vopr_runtime_test_step = b.step("storage-vopr-runtime-test", "Run storage VOPR runtime and modeled-device tests");
    storage_vopr_runtime_test_step.dependOn(&run_storage_vopr_runtime_tests.step);

    const storage_fixture_promote_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/storage_fixture_promote.zig"),
        .target = target,
        .optimize = optimize,
    });
    const fixture_format = b.createModule(.{
        .target = target,
        .optimize = optimize,
        .root_source_file = b.path("pkg/antfly-embedded/src/storage/sim_fixture.zig"),
    });
    storage_fixture_promote_mod.addImport("storage_sim_fixture", fixture_format);
    const storage_fixture_promote = b.addExecutable(.{
        .name = "storage_fixture_promote",
        .root_module = storage_fixture_promote_mod,
    });

    const storage_fixture_promote_step = b.step("storage-fixture-promote", "Build and install storage_fixture_promote");
    storage_fixture_promote_step.dependOn(&b.addInstallArtifact(storage_fixture_promote, .{}).step);

    for ([_]*std.Build.Module{ fixture_format, storage_fixture_promote_mod }) |fixture_mod| {
        const fixture_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = fixture_mod });
        storage_vopr_runtime_test_step.dependOn(&b.addRunArtifact(fixture_tests).step);
    }

    const docstore_test_mod = makeStorageModule(b, "pkg/antfly/src/docstore_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(docstore_test_mod);
    docstore_test_mod.addImport("bloom", bloom_mod);
    docstore_test_mod.addImport("antfly_pdf", pdf_mod);
    docstore_test_mod.addImport("antfly_regex", options.antfly_imports.regex);
    docstore_test_mod.addImport("antfly_schema_openapi", options.antfly_imports.schema_openapi);
    options.antfly_imports.configure(b, docstore_test_mod, true);
    const visibility_tests = b.addTest(.{
        .root_module = docstore_test_mod,
        .filters = &.{"docstore statement timeline"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-statement-apply-test", "Verify durable commit admission, rollback and late resolution")
        .dependOn(&addFilteredTestRunArtifact(b, visibility_tests).step);

    const docstore_unit_tests = b.addTest(.{
        .root_module = docstore_test_mod,
        .filters = &.{ "storage.docstore.", "storage.transactions.", "storage.range_protection." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_docstore_unit_tests = addCuratedTestRunArtifact(b, docstore_unit_tests, &.{ "storage.docstore.", "storage.transactions." });

    const source_plan_native_tests = b.addTest(.{
        .root_module = docstore_test_mod,
        .filters = &.{"docstore source artifact"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_source_plan_native_tests = addFilteredTestRunArtifact(b, source_plan_native_tests);
    b.step("source-plan-native-storage-test", "Verify native artifact abort, reopen, persistent fences and reclamation").dependOn(&run_source_plan_native_tests.step);

    const committed_history_tests = b.addTest(.{
        .root_module = docstore_test_mod,
        .filters = &.{ "docstore committed history", "committed history transaction reservations", "committed history completion admission", "transaction source purpose", "history decision read" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_committed_history_tests = addFilteredTestRunArtifact(b, committed_history_tests);
    const committed_frame_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/storage/committed_frame.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    const run_committed_frame_tests = b.addRunArtifact(committed_frame_tests);
    const source_admission_codec_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = docstore_test_mod,
        .filters = &.{"source admission"},
    });
    const run_source_admission_codec_tests = b.addRunArtifact(source_admission_codec_tests);
    b.step("source-admission-codec-test", "Verify bounded durable source receipts and pending replay fencing").dependOn(&run_source_admission_codec_tests.step);
    unit_test_step.dependOn(&run_source_admission_codec_tests.step);
    unit_test_step.dependOn(&run_source_effects_tests.step);
    unit_test_step.dependOn(&run_source_control_tests.step);
    unit_test_step.dependOn(&run_source_delivery_tests.step);
    unit_test_step.dependOn(&run_source_control_storage_tests.step);
    unit_test_step.dependOn(&run_source_control_service_tests.step);
    const committed_history_step = b.step("docstore-history-test", "Verify atomic committed before/after images, prepared credits and retention");
    committed_history_step.dependOn(&run_committed_history_tests.step);
    committed_history_step.dependOn(&run_committed_frame_tests.step);
    unit_test_step.dependOn(&run_committed_history_tests.step);
    unit_test_step.dependOn(&run_committed_frame_tests.step);

    const docstore_test_step = b.step("docstore-test", "Run storage/docstore unit tests");
    docstore_test_step.dependOn(&run_docstore_unit_tests.step);
    const row_heap_tests = b.addTest(.{
        .root_module = docstore_test_mod,
        .filters = &.{"row heap"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const row_heap_run = addCuratedTestRunArtifact(b, row_heap_tests, &.{"row heap"});
    row_heap_run.addArg("--require-no-skips");
    b.step("docstore-row-heap-test", "Verify physical row placement, pinned reads, collection and cold batch amplification").dependOn(&row_heap_run.step);
    const retained_effects_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "storage.docstore.", "storage.transactions." },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("docstore-retained-effects-test", "Run atomic source row retention, restart, bounds and GC regressions")
        .dependOn(&addCuratedTestRunArtifact(b, retained_effects_tests, &.{"retained"}).step);
    const retained_transaction_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"storage.transactions."},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("docstore-transaction-reservations-test", "Run native transaction prepare, reserved retention and recovery regressions")
        .dependOn(&addFilteredTestRunArtifact(b, retained_transaction_tests).step);
    const transaction_debt_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{ "transaction debt", "postings run compaction", "spill sort incremental" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const transaction_debt_run = addFilteredTestRunArtifact(b, transaction_debt_tests);
    transaction_debt_run.addArg("--require-no-skips");
    b.step("docstore-transaction-debt-test", "Verify epoch-bound atomic transaction debt, bounded legacy reconciliation and invalidation GC")
        .dependOn(&transaction_debt_run.step);

    const vector_payload_bench_mod = makeStorageModule(b, "pkg/antfly/src/vector_payload_bench.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(vector_payload_bench_mod);
    vector_payload_bench_mod.addImport("storage_engine_errors", antfly_imports.storage_boundary.engine_errors);
    vector_payload_bench_mod.addImport("bloom", bloom_mod);
    vector_payload_bench_mod.addImport("antfly_vectorindex", vectorindex_mod);
    vector_payload_bench_mod.addImport("antfly-json", json_mod);
    vector_payload_bench_mod.addImport("structlog", structlog_mod);
    const vector_payload_bench = b.addExecutable(.{ .name = "vector-payload-bench", .root_module = vector_payload_bench_mod });
    const install_vector_payload_bench = b.addInstallArtifact(vector_payload_bench, .{});
    b.step("vector-payload-bench", "Build real-file source payload and hash benchmarks").dependOn(&install_vector_payload_bench.step);

    const vector_payload_test_mod = makeStorageModule(b, "pkg/antfly/src/vector_payload_store_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    vector_payload_test_mod.addImport("antfly_regex", regex_mod);
    vector_payload_test_mod.addImport("antfly_schema_openapi", options.antfly_imports.schema_openapi);
    vector_payload_test_mod.addImport("antfly_test_error_logs", antfly_imports.storage_boundary.test_error_logs);
    antfly_imports.configureRuntimeContracts(vector_payload_test_mod);
    vector_payload_test_mod.addImport("storage_engine_errors", antfly_imports.storage_boundary.engine_errors);
    vector_payload_test_mod.addImport("bloom", bloom_mod);
    vector_payload_test_mod.addImport("antfly_vectorindex", vectorindex_mod);
    vector_payload_test_mod.addImport("antfly-json", json_mod);
    vector_payload_test_mod.addImport("structlog", structlog_mod);
    const vector_payload_tests = b.addTest(.{
        .root_module = vector_payload_test_mod,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .filters = &.{ "source vector payloads", "vector references", "table storage settings", "table storage creation policy" },
    });
    const run_vector_payload_tests = b.addRunArtifact(vector_payload_tests);
    const vector_payload_test_step = b.step("vector-payload-test", "Run source vector payload ownership and recovery tests");
    vector_payload_test_step.dependOn(&run_vector_payload_tests.step);
    // The storage support artifact owns vector payload tests; keep their focused target.

    const native_vector_store_test_mod = makeStorageModule(b, "pkg/antfly/src/native_vector_store_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    native_vector_store_test_mod.addImport("antfly_regex", regex_mod);
    native_vector_store_test_mod.addImport("antfly_schema_openapi", options.antfly_imports.schema_openapi);
    antfly_imports.configureRuntimeContracts(native_vector_store_test_mod);
    native_vector_store_test_mod.addImport("storage_engine_errors", antfly_imports.storage_boundary.engine_errors);
    native_vector_store_test_mod.addImport("antfly_test_error_logs", antfly_imports.storage_boundary.test_error_logs);
    native_vector_store_test_mod.addImport("bloom", bloom_mod);
    native_vector_store_test_mod.addImport("antfly_vectorindex", vectorindex_mod);
    native_vector_store_test_mod.addImport("antfly-json", json_mod);
    native_vector_store_test_mod.addImport("structlog", structlog_mod);
    const cold_storage_tests = b.addTest(.{
        .root_module = native_vector_store_test_mod,
        .filters = &.{ "native atomic write sink", "background collection admission preserves debt", "enrolled vector WAL protects", "enrolled source vector payloads reopen", "incremental vector WAL successor agrees", "source vector payloads background checkpoint starts", "sealed vector WAL recovers multiple extents", "enrolled vector WAL idle publication", "enrolled posting vector WAL idle publication", "source vector payloads published readers and WAL suffix progress", "source vector payloads preparation rechecks eligibility", "vector WAL tail repair unwinds allocation failures", "cold mapped vector blocks validate every shard", "mapped exact batches validate CRC", "storage io reservations", "replay helper", "bounded read workers", "governed read workers", "read dispatch profiling", "projection page cache", "projection page leases", "vector block tiered checkpoints preserve", "source vector payloads checkpoint inventory reuses", "source vector payloads retain online consolidation output", "source vector payloads failed prepare leaves primary unchanged", "source vector payloads recover both outcomes of an ambiguous primary commit", "source vector payloads group commit batches waiting preparations" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, cold_storage_tests, "install-cold-storage-tests", "Install cold storage and WAL recovery tests for a matched host", "cold-storage-tests");
    b.step("antfly-cold-storage-test", "Check sealed WAL recovery and foreground writes during checkpoint staging")
        .dependOn(&addFilteredTestRunArtifact(b, cold_storage_tests).step);
    const retained_split_bench = b.addTest(.{
        .root_module = native_vector_store_test_mod,
        .filters = &.{"retained split matrix native lookup benchmark"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, retained_split_bench, "install-retained-split-bench", "Install read-only retained vector split lookup benchmark", "retained-split-bench");
    const checkpoint_bench = b.addTest(.{
        .root_module = native_vector_store_test_mod,
        .filters = &.{ "source checkpoint foreground write latency benchmark", "durable passage writes during vector reads benchmark", "cold mapped exact candidate latency benchmark", "cold posting directory traversal benchmark" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, checkpoint_bench, "install-source-vector-checkpoint-bench", "Install Linux source checkpoint latency benchmark", "source-vector-checkpoint-bench");
    const native_vector_store_tests = b.addTest(.{
        .root_module = native_vector_store_test_mod,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        // Select physical stores here. The catalog's WAL publication tests
        // need the DB owner and its resolver and vector dependencies.
        .filters = &.{ "storage.vector_block_store", "storage.vector_wal_view", "enrolled posting vector WAL", "vector block member binding", "native compaction", "sealed vector", "empty vector authority", "owned staged base", "cold projection workers", "source vector payloads adaptive", "source vector payloads detached", "enrolled source vector payloads", "source vector payloads physical inventory" },
    });
    const run_native_vector_store_tests = b.addRunArtifact(native_vector_store_tests);
    const native_vector_store_test_step = b.step("vector-block-store-test", "Run native vector segment publication and recovery tests");
    native_vector_store_test_step.dependOn(&run_native_vector_store_tests.step);
    const vector_fd_tests = b.addTest(.{
        .root_module = native_vector_store_test_mod,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .filters = &.{"vector block mapped descriptors"},
    });
    b.step("vector-block-fd-test", "Qualify mapped vector descriptor admission and generation leases").dependOn(&b.addRunArtifact(vector_fd_tests).step);
    @import("../../../build_support/antfly/test_partitions.zig").installLocalArtifact(b, vector_fd_tests, "install-vector-block-fd-tests", "Install descriptor qualification for isolated low-RLIMIT children", "vector-block-fd-tests");
    const shard_test_mod = makeStorageModule(b, "pkg/antfly/src/shard_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(shard_test_mod);
    shard_test_mod.addImport("antfly-json", json_mod);
    shard_test_mod.addImport("antfly_regex", regex_mod);
    shard_test_mod.addImport("antfly_schema_openapi", options.antfly_imports.schema_openapi);
    shard_test_mod.addImport("storage_engine_errors", antfly_imports.storage_boundary.engine_errors);
    shard_test_mod.addImport("bloom", bloom_mod);
    const shard_unit_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = shard_test_mod,
        // The local test partition uses the entire embedded source catalog.
        // Keep this storage target confined to the shard implementation.
        .filters = &.{"storage.shard.test."},
    });
    const run_shard_unit_tests = b.addRunArtifact(shard_unit_tests);

    const shard_test_step = b.step("shard-test", "Run storage/shard unit tests");
    shard_test_step.dependOn(&run_shard_unit_tests.step);

    const wal_test_mod = makeStorageModule(b, "pkg/antfly/src/wal_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(wal_test_mod);
    wal_test_mod.addImport("bloom", bloom_mod);
    wal_test_mod.addImport("structlog", structlog_mod);
    wal_test_mod.addImport("vopr", vopr_mod);
    wal_test_mod.addImport("antfly_pdf", pdf_mod);
    wal_test_mod.addImport("antfly_regex", options.antfly_imports.regex);
    wal_test_mod.addImport("antfly_schema_openapi", options.antfly_imports.schema_openapi);
    options.antfly_imports.configure(b, wal_test_mod, true);
    const wal_unit_tests = b.addTest(.{
        .root_module = wal_test_mod,
        .filters = &.{"wal"},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_wal_unit_tests = b.addRunArtifact(wal_unit_tests);

    const wal_test_step = b.step("wal-test", "Run storage/wal unit tests");
    wal_test_step.dependOn(&run_wal_unit_tests.step);

    const wal_workload_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = wal_test_mod,
        .filters = &.{"wal sim"},
    });
    const run_wal_workload_tests = addFilteredTestRunArtifact(b, wal_workload_tests);
    const wal_workload_test_step = b.step("wal-workload-test", "Run only the legacy WAL randomized workload tests");
    wal_workload_test_step.dependOn(&run_wal_workload_tests.step);

    const wal_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = wal_test_mod,
        .filters = &.{
            "wal group commit uses injected virtual clock",
            "wal can reopen on modeled storage device",
            "wal modeled storage survives crash before close after acknowledged append",
            "modeled device exposes torn writes and acknowledged dropped syncs",
            "wal modeled replay runner uses virtual storage and time",
            "wal modeled crash runner preserves acknowledged public append",
            "wal modeled VOPR campaign stays green",
            "modeled WAL campaign records and exactly replays VOPR traces",
            "modeled WAL VOPR classifies injected write and sync outcomes",
            "modeled WAL VOPR constrains partial-write and dropped-sync recovery outcomes",
            "wal modeled replay fixtures stay green",
            "wal modeled crash fixtures stay green",
            "wal modeled commit backend completion uses scheduled virtual time",
            "wal modeled storage commit delay uses injected virtual clock",
        },
    });
    const run_wal_vopr_tests = addFilteredTestRunArtifact(b, wal_vopr_tests);
    const wal_vopr_test_step = b.step("wal-vopr-test", "Run WAL modeled-time VOPR smoke tests");
    wal_vopr_test_step.dependOn(&run_wal_vopr_tests.step);

    const wal_replay_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = wal_test_mod,
        .filters = &.{"wal replay fixtures stay green"},
    });
    const run_wal_replay_tests = addFilteredTestRunArtifact(b, wal_replay_tests);
    const wal_replay_step = b.step("wal-replay-fixtures", "Run only the WAL replay fixture tests");
    wal_replay_step.dependOn(&run_wal_replay_tests.step);

    const storage_soak_build_options = @import("../../../build_support/embedded/storage.zig").makeRootBuildOptions(b, true, false, true, false, false);
    var storage_soak_imports = antfly_imports;
    storage_soak_imports.build_options = storage_soak_build_options;
    const wal_soak_test_mod = makeStorageModule(b, "pkg/antfly/src/wal_test_root.zig", target, optimize, storage_soak_build_options, platform_mod, hash_mod);
    storage_soak_imports.configure(b, wal_soak_test_mod, true);
    wal_soak_test_mod.addImport("bloom", bloom_mod);
    wal_soak_test_mod.addImport("vopr", vopr_mod);
    const wal_soak_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = wal_soak_test_mod,
        .filters = &.{"wal sim soak stays green"},
    });
    const run_wal_soak_tests = addFilteredTestRunArtifact(b, wal_soak_tests);
    const wal_soak_step = b.step("wal-workload-soak", "Run only the legacy WAL randomized workload soak");
    wal_soak_step.dependOn(&run_wal_soak_tests.step);

    const storage_workload_soak_step = b.step("storage-workload-soak", "Run the WAL and persistent-index randomized workload soaks");
    storage_workload_soak_step.dependOn(&run_wal_soak_tests.step);

    const persistent_test_mod = makeStorageModule(b, "pkg/antfly/src/persistent_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(persistent_test_mod);
    persistent_test_mod.addImport("antfly_pdf", pdf_mod);
    persistent_test_mod.addImport("bloom", bloom_mod);
    persistent_test_mod.addImport("antfly_pdf", pdf_mod);
    persistent_test_mod.addImport("antfly_fst", fst_mod);
    persistent_test_mod.addImport("antfly_regex", regex_mod);
    persistent_test_mod.addImport("antfly_vector", vector_mod);
    persistent_test_mod.addImport("antfly_vectorindex", vectorindex_mod);
    persistent_test_mod.addImport("antfly_reranking", reranking_mod);
    persistent_test_mod.addImport("structlog", structlog_mod);
    persistent_test_mod.addImport("vopr", vopr_mod);
    options.antfly_imports.configure(b, persistent_test_mod, true);
    const persistent_rebuild_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_test_mod,
        .filters = &.{"persistent rebuild page"},
    });
    const persistent_rebuild_run = addFilteredTestRunArtifact(b, persistent_rebuild_tests);
    b.step("persistent-rebuild-page-test", "Run atomic rebuild page regressions and optional scaling benchmark").dependOn(&persistent_rebuild_run.step);

    const lite_persistent_artifact_tests = b.addTest(.{
        .root_module = persistent_test_mod,
        .filters = &.{
            "lite persistent mapped",
            "native segment publication admits writer and mmap before creating output",
            "native sink publication admits writer and mmap before invoking builder",
            "persistent index snapshots use mapped segment files",
            "persistent index sink builder",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-persistent-artifact-test", "Verify streaming Lite segment publication, merge, recovery and snapshot ownership")
        .dependOn(&b.addRunArtifact(lite_persistent_artifact_tests).step);

    const persistent_unit_tests = b.addTest(.{
        .root_module = persistent_test_mod,
        .filters = &.{"storage.persistent."},
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_persistent_unit_tests = addFilteredTestRunArtifactWithRuntimeFilters(b, persistent_unit_tests, selectTestFilters(b, &.{}));

    const persistent_test_step = b.step("persistent-test", "Run storage/persistent unit tests");
    persistent_test_step.dependOn(&run_persistent_unit_tests.step);

    const persistent_delete_regression_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_test_mod,
        .filters = &.{
            "deleteById removes every live duplicate across historical segments",
            "tracked multi-segment deletion can roll back before persistence",
            "persistent index preserves deletion of repeated document versions across reopen",
        },
    });
    const run_persistent_delete_regression_tests = addFilteredTestRunArtifact(b, persistent_delete_regression_tests);
    const persistent_delete_regression_step = b.step("persistent-delete-regression-test", "Run atomic multi-segment deletion regressions");
    persistent_delete_regression_step.dependOn(&run_persistent_delete_regression_tests.step);

    const persistent_workload_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_test_mod,
        .filters = &.{"persistent sim workloads stay green"},
    });
    const run_persistent_workload_tests = addFilteredTestRunArtifact(b, persistent_workload_tests);
    const persistent_workload_step = b.step("persistent-workload-test", "Run only the legacy persistent randomized workload tests");
    persistent_workload_step.dependOn(&run_persistent_workload_tests.step);

    const persistent_replay_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_test_mod,
        .filters = &.{"persistent replay fixtures stay green"},
    });
    const run_persistent_replay_tests = addFilteredTestRunArtifact(b, persistent_replay_tests);
    const persistent_replay_step = b.step("persistent-replay-fixtures", "Run only the persistent replay fixture tests");
    persistent_replay_step.dependOn(&run_persistent_replay_tests.step);

    const persistent_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_test_mod,
        .filters = &.{
            "persistent modeled replay fixtures stay green",
            "persistent modeled sim workload stays green",
            "persistent modeled full-text compaction publish faults stay green",
            "persistent VOPR",
        },
    });
    const run_persistent_vopr_tests = addFilteredTestRunArtifact(b, persistent_vopr_tests);
    const persistent_vopr_step = b.step("persistent-vopr-test", "Run persistent modeled-storage VOPR smoke tests");
    persistent_vopr_step.dependOn(&run_persistent_vopr_tests.step);

    const persistent_soak_test_mod = makeStorageModule(b, "pkg/antfly/src/persistent_test_root.zig", target, optimize, storage_soak_build_options, platform_mod, hash_mod);
    storage_soak_imports.configure(b, persistent_soak_test_mod, true);
    persistent_soak_test_mod.addImport("bloom", bloom_mod);
    persistent_soak_test_mod.addImport("antfly_fst", fst_mod);
    persistent_soak_test_mod.addImport("antfly_regex", regex_mod);
    persistent_soak_test_mod.addImport("antfly_vector", vector_mod);
    persistent_soak_test_mod.addImport("antfly_vectorindex", vectorindex_mod);
    persistent_soak_test_mod.addImport("antfly_reranking", reranking_mod);
    const persistent_soak_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = persistent_soak_test_mod,
        .filters = &.{"persistent sim soak stays green"},
    });
    const run_persistent_soak_tests = addFilteredTestRunArtifact(b, persistent_soak_tests);
    const persistent_soak_step = b.step("persistent-workload-soak", "Run only the legacy persistent randomized workload soak");
    persistent_soak_step.dependOn(&run_persistent_soak_tests.step);

    storage_workload_soak_step.dependOn(&run_persistent_soak_tests.step);

    const index_manager_test_mod = makeStorageModule(b, "pkg/antfly/src/index_manager_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    // These implementation fixtures use the same dependency composition as
    // the other DB test roots. A hand-maintained subset silently falls behind
    // whenever production code gains a named import or changes source owners.
    antfly_imports.configure(b, index_manager_test_mod, true);
    antfly_imports.storage_boundary.configureSources(index_manager_test_mod, false, false);
    index_manager_test_mod.addImport("vopr", vopr_mod);
    const index_manager_filters = [_][]const u8{
        "storage.db.catalog.index_manager.",
        "storage.index_manager_vopr.",
    };
    const index_manager_unit_tests = b.addTest(.{
        .root_module = index_manager_test_mod,
        .filters = selectTestFilters(b, &index_manager_filters),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_index_manager_unit_tests = addFilteredTestRunArtifact(b, index_manager_unit_tests);

    const index_manager_test_step = b.step("index-manager-test", "Run storage/db/catalog/index_manager unit tests");
    index_manager_test_step.dependOn(&run_index_manager_unit_tests.step);

    const index_manager_resource_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_manager_test_mod,
        .filters = &.{"text merge resource manager accounts pending bytes and active buffers"},
    });
    const run_index_manager_resource_tests = addFilteredTestRunArtifact(b, index_manager_resource_tests);
    const index_manager_resource_step = b.step("index-manager-resource-test", "Run index manager resource-manager accounting tests");
    index_manager_resource_step.dependOn(&run_index_manager_resource_tests.step);

    const index_manager_workload_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_manager_test_mod,
        .filters = &.{"index manager sim workloads stay green"},
    });
    const run_index_manager_workload_tests = addFilteredTestRunArtifact(b, index_manager_workload_tests);
    const index_manager_workload_step = b.step("index-manager-workload-test", "Run only the legacy index-manager randomized workload tests");
    index_manager_workload_step.dependOn(&run_index_manager_workload_tests.step);

    const index_manager_replay_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_manager_test_mod,
        .filters = &.{"index manager replay fixtures stay green"},
    });
    const run_index_manager_replay_tests = addFilteredTestRunArtifact(b, index_manager_replay_tests);
    const index_manager_replay_step = b.step("index-manager-replay-fixtures", "Run only the index manager replay fixture tests");
    index_manager_replay_step.dependOn(&run_index_manager_replay_tests.step);

    const index_manager_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = index_manager_test_mod,
        .filters = &.{
            "index manager modeled replay fixtures stay green",
            "index manager modeled crash fixtures stay green",
            "index manager VOPR",
        },
    });
    const run_index_manager_vopr_tests = addFilteredTestRunArtifact(b, index_manager_vopr_tests);
    const index_manager_vopr_step = b.step("index-manager-vopr-test", "Run index manager modeled-storage VOPR smoke tests");
    index_manager_vopr_step.dependOn(&run_index_manager_vopr_tests.step);

    const db_test_mod = makeStorageModule(b, "pkg/antfly/src/db_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    const statement_admission_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "storage.db snapshot admission",
            "published text query pins no readers after admission timeout or cancellation",
            "published text query pins highlight source on Lite",
            "published text query pins highlight source on LSM",
            "logical query primary lexical planning takes one analysis lease",
            "text search pins ranking and filter analysis before replay closes admission",
            "text search pins no secondary analyzer for empty or stored parent predicates",
            "text stats use postings when segment source is omitted",
            "match_all native doc values sort streams candidates without exact candidate cap",
            "statement replay resumes after prolonged storage capacity pressure",
            "issue1015 issue1431 full-text capacity pressure",
            "issue-lwa-maint-cap derived worker gives up after a persistent OutcomeUnknown",
            "lsm physical usage ",
            "lsm writer mutations avoid backend acquisition",
            "lsm writers finish bulk mode once",
            "lsm publication keeps candidate charged",
            "lsm remaining wins writer cursors pin base",
            "lsm monotone ",
            "lsm merge cursor ",
            "lsm length-only forward cursor uses spilled lengths",
            "io threaded replay keeps the target sampled",
            "io threaded replay advances without delay under foreground demand",
            "source vector payloads published readers and WAL suffix progress obey extent limits",
            "io threaded forced persist errors",
            "io threaded visibility waits ",
            "db apply fences wait through their borrowed runtime without pinning a busy progress writer",
            "db split prepare and finalize produce destination shard and trim parent range",
            "db split prepare and finalize work with durable lsm primary backend",
            "issue1015 visibility truncation timeouts",
            "issue1015 durable idle cleanup",
            "io threaded dense completion yields a durable prefix",
            "db dense checkpoint persistence serializes with index apply",
            "lsm backend ordered late publication",
            "lsm backend physical retirement",
            "lsm backend refreshes stale cached run state",
            "lsm backend active reader survives obsolete cache eviction",
            "lsm local source eviction",
            "lsm local decoded block borrowing",
            "lsm backend sealed idle window",
            "lsm backend recovery replay flushes incrementally",
            "storage io reservations cancel queued search",
            "apply rw lock VOPR ordered worker",
            "published text query pins documents during concurrent replacement",
            "published text query pins documents across filter resolution and partial replay",
            "published text query pins multiple text indexes",
            "published text query pins multiple vector lists",
            "published text query pins aggregation rows",
            "published text query pins artifact source and parent scope",
            "published text query pins multiple chunks and parent scope",
            "published text query pins standalone multiple vector lists",
            "docstore read and statement forks each retain one private session with the pinned payload policy",
            "statement repair ",
            "db portable restore cancellation ",
            "db restore dense rebuild publishes mixed progress ",
            "db restore owner converges rediscovered dense projection intent",
            "catchUpIndex rechecks cancellation ",
            "catchUpIndex refuses to open an apply window after its deadline",
            "algebraic storage accounting reuses transaction reads for updates",
            "algebraic index rebuilds materialized expression cache from aggregate materialization",
            "algebraic index executes proven docfact bucket fold tensor program",
            "algebraic detached readers count concurrent rejected tensor proofs once",
            "db explicit doc-id filter resolution honors identity generation",
            "db resolved doc filter normalizes doc keys before composing native ids",
            "algebraic diagnostics skip contended apply and own mutable strings",
            "algebraic planner status keeps cardinality estimates wider than a wasm32 address",
            "catalog timings admit only complete nested durations",
            "execution separates queue and disjoint page costs across repair yields",
            "execution separates queue and coordinator policy from worker and fold time",
            "execution separates queue and retains correlatable slow events on profile overflow",
            "scan profiling separates elapsed and same thread CPU",
            "history preflight pairs the latest completion with its own attempts",
            "worker IO counters measure span deltas across wrap",
            "time series RFC3339 fields ",
            "datetime shared contract ",
            "time series projected ",
            "projected root fields ",
            "paired row filters share one projection for exact ranges and exclusions",
            "time series pinned pending ",
            "time series pinned replay ",
            "time series pinned scalar coverage ",
            "time series pinned numeric ",
            "dense query bundle ",
            "db ordered timeline merge ",
            "ordered artifact inventory authored ",
            "db ordered timeline grouped ",
            "db ordered timeline SQL ",
            "statement lock denials ",
            "db ordered timeline client receipts",
            "db standalone client receipt",
            "storage.hot_standby client receipt",
            "storage.hot_standby client marker",
            "storage.hot_standby a later pending apply",
            "storage.hot_standby durable outbox codec",
            "storage.hot_standby durable outbox binds",
            "storage.hot_standby normalizes client receipts",
            "mutation admission preserves original",
            "mutation admission binds replay",
            "mutation admission resolves sealed",
            "db ordered timeline rejects legacy publication ",
            "db ordered timeline DAG ",
            "db graph transaction effects atomically recover",
            "db graph schema NONE protected prepare",
            "db DAG catalog activation ",
            "repair shadow cleanup ",
            "db replay truncation waits for repair pins",
            "db repair replay pin ",
            "WS5 DocStore serviceRetirement",
            "WS5 serviceRetirement",
            "directory LEANN statement pin ",
            "db dense and sparse vector searches apply stored symbolic filters before final paging",
            "db dense stored symbolic filter candidate window covers offset pagination",
            "db dense algebraic doc facts feed native dense and sparse symbolic filters",
            "db sparse vector index routes knn search",
            "LEANN statement reader ",
            "rebuild state ",
            "privacy rebuild cursor ",
            "ordered artifact inventory completion checkpoint ",
            "ordered artifact inventory sparse projection ",
            "ordered artifact inventory generated sparse projection ",
            "statement reader ordered context work ",
            "stamped context effects ",
            "db algebraic relational replay materializes typed rows and preserves document replay across cold owners",
            "cold algebraic schema reconciliation shares unchanged catalog",
            "db query capture yields ",
            "db query capture per-index distances gate votes and grouped evidence before fusion",
            "db lookup includes filtered relational fields from the logical row",
            "db lookup includes primary and derived fields from one pinned revision",
            "db lookup includes filtered virtual PDF page fields without a physical primary",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const statement_admission_run = addFilteredTestRunArtifact(b, statement_admission_tests);
    statement_admission_run.addArg("--require-no-skips");
    b.step("statement-admission-test", "Verify logical and physical snapshot exclusion")
        .dependOn(&statement_admission_run.step);

    const tables_test_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/document_tables_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureEmbedded(b, tables_test_module, true);
    const tabular_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = tables_test_module,
        .filters = &.{ "document extraction extracts xlsx", "document table publication", "ordered artifact inventory typed unit payload", "retained OCR backfill", "OCR sampling persisted v5", "page repair", "partial PDF review", "partial generation grounds", "recovery model requires immutable reader pins", "remote fetch classification" },
    });
    b.step("antfly-document-tables-test", "Verify native structured tables and authenticated unit publication")
        .dependOn(&b.addRunArtifact(tabular_tests).step);
    const document_quality_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "db minimum chunk content", "db document quality policy", "enrichment chunker omits short text" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const quality_step = b.step("antfly-document-quality-test", "Verify extraction filtering, provider parity and stale text/vector retirement");
    quality_step.dependOn(&addFilteredTestRunArtifact(b, document_quality_tests).step);
    const quality_host_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = test_imports.runtime.inference_host,
        .filters = &.{"standalone chunk minimum content"},
    });
    quality_step.dependOn(&b.addRunArtifact(quality_host_tests).step);
    const graph_admission_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = selectTestFilters(b, &.{
            "prepared pattern filters",
            "graph legacy ordinal batches bound resolver calls and preserve membership",
            "graph predicate cache clones outside locks and pins evicted membership",
            "graph predicate cache shares process admission across pinned generations and indexes",
            "graph predicate cache declines unmanaged and soft-pressure admission",
            "db graph analyzed admission intersects resolved row permissions",
            "db graph indexed admission reuses compressed membership and honors cancellation and memory",
            "db graph search filters result nodes and hidden traversal intermediates",
            "db graph shortest path searches through admitted alternatives",
        }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("graph-admission-test", "Verify indexed graph predicates, row permissions and denied intermediates")
        .dependOn(&addFilteredTestRunArtifact(b, graph_admission_tests).step);
    // Use the local owner constructor and keep ordered application in the
    // server adapter; broad DB fixtures still need the shared storage imports.
    antfly_imports.configureEmbedded(b, db_test_mod, true);
    antfly_imports.storage_boundary.configureSources(db_test_mod, false, false);
    db_test_mod.addImport("runtime_failure_abi", antfly_imports.storage_boundary.failure);
    db_test_mod.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
    db_test_mod.addImport("antfly_cancellation", antfly_imports.cancellation);
    db_test_mod.addImport("antfly_template_content", antfly_imports.template_content);
    db_test_mod.addImport("antfly_runtime_fs", antfly_imports.runtime_fs);
    db_test_mod.addImport("antfly_cache_budget", antfly_imports.cache_budget);
    db_test_mod.addImport("antfly_inference_execution_context", antfly_imports.inference_execution_context);
    db_test_mod.addImport("antfly_inference_work", antfly_imports.inference_work);
    db_test_mod.addImport("antfly_sparse_embedding", antfly_imports.sparse_embedding);
    // Catalog recovery can construct the same managed enrichment runtime as
    // normal writes. Share its provider types and owned credential lifetime.
    db_test_mod.addImport("antfly_transcribing", antfly_imports.transcribing);
    db_test_mod.addImport("vopr", vopr_mod);

    // Compile the query wire contract under its existing named module owner.
    // Importing its source into the broad catalog would give the file two
    // owners anywhere a storage client also imports local_query_abi.
    const local_query_contract_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "local-query-abi-tests",
        .root_module = antfly_imports.storage_boundary.query,
    });
    const run_local_query_contract_tests = addFilteredTestRunArtifact(b, local_query_contract_tests);
    b.step("local-query-abi-test", "Validate local-query capability contracts under their owning module")
        .dependOn(&run_local_query_contract_tests.step);
    unit_test_step.dependOn(&run_local_query_contract_tests.step);

    const kernel_owner_abi_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .name = "storage-kernel-owner-abi-tests",
        .root_module = antfly_imports.storage_boundary.owner,
    });
    const run_kernel_owner_abi_tests = addFilteredTestRunArtifact(b, kernel_owner_abi_tests);
    b.step("storage-kernel-owner-abi-test", "Validate wire ordinals through the storage owner ABI module")
        .dependOn(&run_kernel_owner_abi_tests.step);
    unit_test_step.dependOn(&run_kernel_owner_abi_tests.step);

    const opaque_read_session_step = b.step("opaque-read-session-test", "Run source and independently compiled statement and read-session lifetime regressions");
    if (b.top_level_steps.get("opaque-read-session-abi-integration-test")) |integration|
        opaque_read_session_step.dependOn(&integration.step);

    const mutation_resource_frame_tests = b.addTest(.{
        .name = "mutation-resource-frame-tests",
        .root_module = db_test_mod,
        .max_rss = @import("runtime_memory.zig").testCompileMaxRss("mutation-resource-frame-tests", b.graph.host.result, target.result, optimize, @as(usize, if (target.result.os.tag == .macos) 12 else 8) * 1024 * 1024 * 1024),
        .filters = &.{"prepared commit disposition"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("mutation-resource-frame-test", "Verify committed disposition, partial preparation cleanup and durable replay")
        .dependOn(&addFilteredTestRunArtifact(b, mutation_resource_frame_tests).step);

    const db_split_workload_default_filters = [_][]const u8{
        "db split sim default workload stays green",
        "db split sim reopen-heavy workload stays green",
    };
    const db_split_workload_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = selectTestFilters(b, &db_split_workload_default_filters),
    });
    const run_db_split_workload_tests = addFilteredTestRunArtifact(b, db_split_workload_tests);
    const db_split_workload_step = b.step("db-split-workload-test", "Run only the legacy DB split randomized workload tests");
    db_split_workload_step.dependOn(&run_db_split_workload_tests.step);

    const db_split_vopr_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        // Measured 7,966,248,960 bytes on ARM64 Linux, including 10% headroom at 9 GiB.
        .max_rss = if (stripped_native_arm64_linux_debug) 9 * 1024 * 1024 * 1024 else 0,
        .root_module = db_test_mod,
        .filters = &.{
            "db split modeled replay fixtures stay green",
            "db split modeled sim workloads stay green",
            "DB split VOPR",
        },
    });
    const run_db_split_vopr_tests = addFilteredTestRunArtifact(b, db_split_vopr_tests);
    const db_split_vopr_step = b.step("antfly-storage-db-split-vopr-test", "Run only the DB split modeled-storage replay fixture tests");
    db_split_vopr_step.dependOn(&run_db_split_vopr_tests.step);

    const storage_workload_test_step = b.step("storage-workload-test", "Run legacy deterministic storage workloads that still use real storage I/O");
    storage_workload_test_step.dependOn(&run_wal_workload_tests.step);
    storage_workload_test_step.dependOn(&run_persistent_workload_tests.step);
    storage_workload_test_step.dependOn(&run_index_manager_workload_tests.step);

    const storage_vopr_step = b.step("storage-vopr-test", "Run deterministic storage modeled-time/model-I/O VOPR checks");
    storage_vopr_step.dependOn(storage_vopr_runtime_test_step);
    storage_vopr_step.dependOn(&run_lib_lsm_vopr_tests.step);
    storage_vopr_step.dependOn(&run_wal_vopr_tests.step);
    storage_vopr_step.dependOn(&run_persistent_vopr_tests.step);
    storage_vopr_step.dependOn(&run_index_manager_vopr_tests.step);
    storage_vopr_step.dependOn(&run_db_split_vopr_tests.step);
    vopr_test_step.dependOn(storage_vopr_step);
    chaos_test_step.dependOn(storage_vopr_step);

    const graph_metric_unit_filters = [_][]const u8{
        "graph predicate cache clones outside locks and pins evicted membership",
        "graph predicate cache shares process admission across pinned generations and indexes",
        "graph predicate cache declines unmanaged and soft-pressure admission",
        "graph legacy ordinal batches bound resolver calls and preserve membership",
        "db graph analyzed admission intersects resolved row permissions",
        "db graph indexed admission reuses compressed membership and honors cancellation and memory",
        "graph committed intents survive canceled durability fences",
        "graph.query.",
        "prefix-only pattern hops run without a document evaluator",
        "batch prefix filtering bypasses document evaluation and query filters fail explicitly",
        "index maintenance VOPR regression exact replay",
        // This bounded smoke shares the storage compilation with its unit coverage.
        "db graph metric runtime background coordinator and worker pool loops publish pagerank",
        "graph maintenance",
        "graph metric tree batch validation",
        "graph rebuildReverseFromOwnedOutgoingEdges",
        "db graph reverse rebuild resumes after interrupted reopen",
        "graph metric sorted batch presence",
        "db reverse graph probe rejects a deleted or replaced index incarnation",
        "graph pagerank planned scan page writes durable out-degree intermediates",
        "graph pagerank contribution and reduce pages resume",
        "graph pagerank later iteration pages resume",
        "graph pagerank convergence page reclaim",
        "graph eigenvector contribution and reduce pages resume",
        "graph eigenvector convergence page reclaim",
        "graph hits contribution and reduce pages resume",
        "graph hits hub contribution and hub reduce pages resume",
        "graph hits convergence page reclaim",
        "graph metric runtime config rejects",
        "graph metric runtime role gates apply",
        "graph metric runtime worker pool identity",
        "graph metric runtime boundary tick",
        "graph metric runtime retirement",
        "ownership state tracks lease takeover and loss",
        "ownership state renews only at the cached renewal deadline",
        "lease release preserves tenure fencing across owner ID reuse",
        "graph metric query shape bounds clauses and unique dependencies",
        "graph metric staged",
        "borrowed graph metric names do not allocate per node",
        "graph metric column selection retains deterministic bounded top k",
        "graph metric shared column application is allocation-failure safe",
        "graph metric stable row materialization moves nodes once and is allocation-failure safe",
        "graph metric order and filter dependencies attach status without projection",
        "graph metric order and filter apply max results after metric processing",
        "shortest path metric filtering evaluates the complete bounded candidate set",
        "pattern metric filtering evaluates matches beyond the response limit",
        "graph both direction emits one physical self loop and preserves reciprocal edges",
        "graph durable writes reject invalid edge types before mutation",
        "graph bounded adjacency pages preserve order and fail before budget overflow",
        "graph edge encoding round-trip",
        "graph metric reverse edge parser borrows ordinary keys and owns escaped components",
        "graph storage rejects non-finite edge weights",
        "graph metric metadata preserves score epoch input and decodes v3",
        "graph metric edge filter equality and fingerprint treat types as set",
        "graph metric rebuild at unchanged edge generation publishes an isolated score epoch",
        "graph metric native rank index retains only the supported top-k prefix",
        "graph degree scan attempt adoption resumes in bounded pages",
        "graph degree scan page reclaim recomputes without double counting partials",
        "graph degree large-build summary counts filtered materialization without coordinator scan",
        "graph metric large-build summary",
        "graph metric vector chunks",
        "graph metric ordinal",
        "graph metric membership",
        "graph metric shared topology",
        "topology receipts",
        "graph metric edge scan",
        "graph metric consumer barrier",
        "ordinal blocks",
        "graph degree planned build honors edge filter during scan page execution",
        "graph metric filtered",
        "graph metric coalesced global counters",
        "graph metric partition spans remain balanced at production cardinality",
        "graph metric partition census",
        "partition census owns bounded checkpoints",
        "runtime store erases concrete single-namespace store handles",
        "failed commit keeps erased write handle abortable",
        "graph metric floating page aggregates are deterministic across adoption order",
        "graph metric column snapshots preserve order across chunks and reject stale reads before scores",
        "graph metric physical score reads",
        "graph metric status exposes queued and active local build lease",
        "graph metric coordinator reports expired exhausted page lease",
        "graph planned metric build retires a superseded generation without poisoning newer work",
        "graph pagerank planned build publishes scores matching local runner",
        "graph pagerank warm rebuild normalizes changed node sets across summary pages",
        "graph metric execution epoch fences old jobs without hiding published scores",
        "graph pagerank reclaimed contribution and reduce pages overwrite partial output",
        "graph pagerank scan adoption maintains one idempotent out-degree total",
        "graph eigenvector reclaimed contribution and reduce pages overwrite stale output",
        "graph hits reclaimed contribution and reduce pages overwrite stale output",
        "graph hits planned build drains partitioned paired pages across workers",
        "graph pagerank coordinator publish failure preserves prior published generation after reopen",
        "graph pagerank exhausted publish page preserves root cause and prior generation",
        "graph hits coordinator publish failure preserves prior published pair after reopen",
    };
    const graph_metric_unit_tests = b.addTest(.{
        // The expanded storage-root suite exceeded 8 GiB on macOS ReleaseFast.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 10 else linux_graph_test_gib) * 1024 * 1024 * 1024,
        .root_module = db_test_mod,
        .filters = compileFiltersWithAnchors(
            b,
            &.{ "db default primary backend survives reopen", "graph." },
            &graph_metric_unit_filters,
        ),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_graph_metric_unit_tests = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact(
        b,
        graph_metric_unit_tests,
        &graph_metric_unit_filters,
    );
    unit_test_step.dependOn(&run_graph_metric_unit_tests.step);
    @import("../../../build_support/antfly/test_support.zig").addOwnerTestRuns(b, graph_test_step, &.{
        .{ .artifact = graph_metric_unit_tests, .filters = &.{"graph."} },
        .{ .artifact = graph_page_tests, .filters = &.{ "serverless.graph_segment.", "serverless graph", "serverless.artifacts.fs_store." } },
    }, &.{});
    integration_test_step.dependOn(&run_maintenance_worker_tests.step);

    const graph_metric_fan_in_filters = [_][]const u8{
        "graph capability diagnostic forwards into its owning request across bindings",
        "graph metric catalog controls preserve revisions across index retries",
        "local graph metric reads reject invalid freshness without leaking",
        "query parser accepts direct graph metric reads",
        "query parser accepts graph metric rerank",
        "api query contract bounds graph metric top k",
        "api query contract admits personalized graph metric seed fields",
        "api query contract rejects malformed personalized graph metric shapes",
        "api query contract uses portable graph metric filter operators",
        "api query contract rejects oversized and duplicate graph metric clauses",
        "query encoder emits graph metric results",
        "query profile reports failed graph metric status across read surfaces",
        "query encoder emits graph metric rerank score details",
        "query merge applies deterministic graph metric top-k across shards",
        "query merge rejects missing or unpublished graph metric shard results",
        "query merge rejects duplicate direct graph metric score nodes",
        "query merge rejects non-finite direct graph metric scores",
        "query merge rejects duplicate direct graph metric shard results",
        "query merge rejects mismatched direct graph metric shard identity",
        "query merge rejects inconsistent graph metric fan-in status state",
        "query merge rejects non-finite graph metric fan-in status numbers",
        "query merge rejects out-of-range graph metric fan-in progress",
        "query merge rejects incompatible graph metric fan-in metadata",
        "query merge rejects unsolicited graph score surfaces",
        "query merge rejects unsolicited graph search metric status",
        "query merge validates included graph search metric status list",
        "query merge rejects malformed graph search metric payloads",
        "query merge rejects malformed graph search traversal payloads",
        "query merge rejects unqualified graph search identity collisions without collapsing qualified identities",
        "query merge rejects malformed graph search hit payloads",
        "query merge preserves failed graph metric status across shard fan-in",
        "query merge requires comparable graph search metric generations across shards",
        "query merge allows unpublished projected graph search metric status",
        "query merge rejects ambiguous graph search fan-in metric status",
        "query merge preserves failed graph search metric status across shards",
        "query merge enforces graph search order and filter metric generations across shards",
        "query profile reports merged graph search metric generation",
        "query merge requires comparable graph metric rerank generations across shards",
        "query merge rejects malformed graph metric rerank score details",
        "query merge rejects missing or unpublished graph metric rerank shard status",
        "distributed graph result accounting includes shared metric storage and status details",
        "distributed graph expand request bounds deferred worker metric candidates",
        "distributed graph metric status merge validates metadata compatibility",
        "distributed graph metric post processing applies max results after filter and order",
        "distributed graph supports cross-range traverse target selectors",
        "distributed graph traverse target nodes filter returned nodes without pruning frontier",
        "distributed graph traverse routes cross-table frontier by table generation",
        "distributed graph path materialization preserves table provenance",
        "distributed graph root-specific traversal matches independent roots",
        "distributed graph visited maps charge actual allocations and reject undersized budgets",
        "distributed graph adjacency cache surrenders optional memory",
        "distributed graph adjacency cache reclaims backing budgets and declines opaque owners",
        "distributed graph adjacency cache parent reclamation respects pins and coordinator accounting",

        "api query contract graph permission filters stop denied roots and intermediates",
        "public graph metric borrowed wire",
        "public index contract exposes runtime status metadata",
        "indexes openapi parses graph metric runtime summary",
        "client openapi parses graph metric runtime summary",
        "metadata openapi module generates extractor surface for routed endpoints",
        "client openapi module resolves shared refs through owner modules",
        "index encoders expose graph metric runtime ownership summary",
        "index encoders expose mixed graph metric runtime roles without aggregate role",
        "graph metric status encoder exposes active build pages",
        "public table graph metric action handler returns status response",
        "db query result shape executeSingleNonPatternQueryWithSets hides metric status unless requested",
        "graph metric status clone owns active build worker id",
        "graph metric index stats cleanup owns nested status payloads",
        "graph metric cached index stats clone retains owned progress and survives allocation failures",
        "metadata runtime index status",
    };
    const graph_metric_fan_in_tests = b.addTest(.{
        .root_module = api_graph_metric_test_mod,
        .filters = &graph_metric_fan_in_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_graph_metric_fan_in_tests = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact(b, graph_metric_fan_in_tests, &graph_metric_fan_in_filters);
    unit_test_step.dependOn(&run_graph_metric_fan_in_tests.step);
    const graph_metric_contract_step = b.step("antfly-graph-metric-contract-test", "Run graph metric request and response contract tests");
    graph_metric_contract_step.dependOn(&run_graph_metric_fan_in_tests.step);
    // Native response adoption belongs to graph.query in the graph owner.
    // Reuse that run so the standalone contract gate retains this coverage.
    graph_metric_contract_step.dependOn(&run_graph_metric_unit_tests.step);

    const graph_metric_remote_wire_filters = [_][]const u8{
        "api http client authenticates only the internal API namespace",
        "multi-shard reads fail closed for shard-local graph metric scores",
        "graph metric shard request carries internal status without mutating public request",
        "encode query request includes graph metric read rerank and traversal status",
        "remote query parser preserves graph metric fan-in provenance and durable status",
        "remote query parser rejects invalid graph metric status and duplicate rerank profiles",
        "graph metric queries use general table read preparation and search path",
        "hosted cross-range graph metric fan-in merges compatible published shard generations",
        "hosted cross-range graph metric fan-in merges active stale shard for published",
        "hosted cross-range graph metric fan-in merges nonuniform promotion shard layout",
        "hosted cross-range graph metric fan-in merges compatible hits pair",
        "hosted cross-range graph metric fan-in rejects incompatible remote hits pair",
        "hosted cross-range graph metric fan-in rejects missing remote hits status",
        "hosted cross-range graph metric fan-in rejects unpublished or incompatible shard generations",
    };
    const graph_metric_remote_wire_tests = @import("linked_tests.zig").Pair{
        .consumer = @import("linked_tests.zig").add(b, .{
            .name = "api-graph-metric-wire-tests",
            // macOS ReleaseFast measured 13.45 GB after the native-generation
            // merge. Admit this indivisible compiler job with headroom; the shared
            // runner's 22 GiB cap still bounds aggregate concurrent compilation.
            .max_rss = @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024,
            .root_module = api_table_reads_docid_test_mod,
            .filters = &graph_metric_remote_wire_filters,
            .test_runner = .{
                .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
                .mode = .simple,
            },
        }),
        .implementation = api_tests_addTests_result.write_implementation_tests,
    };
    const run_graph_metric_remote_wire_tests = graph_metric_remote_wire_tests.run(b);
    unit_test_step.dependOn(&run_graph_metric_remote_wire_tests.step);

    @import("../../../build_support/antfly/test_support.zig").addOwnerTestRuns(b, api_http_runtime_test_step, &.{
        .{ .artifact = api_http_runtime_tests, .filters = &api_http_runtime_default_filters },
        .{ .artifact = graph_metric_fan_in_tests, .filters = &graph_metric_fan_in_filters },
        .{ .artifact = graph_metric_remote_wire_tests.consumer.executable, .filters = &graph_metric_remote_wire_filters },
        .{ .artifact = graph_metric_remote_wire_tests.implementation, .filters = &graph_metric_remote_wire_filters },
    }, &.{});

    const graph_metric_integration_filters = [_][]const u8{
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime background ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime planned ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime query ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime role ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime lease ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime operations ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime degree canary ",
        "storage.db.maintenance.graph_metric_runtime.test.db graph metric runtime default gate ",
        "graph metric failed planned build",
        "graph metric repeated failed",
        "graph metric build job cleanup",
    };
    const graph_metric_integration_tests = b.addTest(.{
        // macOS ReleaseFast measured 7.74 GB for the lifecycle root.
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 10 else 7) * 1024 * 1024 * 1024,
        .root_module = db_test_mod,
        .filters = compileFiltersWithAnchors(
            b,
            &.{ "db default primary backend survives reopen", "index maintenance VOPR " },
            &graph_metric_integration_filters,
        ),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_graph_metric_integration_tests = @import("../../../build_support/antfly/test_support.zig").addCuratedTestRunArtifact(
        b,
        graph_metric_integration_tests,
        &graph_metric_integration_filters,
    );
    integration_test_step.dependOn(&run_graph_metric_integration_tests.step);
    const graph_metric_default_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "db graph metric runtime background default ", "db graph runtime replicated split fences topology before receipt and retires it after" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_metric_default_http_tests = b.addTest(.{
        .root_module = api_http_runtime_test_mod,
        .filters = &.{ "public table query handler preserves retryable failure status", "api http server preserves public query availability errors" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_metric_default_step = b.step("antfly-graph-metric-default-test", "Verify lazy graph metric maintenance, owner lifecycle gates and readiness responses");
    graph_metric_default_step.dependOn(&addFilteredTestRunArtifact(b, graph_metric_default_tests).step);
    graph_metric_default_step.dependOn(&addFilteredTestRunArtifact(b, graph_metric_default_http_tests).step);
    const graph_metric_boundary_mod = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/runtime_callback_abi.zig"),
        .target = target,
        .optimize = optimize,
    });
    const graph_metric_boundary_tests = b.addTest(.{
        .root_module = graph_metric_boundary_mod,
        .filters = &.{"boundary dispatcher preserves readiness and storage contention across runtime units"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_graph_metric_boundary_tests = b.addRunArtifact(graph_metric_boundary_tests);
    graph_metric_default_step.dependOn(&run_graph_metric_boundary_tests.step);
    integration_test_step.dependOn(&run_graph_metric_boundary_tests.step);
    // The full gate runs complete graph owner coverage from the same compiler
    // artifact used by the bounded base selection, including page contracts.
    integration_test_step.dependOn(graph_test_step);
    // Reuse the same storage compilation for full VOPR qualification.
    const run_index_maintenance_vopr = addFilteredTestRunArtifactWithRuntimeFilters(b, graph_metric_integration_tests, &.{"index maintenance VOPR "});
    vopr_test_step.dependOn(&run_index_maintenance_vopr.step);

    const document_lookup_bench = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{"db document lookup allocation benchmark"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("document-lookup-bench", "Build validated real document collector allocation/timing benchmark")
        .dependOn(&b.addInstallArtifact(document_lookup_bench, .{ .dest_sub_path = "document-lookup-bench" }).step);

    const document_collector_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "document collectors release",
            "db computeEnrichments",
            "db extractEnrichments",
            "materialized preserved sources",
            "document collectors sparse",
            "document collectors embedding identity",
            "document collectors duplicate delete",
            "document collectors asset projection",
            "document collectors ordinary slab",
            "document collectors JSON string",
            "document collectors JSON numeric",
            "document collectors JSON media",
            "db replay applies dense embeddings from artifact payloads",
            "db replay applies sparse embeddings from artifact payloads",
            "db replay blocks and preserves corrupt dense embedding artifacts",
            "db replay blocks and preserves corrupt sparse embedding artifacts",
            "graph projection preserves numeric literals in direct materialization",
            "collectDocumentWrites batches sorted document reads",
            "collectDocumentWrites skips missing out-of-range",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("document-collector-test", "Verify synchronous document collector ownership and allocation failures")
        .dependOn(&b.addRunArtifact(document_collector_tests).step);

    const dense_replay_construction_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "dense replay subtrees",
            "db dense streaming budget rejection",
            "dense record boundaries",
            "record placement is invariant",
            "HBC geometry",
            "db dense auto bulk finish wakes weak-sync replay",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("dense-replay-construction-test", "Verify external dense catch-up, publication and restart")
        .dependOn(&b.addRunArtifact(dense_replay_construction_tests).step);

    const dense_replay_recovery_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "db replay skips a missing dense artifact after its source document was deleted",
            "db dense checksum failure on reopen preserves primary reads and journal debt",
            "db replay blocks and preserves corrupt dense embedding artifacts",
            "db repeated replay preserves nonblocking dense artifact repair intent",
            "db replay blocks dense embedding writes when artifact payload is missing",
            "db replay records wrong-dimension dense embedding artifact as repair debt",
            "db dense shadow activation",
            "db catch-up defers artifact dense target advance without durable counter",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("dense-replay-recovery-test", "Verify dense replay isolation retains journal debt and primary reads")
        .dependOn(&b.addRunArtifact(dense_replay_recovery_tests).step);

    const replay_document_integration_filters = [_][]const u8{
        "document collectors release",
        "collectDocumentWrites batches sorted document reads",
        "collectDocumentWrites skips missing out-of-range",
        "db reopens persisted index catalog and text index",
        "db derived text replay admits natural segments below hard segment limit",
        "db managed full text admission replays transitive artifact producers",
        "db full text repair page replay is idempotent without compaction",
        "algebraic bulk ingest",
        "algebraic lsm bulk ingest uses cursor-capable join matching",
        "db algebraic relational replay materializes typed rows and preserves document replay across cold owners",
        "db managed algebraic admission builds and reopens an isolated generation",
        "db algebraic generation build yields and resumes from its durable source cursor",
        "db graph index reloads on reopen for neighbor queries with durable lsm primary backend",
        "db enrichment graph ttl replay honors source tombstone",
        "db document deletion retires graph source contender and due entry",
        "db bulk ingest keeps direct writes visible before graph batch",
        "db transaction committed transform appends derived replay from final value",
        "db lookup projects nested document fields",
        "db restore snapshot recreates text sparse and graph indexes for durable lsm primary backend",
    };
    const replay_document_integration_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &replay_document_integration_filters,
        // DB codegen including collector failure sweeps peaked at 14.21 GB
        // on macOS. Keep the declared bound above the measured requirement.
        .max_rss = 14 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("replay-document-integration-test", "Verify replay consumers across text, algebraic, graph and document bodies")
        .dependOn(&b.addRunArtifact(replay_document_integration_tests).step);

    const lite_query_reader_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "composed",
            "query reader reuse",
            "native text stats fallback",
            "text stats use postings",
            "native text doc values",
            "native sort",
            "native numeric sort",
            "native datetime sort",
            "text doc values sort",
            "text field sort",
            "text ordered query rejects unresolved stored pattern filters",
            "match_all native",
            "schema keyword doc values",
            "schema numeric",
            "schema boolean doc values",
            "schema link doc values",
            "required native sort",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-query-reader-test", "Verify native query reader reuse, exact sorting, and filtered text statistics")
        .dependOn(&addFilteredTestRunArtifact(b, lite_query_reader_tests).step);

    const cleanup_job_owner_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{"cleanup job owner"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cleanup-job-owner-test", "Verify bounded cleanup drain/retry/give-up liveness")
        .dependOn(&addFilteredTestRunArtifact(b, cleanup_job_owner_tests).step);

    const lite_merge_publication_runtime_tests = b.addTest(.{
        .root_module = db_test_mod,
        // Use a unique prefix for the producer shutdown test. Zig's
        // response-file parser splits a filter containing an apostrophe.
        .filters = &.{ "db text merge descriptor admission failures retry without quarantine", "db text merge shutdown cancels a worker blocked on descriptor admission", "db text merge backpressure drains sustained segment debt to low watermark", "db text merge producer admission isolates quarantined dimensions", "db manual text producers merge capacity without optional workers", "db bulk ingest keeps full text merge maintenance live", "db text merge structural pause rejects manual turns", "db text merge stop does not deadlock against a producer", "text merge pause cancels a borrowed build", "text merge publication handoff releases index lease before global contention", "db delete full text index drains active merge before closing generation", "db close retains", "db close stops text admission before joining derived publishers", "db structural mutation autonomously retries transient maintenance restart failures" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-merge-publication-runtime-test", "Verify incremental merge publication handoff and shutdown")
        .dependOn(&addFilteredTestRunArtifact(b, lite_merge_publication_runtime_tests).step);

    const sql_ordered_lock_apply_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "SQL ordered lock admission yields without holding snapshot or writer ownership", "storage.db snapshot admission nonblocking mutation yields to capture" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_ordered_lock_apply_run = addFilteredTestRunArtifact(b, sql_ordered_lock_apply_tests);
    sql_ordered_lock_apply_run.addArg("--require-no-skips");
    sql_ordered_lock_apply_run.addArg("--timeout-ms=30000");
    b.step("antfly-sql-lock-apply-test", "Verify ordered lock admission never waits on native owner fences")
        .dependOn(&sql_ordered_lock_apply_run.step);

    const bounded_read_integration_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{
            "relational columnar dirty scans",
            "relational columnar shared pages",
            "relational columnar merge frontier",
            "lite bounded reader integration",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("bounded-read-integration-test", "Verify scoped row reads and bounded scratch through relational scans")
        .dependOn(&addFilteredTestRunArtifact(b, bounded_read_integration_tests).step);

    const relational_read_layout_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{"relational rows snapshot native pages preserve logical slots across historical layouts"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const relational_read_layout_run = addFilteredTestRunArtifact(b, relational_read_layout_tests);
    relational_read_layout_run.addArg("--require-no-skips");
    b.step("antfly-relational-read-layout-test", "Verify owned native scan pages across mixed physical schema versions")
        .dependOn(&relational_read_layout_run.step);

    const deferred_check_validation_tests = b.addTest(.{
        .root_module = parser_source,
        .filters = &.{
            "relational index system NOT VALID CHECK enforces writes without historical coverage",
            "relational index system deferred CHECK reader preserves the v31 and v32 schema frames",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const deferred_check_validation_run = addFilteredTestRunArtifact(b, deferred_check_validation_tests);
    deferred_check_validation_run.addArg("--require-no-skips");
    b.step("antfly-relational-deferred-check-test", "Verify independent CHECK write enforcement, historical validity, and reader capabilities")
        .dependOn(&deferred_check_validation_run.step);
    const deferred_primary_tests = b.addTest(.{
        .root_module = parser_source,
        .filters = &.{ "relational primary keys retain deferred enforcement timing", "relational declarations index owners cannot be primary or deferred" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const deferred_primary_run = addFilteredTestRunArtifact(b, deferred_primary_tests);
    deferred_primary_run.addArg("--require-no-skips");
    b.step("antfly-relational-deferred-primary-test", "Verify deferred primary key declarations and reader capabilities")
        .dependOn(&deferred_primary_run.step);

    const relational_restore_replay_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "relational integrity scoped standby historical CHECK replay preserves admission and cold images", "relational index system schema reader requirements cover every durable expression gate" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const relational_restore_replay_run = addFilteredTestRunArtifact(b, relational_restore_replay_tests);
    relational_restore_replay_run.addArg("--require-no-skips");
    b.step("antfly-relational-restore-replay-test", "Verify historical CHECK import replay, strict admission, exact timestamps and cold recovery")
        .dependOn(&relational_restore_replay_run.step);

    const lake_storage_tests = b.addTest(.{ .root_module = db_test_mod, .filters = &.{"db external lake"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("lake-storage-test", "Run native owner lake read-only and restart contracts").dependOn(&addFilteredTestRunArtifact(b, lake_storage_tests).step);
    const graph_query_repair_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{"db query repair gate"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    graph_resolver_activation_step.dependOn(&addFilteredTestRunArtifact(b, graph_query_repair_tests).step);
    const grouped_source_production_tests = b.addTest(.{ .root_module = db_test_mod, .filters = &.{ "grouped sources production", "ordered artifact inventory document delete", "group worker resumes durable activation", "ordered artifact inventory completion checkpoint resumes", "ordered artifact inventory completion control preserves bounded binary claims" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const grouped_source_protocol_tests = b.addTest(.{ .root_module = data_implementation_module, .filters = &.{ "grouped source protocol negotiates", "grouped source sweep skips TEMP" }, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    const grouped_source_step = b.step("antfly-group-sources-test", "Verify grouped source publication, graph proofs, protocol negotiation and durable owner lifecycle");
    grouped_source_step.dependOn(&addFilteredTestRunArtifact(b, grouped_source_production_tests).step);
    grouped_source_step.dependOn(&addFilteredTestRunArtifact(b, grouped_source_protocol_tests).step);
    const resolver_alias_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "resolver curation alias", "resolver curation preserves", "resolver curation ownership" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-resolver-alias-test", "Verify authored alias preservation and shared resolver contribution retraction")
        .dependOn(&addFilteredTestRunArtifact(b, resolver_alias_tests).step);
    const query_capture_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = selectTestFilters(b, &.{"query capture"}),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-query-capture-test", "Verify retained query consistency, cancellation and enrichment independence")
        .dependOn(&addFilteredTestRunArtifact(b, query_capture_tests).step);
    const authority_invalidation_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "authority cohorts", "schema authority cohorts", "row-policy gate" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-authority-invalidation-test", "Verify cohort invalidation across schema and policy publication")
        .dependOn(&addFilteredTestRunArtifact(b, authority_invalidation_tests).step);
    const producer_recovery_tests = b.addTest(.{
        .name = "producer-recovery-tests",
        .root_module = db_test_mod,
        .filters = &.{ "db pending producer replay", "db replay retires deleted parent", "db writer open resumes generated enrichment replay from journal", "content aware OCR reopens sealed recovery", "content aware OCR replay verifies terminal PDF", "document preparation enforces execution bytes", "incomplete PDF resume requires a complete terminal", "document extraction generated OCR batch fallback" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-producer-recovery-test", "Verify pending producer recovery preserves publication debt and retires deleted inputs")
        .dependOn(&addFilteredTestRunArtifact(b, producer_recovery_tests).step);
    const protected_backfill_tests = b.addTest(.{
        .name = "protected-backfill-tests",
        // These are physical DB regressions, not HTTP integration tests.
        // Reuse the focused storage root to avoid compiling unrelated API owners.
        .root_module = batch_contract_mod,
        .filters = selectTestFilters(b, &.{
            "privacy protected model migration",
            "split bootstrap vectors",
            "ordered artifact inventory split bootstrap",
            "db range cardinality",
            "sparse owner range",
            "online direct vector guarded merge",
            "derived coverage outcome transitions are exclusive and idempotent",
        }),
        .max_rss = 12 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-protected-backfill-test", "Verify protected model migration and split recovery without model inference")
        .dependOn(&addFilteredTestRunArtifact(b, protected_backfill_tests).step);
    const db_test_step = b.step("antfly-storage-db-test", "Run storage/db owner tests using the shared unit artifacts");
    db_test_step.dependOn(&run_kernel_owner_abi_tests.step);
    const index_publication_progress_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/relational_index_publication_progress_test_root.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_index_publication_progress_tests = b.addRunArtifact(index_publication_progress_tests);
    b.step("relational-index-publication-progress-test", "Run bounded index publication, cancellation and receipt CAS contracts")
        .dependOn(&run_index_publication_progress_tests.step);
    db_test_step.dependOn(&run_index_publication_progress_tests.step);
    unit_test_step.dependOn(&run_index_publication_progress_tests.step);
    const native_index_candidate_mod = makeStorageModule(b, "pkg/antfly-embedded/src/relational_index_candidate_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureEmbedded(b, native_index_candidate_mod, true);
    antfly_imports.storage_boundary.configureSources(native_index_candidate_mod, false, false);
    const native_index_candidate_tests = b.addTest(.{
        .root_module = native_index_candidate_mod,
        .filters = &.{ "relational index candidate", "relational index private addition", "relational integrity transaction reads" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const native_index_candidate_run = addFilteredTestRunArtifact(b, native_index_candidate_tests);
    relational_index_page_step.dependOn(&native_index_candidate_run.step);
    b.step("relational-index-candidate-test", "Verify native private UNIQUE candidate compilation without server dependencies")
        .dependOn(&native_index_candidate_run.step);
    const private_claim_transfer_tests = b.addTest(.{
        .root_module = restore_owner_test_mod,
        .filters = &.{ "relational integrity transfer validates borrowed action jobs", "relational integrity topology handoff transfers routed companions", "relational integrity split source abort" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const private_claim_transfer_step = b.step("antfly-private-claim-transfer-test", "Verify private claim ownership, borrowed companions and routed handoff");
    private_claim_transfer_step.dependOn(&native_index_candidate_run.step);
    private_claim_transfer_step.dependOn(&addFilteredTestRunArtifact(b, private_claim_transfer_tests).step);
    db_test_step.dependOn(&native_index_candidate_run.step);
    unit_test_step.dependOn(&native_index_candidate_run.step);
    const fk_validation_projection_tests = b.addTest(.{
        .root_module = native_index_candidate_mod,
        .filters = &.{"foreign key validation"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const fk_validation_projection_run = addFilteredTestRunArtifact(b, fk_validation_projection_tests);
    fk_validation_projection_run.addArg("--require-no-skips");
    db_test_step.dependOn(&fk_validation_projection_run.step);
    unit_test_step.dependOn(&fk_validation_projection_run.step);
    b.step("relational-fk-validation-test", "Verify exact FK validity candidates and typed source reference-set witnesses")
        .dependOn(&fk_validation_projection_run.step);
    const historical_fk_tests = b.addTest(.{
        .root_module = native_index_candidate_mod,
        .filters = &.{"NOT VALID"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const historical_fk_run = addFilteredTestRunArtifact(b, historical_fk_tests);
    historical_fk_run.addArg("--require-no-skips");
    b.step("relational-fk-not-valid-test", "Verify historical orphan coverage, claim guards and unchanged-key enforcement")
        .dependOn(&historical_fk_run.step);
    const native_index_catalog_tests = b.addTest(.{
        .root_module = native_index_candidate_mod,
        .filters = &.{ "relational index catalog", "relational index private addition" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("relational-index-catalog-test", "Verify native ordered catalog allocation, recovery and private reservation contracts")
        .dependOn(&addFilteredTestRunArtifact(b, native_index_catalog_tests).step);
    const sql_revision_compatibility_step = b.step("sql-revision-compatibility-test", "Verify SQL controls, domain provenance and transaction codecs preserve document revisions");
    const sql_revision_compatibility_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "time series record codec", "time series intent document scheme", "document revision admission", "document revision reservation stages the watermark and row custody atomically", "document revision reservation adoption binds the header and exact native decision together", "document revision reservation aborts before BEGIN without leaking the reserved row lock" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_revision_compatibility_run = addFilteredTestRunArtifact(b, sql_revision_compatibility_tests);
    sql_revision_compatibility_run.addArg("--require-no-skips");
    sql_revision_compatibility_step.dependOn(&sql_revision_compatibility_run.step);
    const sql_revision_codec_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/batch_codec_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureEmbedded(b, sql_revision_codec_mod, true);
    antfly_imports.storage_boundary.configureSources(sql_revision_codec_mod, false, false);
    const sql_revision_codec_filters: []const []const u8 = &.{ "atomic owner batch with a local seed report", "document revision reservation", "public batch rejects every privileged command field", "row policy publication Raft codec", "SQL domain internal preparation handoffs", "time series document revision wire", "time series merge revision floor", "time series staged timestamp wire", "range tracking activation codec", "ordered artifact inventory private batch roundtrip", "artifact publication upload control", "internal batch topology control", "SQL relation lifetime frozen native lock controls" };
    const sql_revision_codec_tests = b.addTest(.{
        .root_module = sql_revision_codec_mod,
        .filters = sql_revision_codec_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sql_revision_codec_run = addFilteredTestRunArtifact(b, sql_revision_codec_tests);
    sql_revision_codec_run.addArg("--require-no-skips");
    const sql_revision_codec_inventory = b.addRunArtifact(sql_revision_codec_tests);
    sql_revision_codec_inventory.addArg("--list-tests");
    const sql_revision_codec_audit = b.addSystemCommand(&.{ "python3", "tools/audit_test_selection.py" });
    for (sql_revision_codec_filters) |filter| sql_revision_codec_audit.addArgs(&.{ "--filter", filter });
    sql_revision_codec_audit.addArg("--inventory");
    sql_revision_codec_audit.addFileArg2(sql_revision_codec_inventory.captureStdErr(.{}), .{ .make_absolute = true });
    sql_revision_codec_run.step.dependOn(&sql_revision_codec_audit.step);
    sql_revision_compatibility_step.dependOn(&sql_revision_codec_run.step);
    const artifact_policy_storage_filters = &.{
        "db artifact member navigation reads selected logical chunks",
        "db execution policy",
        "db document extraction manifest inspection and reprocess API",
        "execution budgets preserve extraction fingerprints",
        "execution policy preserves ordered semantic identity",
        "ordered artifact inventory producer definition identity binds every provider field",
        "ordered artifact inventory direct producers carry unchanged input across unrelated row changes",
    };
    const artifact_policy_storage_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = artifact_policy_storage_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-artifact-execution-policy-storage-test", "Verify operational policy persistence, immutable authority and incomplete-only retry")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, artifact_policy_storage_tests, artifact_policy_storage_filters).step);

    const inference_evaluation_tests = b.addTest(.{
        .name = "inference-evaluation-storage-tests",
        .root_module = db_test_mod,
        .filters = &.{
            "full_index reuses unchanged",
            "paper evaluation producer upgrades require explicit reprocess",
            "paper evaluation rejects superseded A completion",
            "document extraction pins provider generation",
            "document extraction unit chunks embed in provider batches",
            "dense enrichment skips unchanged",
            "sparse enrichment skips unchanged source hash",
            "synchronous sparse reuse binds resolved revisions",
            "embedding epochs fence zero and repeated model incarnations",
            "deferred reprocess intent is bounded generation and config fenced",
            "sparse chunk ownership survives mixed publication",
            "embedding publication verifies large parents",
            "embedding publication verifies bounded catalog",
            "sparse publication bounds",
            "sparse cleanup guards",
            "chunked sparse enrichment skips unchanged chunks",
            "ordered artifact inventory covers every config generation",
            "loaded resolver envelopes preserve inventory",
            "document mutation revision capture owns allocation failures",
            "model aware media fused reuse rejects a changed provider generation with the same alias",
            "model aware media retained named text permits a changed embedding generation",
            "model aware media vocabulary inference rejects a producing generation change hidden by rollback",
            "PDF page publication fences stale windows",
            "source grouping trusts a whole document embedding",
            "shared PDF page embedding checkpoints successful siblings before retry",
            "cached content authority fences legacy writes",
            "backfill skips cached bodies and publishes metadata only",
            "targeted proof repair bounds deduplicates and fences publication",
            "ordered artifact inventory legacy direct sparse writes fence the source and model generation",
            "ordered artifact inventory direct producers carry unchanged input across unrelated row changes",
            "ordered artifact inventory chunks of an external asset",
            "ordered artifact inventory chunks require current evidence",
            "ordered artifact inventory chunk vectors carry unchanged text across unrelated row changes",
            "ordered chunk vectors carry externally stored payloads across unrelated row changes",
            "OCR proof-only chunk revisions reuse the text vector and fence its exact payload",
            "ordered artifact inventory chunk vector callback publishes and retires without reinference after acceptance",
            "templated dense artifact reuse follows the resolved model revision",
            "source vector table rejects delayed enrichment",
            "full effort filtered recall matches eligible cosine oracle",
            "full effort exhausts",
            "subgroup native lifecycle",
            "global subgroup plan preserves native lifecycle",
            "hbc search charges estimated quantized scan bytes to node admission",
            "small quantized complete snapshot validates authoritative leaf assignments",
            "quantized native routing serves exact complete coverage across delta and reopen",
            "searchWithRequest applies filter prefix and distance bounds",
        },
        .max_rss = 12 * 1024 * 1024 * 1024,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("inference-evaluation-storage-test", "Verify unchanged-input reuse, revision fencing, and filtered vector recall")
        .dependOn(&addFilteredTestRunArtifact(b, inference_evaluation_tests).step);

    const repair_publication_tests = b.addTest(.{
        .name = "artifact-repair-publication-tests",
        .root_module = db_test_mod,
        .filters = &.{ "successful forced document reprocess", "successful asset publication clears terminal debt", "public artifact reprocess accepts durable work", "managed index repair observes terminal replay failure", "metadata replay progress", "document extraction manifest inspection and reprocess API", "document quality policy reprocess retires", "OCR sampling byte fingerprints", "shared repair completion reprocesses consumer with terminal coverage", "managed index repair keeps failed OCR manifests as debt", "managed index repair queues providers outside the request guard and survives reopen" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        // This focused Safe owner measured 13.9 GB peak with extraction
        // inspection included. Reserve at least 25% headroom, not the full
        // storage suite's budget, so unrelated compiles can still run.
        .max_rss = 17 * 1024 * 1024 * 1024,
    });
    // Bound execution, including teardown and blocked native lock acquisitions.
    // Compilation has its separate memory admission above and no time budget here.
    const run_repair_publication_tests = @import("../../../build_support/antfly/test_support.zig").addRequiredTestRunArtifact(b, repair_publication_tests, 5 * 60 * 1000);
    b.step("artifact-repair-publication-test", "Verify producer publication retires prior consumer repair debt").dependOn(&run_repair_publication_tests.step);
    const source_vector_contract_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "external vector compatibility declaration", "scalar text asset chunks", "generic scalar chunks reject stale upstream and fence seed replacements", "generic contextual asset publication", "artifact producer row evidence", "ordered filter evidence", "ordered context scans", "restore remaps complete filter-query lineage", "ordered restore artifact pages preserve", "asset producer neighbor context samples", "source semantic media input", "transcript chunk public provenance", "transcript timing stamps", "diarized phrases carry", "transcript spans locate", "grouped artifact text filters use parent ordinals" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("source-vector-contract-test", "Verify authored source vector compatibility and text-asset chunk lifecycle")
        .dependOn(&addFilteredTestRunArtifact(b, source_vector_contract_tests).step);

    const lite_external_dimension_tests = b.addTest(.{
        .root_module = db_test_mod,
        .max_rss = 12 * 1024 * 1024 * 1024,
        .filters = &.{"lite external dense dimension replacement"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("lite-external-dimension-test", "Verify external vector dimension replacement, writes during rebuild, and restart")
        .dependOn(&b.addRunArtifact(lite_external_dimension_tests).step);
    const graph_producer_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "inline resolver replacement replays graph producers without staged resolvers across reopen", "inline resolver replacement producer pages bound physical records bytes and deadlines", "inline resolver replacement preserves shared explicit and upstream producers", "capi resolver replacement retry budget resets only after durable progress" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-graph-replacement-producer-test", "Verify replacement producer replay, bounded pages and upstream dependencies")
        .dependOn(&addFilteredTestRunArtifact(b, graph_producer_tests).step);
    const storage_fixture_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "schema v02", "schema format-only", "schema epochs", "portable backup", "portable AFB2", "native v02", "native generation manifest", "db v02", "same-version publication", "db restore repair does not complete before regenerated chunk embeddings" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const storage_marker_tests = b.addTest(.{
        .root_module = antfly_test_mod,
        .filters = &.{"ensureCompatible"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const storage_fixture_step = b.step("antfly-storage-format-fixtures-test", "Verify persisted schema and backup readers and data directory admission");
    storage_fixture_step.dependOn(&addFilteredTestRunArtifact(b, storage_fixture_tests).step);
    storage_fixture_step.dependOn(&addFilteredTestRunArtifact(b, storage_marker_tests).step);
    lib_storage_test_step.dependOn(storage_fixture_step);

    const relational_index_lifecycle_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{ "storage.db.relational.indexes.catalog.", "storage.db.relational.indexes.gc.", "storage.db.relational.indexes.jobs.", "storage.db.relational.indexes.records." },
    });
    const relational_index_lifecycle_step = b.step("antfly-relational-index-lifecycle-test", "Run relational index dependency and retirement admission tests");
    relational_index_lifecycle_step.dependOn(&addFilteredTestRunArtifact(b, relational_index_lifecycle_tests).step);

    const generated_vector_contract_filters = &.{ "ordered artifact inventory publication projects every shared consumer", "ordered artifact inventory compact proof preserves output CAS history", "embedding input kind generated selectors" };
    const generated_vector_contract_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = generated_vector_contract_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-generated-vector-contract-test", "Verify generated vector publication selectors and producer isolation")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, generated_vector_contract_tests, generated_vector_contract_filters).step);

    const graph_runtime_filters = [_][]const u8{
        "graph endpoint cleanup bulk retirement mask releases ownership on decoding failure",
        "db graph endpoint cleanup",
        "db graph repair backfills field contributions",
        "db graph owner revival",
        "db graph qualified cleanup",
        "db graph fact",
        "change journal graph refresh cursor",
        "enrichment runtime graph indexed keys",
        "enrichment runtime graph stage recovery",
        "change journal graph indexed record",
        "ordered artifact inventory graph publication",
        "db DAG staged publication",
        "db DAG catalog activation",
        "db ordered DAG source fence persists",
        "db standby DAG fence replays",
        "storage.hot_standby DAG fence journal",
        "DAG source packet retains and authenticates authority bindings",
        "db graph projected endpoint retirement",
        "graph replay node clears",

        "graph owned cleanup",
        "graph replay target clears",
        "graph replay producer clear",
        "db graph cleanup lookup",
        "db rewriteEntityEdges",

        "db storage kernel graph edges retain typed filters and physical scan budgets",
        "graph rerank read pins apply across retirement seal admission",
        "db graph indexed admission reuses compressed membership",
        "db graph analyzed admission intersects resolved row permissions",
        "retained graph adjacency owns immutable stores",
        "retained graph metric columns survive publication",
        "retained graph policy producers use actual paired member rows",
        "graph artifact rebuild lease drains scheduler pins",
        "db direct merge import",
        "db paged merge",
        "db graph primary publication",
        "db graph ttl",
        "primary effect",
        "storage.hot_standby db mirrors appended derived replay records",
        "storage.hot_standby durable outbox recovery",
        "db relational ttl cleanup preserves physical mode",
        "db enrichment graph ttl",
        "graph edge ttl lifetime key follows owner and index",
        "storage.db.graph_runtime.test.",
        "graph untimed contributor order survives reopen and owner withdrawal",
        "graph edge ttl",
        "graph bounded adjacency pages",
        "graph exact edge probes",
        "graph edge page charges",
        "exact two-edge probe",
        "exact two-edge pattern",
        "inapplicable exact plan",
        "db index repair streams graph artifact rebuild in batches",
        "db graph untimed migration restores source order and direct contributor precedence",
        "db graph ttl projects source contenders across reopen",
        "db graph ttl direct contribution yields to surviving asset source",
        "db reopen restores graph owners after interrupted precommit split retirement",
        "db split retires moved graph owner ttl when source remains on parent",
    };
    const graph_runtime_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &graph_runtime_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_graph_runtime_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        graph_runtime_tests,
        &graph_runtime_filters,
    );
    const graph_runtime_test_step = b.step("graph-runtime-test", "Run graph artifact replay, repair, and traversal integration tests");
    graph_runtime_test_step.dependOn(&run_graph_runtime_tests.step);
    graph_runtime_test_step.dependOn(&graph_resolver_activation_run.step);
    b.step("cypher-storage-write-test", "Run native graph transaction effect and recovery regressions").dependOn(&run_graph_runtime_tests.step);
    const cypher_open_failure_filters = [_][]const u8{ "db corrupt table catalog open releases native reclaimers", "db protected transaction BEGIN admits metadata while PREPARE still requires authority" };
    const cypher_open_failure_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &cypher_open_failure_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("cypher-native-open-failure-test", "Verify retained owner open failures release native resources")
        .dependOn(&addFilteredTestRunArtifactWithRuntimeFilters(b, cypher_open_failure_tests, &cypher_open_failure_filters).step);
    // Ordered dispatch fixtures moved to the server owner in PR 958. Keep the
    // graph gate exercising them through that owner, not through the local DB.
    const graph_ordered_runtime_filters = [_][]const u8{
        "db replicated merge artifacts preserve graph ttl",
        "db replicated merge imports graph source asset",
        "db replicated merge keeps expired graph source",
        "server ordered graph cleanup",
        "server Cypher producer catalog activation",
        "server Cypher ordered publication",
        "server Cypher ordered transaction resolution",
        "server Cypher readonly status",
        "producer catalog proposal validates",
        "ordered artifact inventory semantic",
        "producer dispatch preserves foreign named failures",
        "ordered artifact inventory producer dispatch backpressure is not terminal inference failure",
        "ordered artifact inventory producer dispatch preserves authority without a receipt",
        "privacy publication callback carries stable backpressure statuses",
        "ordered artifact inventory resolver authored review",
        "DistributedCandidateSource",
    };
    const graph_ordered_runtime_tests = b.addTest(.{
        .root_module = server_db_test_mod,
        .filters = &graph_ordered_runtime_filters,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const graph_ordered_runtime_run = addCuratedTestRunArtifact(b, graph_ordered_runtime_tests, &graph_ordered_runtime_filters);
    graph_runtime_test_step.dependOn(&graph_ordered_runtime_run.step);
    b.step("cypher-producer-catalog-test", "Verify replicated producer catalog activation and ordered graph replay").dependOn(&graph_ordered_runtime_run.step);

    const resolver_candidate_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "SourceCandidateProvider", "resolver diagnostics cloning", "document mapper normalizes qualified direct edges" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-resolver-candidate-test", "Verify bounded resolver candidate retrieval and provider batches")
        .dependOn(&addFilteredTestRunArtifact(b, resolver_candidate_tests).step);

    const resolver_backfill_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "resolution window checkpoints", "upsertResolver", "managed resolver", "resolver worker resumes durable backfill", "resolver config persists and reader-fences candidate namespaces" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const resolver_backfill_step = b.step("antfly-resolver-backfill-test", "Run resolver catalog and durable backfill regressions");
    resolver_backfill_step.dependOn(&addFilteredTestRunArtifact(b, resolver_backfill_tests).step);

    // Keep the small, deterministic release-blocker primitives in the PR/base
    // unit gate. The corpus-scale fixtures below protect thresholds that only
    // appear at thousands of documents and run in the zig-full gate instead.
    const release_blocker_regression_filters = [_][]const u8{
        "non-visible doc set complements visibility per generation",
        "built-in exact dense scorer filters metadata before vector reads",
        "dense search route reports exact native filter budget decisions",
        "dense search route uses measured per-index costs pressure and hysteresis",
        "one percent filtered route preserves exact recall with candidate-linear IO",
        "dense index manager accepts external embedding indexes without enrichments",
        "production external scorers use bounded cache-first artifact batches",
        "progressive filtered l2 traversal preserves exact top k without bound stops",
        "flat rabitq filtered traversal advances then stops on a certified bound",
        "sorted unique vector id subtraction handles sparse and dense exclusions",
    };
    const release_blocker_regression_tests = b.addTest(.{
        .root_module = db_test_mod,
        // A root DB test keeps query/search_exec and dense_exact reachable to
        // Zig's compile-time test discovery. Runtime filters below execute
        // only the fast primitives, never this corpus-scale anchor.
        .filters = compileFiltersWithAnchors(
            b,
            &.{"db dense default dynamic 0.2 percent numeric filter exact scores bounded candidates"},
            &release_blocker_regression_filters,
        ),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_release_blocker_regression_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        release_blocker_regression_tests,
        &release_blocker_regression_filters,
    );
    const release_blocker_regression_step = b.step(
        "release-blocker-regression-test",
        "Run selective ANN and post-delete full-text release-blocker regressions",
    );
    release_blocker_regression_step.dependOn(&run_release_blocker_regression_tests.step);
    unit_test_step.dependOn(&run_release_blocker_regression_tests.step);

    // A focused entry point for the local maintenance ports. The ordinary
    // support shard and server DB suite retain aggregate test ownership.
    const local_maintenance_tests = b.addTest(.{
        .name = "local-maintenance-contract-tests",
        .root_module = antfly_test_mod,
        .filters = &.{ "storage.source_authority.", "storage.db.promotion_runtime.", "storage.db.artifact_publication_transport.", "storage.db.artifact_producer_scheduler.", "storage.db.publication_outbox_recovery.", "storage.db.document_child_range_manifest.", "storage.db.document_child_range_effects.", "storage.db.document_child_range_outbox.", "storage.db.quarantine_recovery.", "storage.db.independent_maintenance.", "storage.db.native_query_warming.", "storage.db.index_repair_scheduler.", "storage.db.graph_cleanup_owner.", "storage.db.native_projection_owner.", "storage.db.runtime_restart_owner.", "storage.db.cleanup_job_owner.", "storage.db.query_visibility.", "storage.db.source_pin_cleanup_owner.", "storage.db.applied_sequence_coalescer.", "storage.db.bulk_ingest_session.", "storage.db.target_advance_tracker.", "storage.db.schema_reconcile_owner.", "storage.db.dense_catch_up_session_owner.", "storage.db.enrichment_runtime_owner.", "storage.db.coalesced_job_admission.", "storage.db.dense_publication_admission.", "storage.db.local_runtime_owner.", "storage.db.embedding_activity_cache.", "storage.db.managed_admission_owner.", "storage.db.result_collectors.", "storage.db.materialized_sources.", "storage.db.graph_restore_materialization.", "storage.db.status_projection.", "storage.db.document_collectors.", "storage.db.graph_field_plan.", "storage.db.owned_keys.", "storage.db.read_projection.", "storage.db.replay_vector_collectors.", "storage.db.publication_recovery_owner.", "ownership init releases", "generator config ownership" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_local_maintenance_tests = addCuratedTestRunArtifact(b, local_maintenance_tests, local_maintenance_tests.filters);
    b.step("antfly-local-maintenance-test", "Run local maintenance requirement and recovery contract regressions").dependOn(&run_local_maintenance_tests.step);

    const large_table_recovery_tests = b.addTest(.{
        .name = "large-table-recovery-tests",
        .root_module = db_test_mod,
        .filters = &.{ "db ordered artifact inventory producer", "ordered artifact inventory producer definition", "ordered artifact inventory producer template", "ordered artifact inventory completion", "producer scheduler coverage", "text backfill retains separate scan", "text backfill can retry either cursor", "text backfill isolates merge", "force text compaction supersedes", "text merge task carries concurrent deletes" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-large-table-recovery-test", "Verify productive coverage cadence and index-scoped backfill merge admission").dependOn(&addCuratedTestRunArtifact(b, large_table_recovery_tests, large_table_recovery_tests.filters).step);

    const coverage_publication_tests = b.addTest(.{
        .name = "coverage-publication-tests",
        .root_module = db_test_mod,
        .filters = &.{ "db managed admission cannot deadlock replay coverage deletion", "producer readiness local receipt migration", "replay source enrichment", "model aware media vector labels rebuild from stored vectors", "privacy local completed source replay rearms missing consumer receipts", "db completed managed admission emits an initial build clear edge" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-coverage-publication-test", "Verify replay coverage under catalog publication and receipt migration")
        .dependOn(&addFilteredTestRunArtifact(b, coverage_publication_tests).step);

    const producer_maintenance_tests = b.addTest(.{
        .name = "producer-maintenance-tests",
        .root_module = db_test_mod,
        .filters = &.{ "artifact projection construction releases", "overwritten document keys release", "db lookup includes unified artifact projection", "db enrichment reconfigure", "async dense catch-up", "async context dense catch-up", "dense target advance is not blocked", "target advance maintenance handoff", "target advance stuck tracking", "target advance debt logging", "db bulk ingest write commits", "db bulk ingest resolves transforms", "db bulk ingest applies pure-doc", "db bulk ingest keeps direct writes visible", "db relational mode stores authoritative", "relational initial storage mode cannot strand schemaless transaction intents", "owned db reconciles published schema indexes", "db ordered artifact inventory producer", "storage.db.artifact_completion_progress.", "storage.hot_standby durable outbox recovery", "db coordinated ttl", "db ttl cleanup rechecks", "db ttl cleanup defers", "portable activation retry", "db portable activation gate", "db quarantined index self-heals", "db targeted quarantine retry", "db dispatches generated document child range", "document child range partition preserves", "db retries remote document child range", "db managed visibility hook rehydrates", "db dense auto bulk finish wakes weak-sync", "db searches fail fast without joining portable", "db enrichment status changes notify", "enrichment status publication keeps progress advanced before write admission", "enrichment applied checkpoint stays degraded until runtime status clears", "relational columnar maintenance survives", "relational columnar artifact backoff", "owned DB open starts self-retaining workers", "resident index repair scheduler", "db enrichment restart supervisor", "db structural mutation autonomously retries", "db graph endpoint cleanup pages", "db dense target reads atomic", "document collectors release", "db computeEnrichments", "db extractEnrichments", "materialized preserved sources", "db managed admission", "db graph ownership restore", "db restore graph ownership replay", "native publication finalization forwards raced source completion", "db runtime-only status overlay preserves a resident enrichment worker" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("antfly-producer-maintenance-test", "Run durable producer, publication recovery, and TTL observation regressions").dependOn(&addCuratedTestRunArtifact(b, producer_maintenance_tests, producer_maintenance_tests.filters).step);

    // A small independently compilable entry point for work-count regressions
    // and repeated measurements. The ordinary storage gate also owns them.
    const storage_work_contract_tests = b.addTest(.{
        .name = "storage-work-contract-tests",
        .root_module = antfly_test_mod,
        .filters = &.{
            "relational columnar bound selection and late projection match primary semantics",
            "relational columnar bound scan has bounded plans and primary reads",
            "db graph metric runtime planned scheduler sweeps pagerank across reopened handles",
            "db graph metric runtime default gate runUntilIdle publishes configured graph pagerank metrics",
            "graph metric control namespace keys allocate exactly once",
            "graph metric vector chunks publish pagerank eigenvector and hits with sparse filtered ordinals",
            "flat traversal does not treat a full candidate heap",
            "hbc monotone insertion has bounded split and save work",
            "lite restore staging accepts aflite input for normal restore",
            "lite portable backup roundtrips through normal table backup APIs",
            "storage.lite.native.test.",
            "storage.lite.index_storage.test.",
            "storage.db.doc_set.",
            "db doc set planning stats record ordinal bitmap promotion",
            "compaction phase handoff bounds memory and preserves epoch validation",
        },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_storage_work_contract_tests = addCuratedTestRunArtifact(b, storage_work_contract_tests, storage_work_contract_tests.filters);
    b.step("storage-work-contract-test", "Run storage boundary and bounded-work regressions").dependOn(&run_storage_work_contract_tests.step);

    const dense_selection_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &.{ "one percent native filter routes through integrated dense search exactly", "native dense residual batches cross named callbacks" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("native-dense-selection-test", "Verify exact lake dense-ID callback intersection and empty selections")
        .dependOn(&addFilteredTestRunArtifact(b, dense_selection_tests).step);

    const release_scale_tests = b.addTest(.{
        .root_module = db_test_mod,
        .filters = &release_scale_test_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    const run_release_scale_tests = addCuratedTestRunArtifact(b, release_scale_tests, &release_scale_test_filters);
    const release_scale_test_step = b.step(
        "release-scale-test",
        "Run corpus-scale ANN, full-text, bitmap, and compaction regressions",
    );
    release_scale_test_step.dependOn(&run_release_scale_tests.step);

    const db_restore_identity_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{
            "db restore snapshot repeatedly validates run-backed doc identity metadata",
            "db portable restore cancellation leaves the enrichment drain resumable",
            "db restore owner converges rediscovered dense projection intent",
        },
    });
    const run_db_restore_identity_tests = addFilteredTestRunArtifact(b, db_restore_identity_tests);
    const db_restore_identity_step = b.step("antfly-storage-db-restore-identity-test", "Verify restore identity and resumable enrichment and index repair");
    db_restore_identity_step.dependOn(&run_db_restore_identity_tests.step);

    const db_handoff_reopen_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db empty-generation install receipt survives hidden to public owner reopen"},
    });
    const run_db_handoff_reopen_tests = addFilteredTestRunArtifact(b, db_handoff_reopen_tests);
    b.step("antfly-storage-db-handoff-reopen-test", "Run hidden-to-public generation handoff receipt persistence regression")
        .dependOn(&run_db_handoff_reopen_tests.step);

    const db_native_fk_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{ "db native FK generation receipts", "db owner reopen pins old child schema" },
    });
    const run_db_native_fk_tests = addFilteredTestRunArtifact(b, db_native_fk_tests);
    b.step("antfly-storage-native-fk-test", "Run native and replicated FK publication receipt recovery tests")
        .dependOn(&run_db_native_fk_tests.step);
    unit_test_step.dependOn(&run_db_native_fk_tests.step);

    // These focused regressions protect production paths introduced by this
    // branch. Keep them in the PR/base gate instead of defining orphan steps
    // that run only when invoked manually.
    unit_test_step.dependOn(&run_lib_api_derived_coverage_tests.step);
    unit_test_step.dependOn(&run_lib_api_storage_authority_tests.step);
    unit_test_step.dependOn(&run_lib_api_connections_tests.step);
    unit_test_step.dependOn(&run_api_table_writes_production_regression_unit_tests.step);

    const db_restore_managed_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = selectTestFilters(b, &.{
            "native backup origin",
            "db native snapshot exports self-contained generation",
            "db native snapshot LEANN restore",
            "db republish managed primary",
            "db restore snapshot recreates logical store for durable lsm primary backend",
            "db native deferred restore",
            "db restore snapshot replays managed chunked dense embeddings",
            "vector rebuild payload flushes before overflow",
            "db restore staged pages preserve publication audiences",
            "db restore graph ownership",
            "db embedded restore unbinds server audiences across encrypted Lite write batches",
            "relational runtime-only and mixed schema epochs survive portable restore",
            "native restore backend configuration is resolved exactly once",
            "native restore filesystem publication rejects non-publishable storage capabilities",
        }),
    });
    const run_db_restore_managed_tests = addFilteredTestRunArtifact(b, db_restore_managed_tests);
    const db_restore_managed_step = b.step("antfly-storage-db-restore-managed-test", "Run focused managed native restore DB tests");
    db_restore_managed_step.dependOn(&run_db_restore_managed_tests.step);

    const provisioned_write_cache_failed_close_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"provisioned write cache invalidation closes failed managed enrichment db without aborting"},
    });
    const run_provisioned_write_cache_failed_close_tests = addFilteredTestRunArtifact(b, provisioned_write_cache_failed_close_tests);
    const provisioned_write_cache_failed_close_step = b.step(
        "provisioned-write-cache-failed-close-test",
        "Run the focused provisioned write-cache failed-enrichment close regression",
    );
    provisioned_write_cache_failed_close_step.dependOn(&run_provisioned_write_cache_failed_close_tests.step);

    const provisioned_query_visibility_tests = @import("linked_tests.zig").addPair(b, .{
        .name = "api-table-write-visibility-tests",
        .root_module = api_table_writes_docid_test_mod,
        .filters = &.{
            "provisioned table write source invalidates cached query db after managed dense replay becomes visible",
            "managed visibility publish hook updates runtime status cache from live writer",
            "provisioned read preparation invalidates readers without closing dirty writer cache",
            "provisioned read preparation does not block on same-table batch after early dirty publication",
            "provisioned table write source runtime status does not inspect read cache hbc stats when dirty",
            "provisioned table write source read cache overlay preserves live replay status",
            "read preparation keeps write cache dirty while auto bulk ingest is active",
            "runtime status request does not finish expired auto bulk ingest",
            "managed startup catch-up ignores stale dirty bit after writer cache entry is gone",
            "provisioned table write source deinit drains restore repair work group",
        },
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    }, api_tests_addTests_result.write_implementation_tests);
    const run_provisioned_query_visibility_tests = provisioned_query_visibility_tests.run(b);
    const run_provisioned_query_visibility_unit_tests = provisioned_query_visibility_tests.run(b);
    run_provisioned_query_visibility_unit_tests.step.dependOn(&run_api_table_writes_production_regression_unit_tests.step);
    const provisioned_query_visibility_step = b.step(
        "provisioned-query-visibility-test",
        "Run the focused managed dense query-visibility cache invalidation regression",
    );
    provisioned_query_visibility_step.dependOn(&run_provisioned_query_visibility_tests.step);
    unit_test_step.dependOn(&run_provisioned_query_visibility_unit_tests.step);

    const db_embeddings_update_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db document _embeddings update vector index and strip stored special fields"},
    });
    const run_db_embeddings_update_tests = addFilteredTestRunArtifact(b, db_embeddings_update_tests);
    const db_embeddings_update_step = b.step("antfly-storage-db-embeddings-update-test", "Run the explicit _embeddings update DB test");
    db_embeddings_update_step.dependOn(&run_db_embeddings_update_tests.step);

    const db_merge_cutover_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db merge-style cutover preserves enrichment resume and fencing across reopen"},
    });
    const run_db_merge_cutover_tests = addFilteredTestRunArtifact(b, db_merge_cutover_tests);
    const db_merge_cutover_step = b.step("antfly-storage-db-merge-cutover-test", "Run the merge cutover enrichment reopen DB test");
    db_merge_cutover_step.dependOn(&run_db_merge_cutover_tests.step);

    const alias_storage_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = db_test_mod, .filters = &.{"index alias storage fences"} });
    b.step("antfly-index-alias-storage-test", "Verify alias generation assertions under real storage read leases").dependOn(&addFilteredTestRunArtifact(b, alias_storage_tests).step);
    const index_document_native_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = db_test_mod, .filters = &.{"index document checkpoint native storage"} });
    b.step("antfly-index-document-native-test", "Verify indexed document source guards, cleanup and native lease takeover").dependOn(&addFilteredTestRunArtifact(b, index_document_native_tests).step);
    const db_shared_embedding_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db shared embedding enrichment feeds multiple dense indexes"},
    });
    const run_db_shared_embedding_tests = addFilteredTestRunArtifact(b, db_shared_embedding_tests);
    const db_shared_embedding_step = b.step("antfly-storage-db-shared-embedding-test", "Run the shared embedding enrichment DB test");
    db_shared_embedding_step.dependOn(&run_db_shared_embedding_tests.step);

    const db_dense_parent_paging_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db dense parent paging fetches enough chunk hits before grouping"},
    });
    const run_db_dense_parent_paging_tests = addFilteredTestRunArtifact(b, db_dense_parent_paging_tests);
    const db_dense_parent_paging_step = b.step("antfly-storage-db-dense-parent-paging-test", "Run the dense parent paging enrichment DB test");
    db_dense_parent_paging_step.dependOn(&run_db_dense_parent_paging_tests.step);

    const db_split_replay_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = db_test_mod,
        .filters = &.{"db split replay fixtures stay green"},
    });
    const run_db_split_replay_tests = addFilteredTestRunArtifact(b, db_split_replay_tests);
    const db_split_replay_step = b.step("db-split-replay-fixtures", "Run only the DB split replay fixture tests");
    db_split_replay_step.dependOn(&run_db_split_replay_tests.step);

    const sparse_test_mod = makeStorageModule(b, "pkg/antfly/src/sparse_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(sparse_test_mod);
    antfly_imports.storage_boundary.configureSources(sparse_test_mod, false, false);
    sparse_test_mod.addImport("bloom", bloom_mod);
    sparse_test_mod.addImport("antfly-json", json_mod);
    sparse_test_mod.addImport("antfly_runtime_abi", antfly_imports.runtime_abi);
    sparse_test_mod.addImport("antfly_cache_budget", antfly_imports.cache_budget);
    sparse_test_mod.addImport("antfly_runtime_fs", antfly_imports.runtime_fs);
    sparse_test_mod.addImport("antfly_cancellation", antfly_imports.cancellation);
    // Sparse lifecycle tests reach BackendRuntime through shared storage code;
    // its lazy PDF lane is part of that module graph even when the test itself
    // does not render a document.
    sparse_test_mod.addImport("antfly_pdf", pdf_mod);
    // Sparse owns its index tests. The inventory audit found these dependency
    // tests had no other unit owner; retain them explicitly while removing
    // duplicated storage integration tests.
    const sparse_dependency_filters = [_][]const u8{
        "common.bounded_worker_lane.",
        "common.maintenance_scheduler.",
        "common.test_directory.",
        "backend runtime API lane leases expose and release the interface",
        "backend runtime control lane leases are isolated from API leases",
        "backend runtime durable lane leaves inline failed jobs owned by caller",
        "backend runtime durable lane runs inline jobs",
        "backend runtime exposes native API filesystem IO separately",
        "backend runtime inference lane has an isolated bounded executor",
        "backend runtime native API lane preserves filesystem errors across executors",
        "backend runtime rejects API lane leases after shutdown begins",
        "backend runtime rejects control lane leases after shutdown begins",
        "backend runtime separates native operation IO from outbound network IO",
        "backend runtime threaded durable lane rejects jobs after owner close",
        "backend runtime threaded durable lane isolates bounded transaction recovery",
        "storage.sim_runtime.",
    };
    const sparse_unit_tests = b.addTest(.{
        .root_module = sparse_test_mod,
        .filters = &(.{"sparse."} ++ sparse_dependency_filters),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const sparse_incarnation_tests = b.addTest(.{
        .root_module = sparse_test_mod,
        .filters = &.{"sparse incarnation"},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("sparse-incarnation-test", "Run exact sparse ordinal replacement, compaction and restart regressions")
        .dependOn(&addFilteredTestRunArtifact(b, sparse_incarnation_tests).step);
    const run_sparse_unit_tests = addCuratedTestRunArtifact(b, sparse_unit_tests, &.{"sparse."});
    const run_sparse_dependency_tests = addCuratedTestRunArtifact(b, sparse_unit_tests, &sparse_dependency_filters);
    b.step("storage-foundation-test", "Run common worker and storage runtime fixtures").dependOn(&run_sparse_dependency_tests.step);
    unit_test_step.dependOn(&run_sparse_dependency_tests.step);
    const sparse_test_step = b.step("sparse-test", "Run sparse index unit tests");
    sparse_test_step.dependOn(&run_sparse_unit_tests.step);

    const derived_log_test_mod = makeStorageModule(b, "pkg/antfly/src/derived_log_test_root.zig", target, optimize, build_options, platform_mod, hash_mod);
    antfly_imports.configureRuntimeContracts(derived_log_test_mod);
    derived_log_test_mod.addImport("bloom", bloom_mod);
    const derived_log_unit_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = derived_log_test_mod,
    });
    const run_derived_log_unit_tests = b.addRunArtifact(derived_log_unit_tests);

    const derived_log_test_step = b.step("derived-log-test", "Run storage/db/derived/derived_log unit tests");
    derived_log_test_step.dependOn(&run_derived_log_unit_tests.step);

    // The root storage filter used to produce one roughly 2,400-test codegen
    // unit. Split it by implementation domain so CI never has to retain the
    // complete DB, HA, LSM, Lite, and storage utility test graph in one compiler
    // process. These compile-time prefixes are disjoint; the existing runtime
    // filters below continue to own overlap and caller-selected filtering.
    const unit_storage_shard_filters = [_][]const []const u8{
        &.{"storage.db.algebraic."},
        &.{
            "storage.db.derived.",
            "storage.db.enrichment.",
        },
        &.{
            "storage.db.catalog.",
            "storage.db.maintenance.",
            "storage.db.query.",
        },
        &.{
            "storage.db.aggregations.",
            "storage.db.aggregation_doc_values.",
            "storage.db.aggregations_contract.",
            "storage.db.apply_rw_lock.",
            "storage.db.artifact_ids.",
            "storage.db.artifact_activation_boundary.",
            "storage.db.artifact_asset_publication.",
            "storage.db.artifact_authored_acceptance.",
            "storage.db.artifact_catalog_activation.",
            "storage.db.artifact_catalog_view.",
            "storage.db.artifact_chunk_cursor.",
            "storage.db.artifact_chunk_generation.",
            "storage.db.artifact_chunk_inventory_progress.",
            "storage.db.artifact_chunk_manifest.",
            "storage.db.artifact_chunk_publication.",
            "storage.db.artifact_chunk_scan_position.",
            "storage.db.artifact_chunk_staging.",
            "storage.db.artifact_chunk_vector_cursor.",
            "storage.db.artifact_chunk_vector_publication.",
            "storage.db.artifact_completion_plan.",
            "storage.db.artifact_completion_progress.",
            "storage.db.artifact_extraction_generation.",
            "storage.db.artifact_generation_scope.",
            "storage.db.artifact_graph_publication.",
            "storage.db.dag_activation_contract.",
            "storage.db.dag_graph_effects.",
            "storage.db.artifact_inventory.",
            "storage.db.artifact_native_stream.",
            "storage.db.prepared_producer_acceptance.",
            "storage.db.artifact_producer_context.",
            "storage.db.artifact_producer_dispatch.",
            "storage.db.artifact_producer_input.",
            "storage.db.artifact_producer_obligations.",
            "storage.db.artifact_producer_readiness.",
            "storage.db.model_replay_guard.",
            "storage.db.artifact_reprocess_intent.",
            "storage.memory_budget.",
            "storage.test_allocator.",
            "storage.db.artifact_producer_provenance.",
            "storage.db.artifact_producer_retry.",
            "storage.db.artifact_producer_validation.",
            "storage.db.artifact_projection_certificate.",
            "storage.db.artifact_projection_epoch.",
            "storage.db.artifact_publication.",
            "storage.db.artifact_publication_owner.",
            "storage.db.artifact_publication_resolution.",
            "storage.db.artifact_publication_transport.",
            "storage.db.artifact_producer_scheduler.",
            "storage.db.publication_outbox_recovery.",
            "storage.db.document_child_range_manifest.",
            "storage.db.document_child_range_effects.",
            "storage.db.document_child_range_outbox.",
            "storage.db.quarantine_recovery.",
            "storage.db.independent_maintenance.",
            "storage.db.index_repair_scheduler.",
            "source recovery scheduler rotates source jobs within one table",
            "db dense target coverage reads one immutable primary commit epoch",
            "inline resolver replacement producer pages bound physical records bytes and deadlines",
            "producer readiness local receipt migration retires only after source and checkpoint proof",
            "db managed vector admission durably seeds missing enrichment artifacts",
            "storage.db.graph_cleanup_owner.",
            "storage.db.native_projection_owner.",
            "storage.db.runtime_restart_owner.",
            "storage.db.cleanup_job_owner.",
            "storage.db.query_visibility.",
            "storage.db.source_pin_cleanup_owner.",
            "storage.db.applied_sequence_coalescer.",
            "storage.db.bulk_ingest_session.",
            "storage.db.target_advance_tracker.",
            "storage.db.schema_reconcile_owner.",
            "storage.db.dense_catch_up_session_owner.",
            "storage.db.enrichment_runtime_owner.",
            "storage.db.coalesced_job_admission.",
            "storage.db.dense_publication_admission.",
            "storage.db.local_runtime_owner.",
            "storage.db.context_api.",
            "storage.db.context_dependency_db.",
            "storage.db.context_host_json.",
            "storage.db.context_host_wire.",
            "storage.db.embedding_activity_cache.",
            "storage.db.managed_admission_owner.",
            "storage.db.result_collectors.",
            "storage.db.materialized_sources.",
            "storage.db.graph_restore_materialization.",
            "storage.db.status_projection.",
            "storage.db.document_collectors.",
            "storage.db.graph_endpoint_resolutions.",
            "storage.db.graph_mention_projection.",
            "storage.db.graph_field_plan.",
            "storage.db.owned_keys.",
            "storage.db.read_projection.",
            "storage.db.privacy_read.",
            "storage.db.replay_vector_collectors.",
            "storage.db.publication_recovery_owner.",
            "storage.db.artifact_publication_transport_codec.",
            "storage.db.artifact_publication_wire.",
            "storage.db.artifact_catalog_proposal.",
            "storage.db.artifact_reconcile.",
            "storage.db.artifact_reconcile_intent.",
            "storage.db.artifact_semantics.",
            "storage.db.artifact_source_gap.",
            "storage.db.artifact_stream_census.",
            "storage.db.artifact_stream_checkpoint.",
            "storage.db.artifact_stream_observation.",
            "storage.db.artifact_stream_progress.",
            "storage.db.artifact_unit_dispatch.",
            "storage.db.artifact_unit_jobs.",
            "storage.db.artifact_unit_progress.",
            "storage.db.artifact_unit_scope_cursor.",
            "storage.db.artifact_seed_chunks.",
            "storage.db.artifact_seed_plan.",
            "storage.db.artifact_seeds.",
            "storage.db.artifact_vector_set.",
            "storage.db.graph_mutation_scopes.",
            "storage.db.merge_artifact_catalog.",
            "storage.db.merge_proof_adoption.",
            "storage.db.online_graph_artifacts.",
            "storage.db.online_graph_receiver_test.",
            "storage.db.online_vector_artifacts.",
            "storage.db.online_vector_snapshot.",
            "storage.db.relational.",
            "storage.db.source_artifact_batch.",
            "storage.db.source_artifact_file.",
            "storage.db.source_proof_batch.",
            "storage.db.backfill_state.",
            "storage.db.batcher.",
            "storage.db.lookup_key_scratch.",
            "storage.db.document_read_scratch.",
            "storage.db.config.",
            "storage.db.native_query_reuse.",
            "storage.db.runtime_callbacks.",
            "storage.db.apply_receipts.",
            "storage.db.durable_outbox.",
            "storage.db.durable_outbox_store.",
            "storage.db.primary_effect.",
            "storage.db.graph_edge_types.",
            "storage.db.replication_contract.",
            "storage.db.replication_ingress.",
            "storage.db.replication_effects.",
            "storage.db.commit_integration.",
            "storage.db.replication_record.",

            "storage.db.column_read_cache.",
            "storage.db.column_scan_plan.",
            "storage.db.column_source.",
            "storage.db.db.",
            "storage.db.artifact_graph_completion.",
            "storage.db.artifact_input_test.",
            "storage.db.entity_alias_curation.",
            "storage.db.group_prior_context.",
            "storage.db.group_prior_scan.",
            "storage.db.group_source_apply.",
            "storage.db.group_source_baseline.",
            "storage.db.group_source_bytes.",
            "storage.db.group_source_debt.",
            "storage.db.group_source_identity.",
            "storage.db.group_source_index.",
            "storage.db.group_source_mutations.",
            "storage.db.group_source_lease_test.",
            "storage.db.group_source_owner_identity.",
            "storage.db.group_source_propagation_test.",
            "storage.db.group_source_reads.",
            "storage.db.group_source_retirement.",
            "storage.db.group_source_snapshot.",
            "storage.db.group_source_state.",
            "storage.db.group_source_transfer.",
            "storage.db.group_source_worker.",
            "storage.db.group_sources.",
            "storage.db.resolver_authority.",
            "storage.db.resolver_curation.",
            "storage.db.resolver_domain.",
            "storage.db.resolver_query_context.",
            "storage.db.resolver_static_profiles.",
            "storage.db.passage_cold_cover.",
            "storage.db.passage_cover.",
            "storage.db.dense_exact.",
            "storage.db.doc_filter_wire.",
            "storage.db.doc_identity.",
            "storage.db.doc_set.",
            "storage.db.document_content_hash.",
            "storage.db.document_extraction_merge.",
            "storage.db.document_mapper.",
            "storage.db.document_query.",
            "storage.db.generation_lifecycle.",
            "storage.db.graph_runtime.",
            "storage.db.graph_asset_state.",
            "storage.db.graph_edge_contender.",
            "storage.db.graph_retirement_config.",
            "storage.db.graph_retirement_seal.",
            "storage.db.empty_generation_handoff.",
            "storage.db.receipt_position.",
            "storage.db.graph_edge_ttl_expiration.",
            "storage.db.graph_edge_ttl_tombstone.",
            "storage.db.graph_state_name.",
            "storage.db.guarded_vector_merge.",
            "storage.db.lease.",
            "storage.db.memory_cycles.",
            "storage.db.merge_contract.",
            "storage.db.merge_guarded_rollback.",
            "storage.db.merge_page_system_test.",
            "storage.db.merge_page_wire.",
            "storage.db.online_merge_io.",
            "storage.db.online_integrity_shadow.",
            "storage.db.online_merge_io_contract.",
            "storage.db.online_merge_receiver.",
            "storage.db.online_merge_snapshot.",
            "storage.db.online_source.",
            "storage.db.native_backup_origin.",
            "storage.db.source_pin.",
            "storage.db.source_pin_gc.",
            "storage.db.source_publication_job.",
            "storage.db.split_embeddings.",
            "storage.db.mod.",
            "storage.db.native_backup.",
            "storage.db.core.",
            "storage.db.native_query_cut.",
            "storage.db.native_query_cut_contract.",
            "storage.db.native_query_remote_storage.",
            "storage.db.native_query_warming.",
            "storage.db.snapshot_staging.",
            "storage.db.ownership.",
            "storage.db.planning_stats.",
            "storage.db.planning_bindings.",
            "storage.db.promotion_runtime.",
            "storage.db.publication.",
            "storage.db.query_metrics.",
            "storage.db.range_state.",
            "storage.db.retirement_set_summary.",
            "storage.db.row_policy_gate.",
            "storage.db.authority_invalidation.",
            "storage.db.row_policy_bundle.",
            "storage.db.execution_resources.",
            "storage.db.restore_staging.",
            "storage.db.restore_staging_contract.",
            "storage.db.restore_generation_admissions.",
            "storage.db.schema_cache_admission.",
            "storage.db.schema_registry.",
            "storage.db.table_catalog.",
            "storage.db.resolution_handoff.",
            "storage.db.resolution_runtime.",
            "storage.db.repair_failure.",
            "storage.db.root_identity.",
            "storage.db.root_signing_identity.",
            "storage.db.foreign_key_validation.",
            "storage.db.graph_statement_snapshot_test.",
            "storage.db.logical_replication_outbox.",
            "storage.db.logical_replication_outbox_contract.",
            "storage.db.logical_replication_prepare_frame.",
            "storage.db.logical_replication_request.",
            "storage.db.logical_replication_terminal_frame.",
            "storage.db.mutation_coalescing.",
            "storage.db.mutation_materialization.",
            "storage.db.native_empty_generation.",
            "storage.db.native_empty_image_attempt.",
            "storage.db.native_empty_origin.",
            "storage.db.prepared_graph_effects.",
            "storage.db.raw_graph_read_lease.",
            "storage.db.replication_source_apply_store.",
            "storage.db.replication_source_commit_participant.",
            "storage.db.row_policy_schema_pair_test.",
            "storage.db.temporal_delta.",
            "storage.db.temporal_integrity_contract.",
            "storage.db.timeline_vector_proof.",
            "storage.db.text_analysis_config.",
            "storage.db.snapshot_admission.",
            "storage.db.template_remote_stub.",
            "storage.db.template_stub.",
            "storage.db.text_memory_stats.",
            "storage.db.transform.",
            "storage.db.mutation_commit_disposition_test.",
            "storage.db.commit_requirements.",
            "storage.db.mutation_admission.",
            "storage.db.mutation_plan.",
            "storage.db.operation_metrics.",
            "storage.db.operation_trace.",
            "storage.db.transform_read_plan.",
            "storage.db.typed_doc_values_coverage.",
            "storage.db.types.",
            "storage.vector_migration_offline.",
        },
        &.{ "storage.hot_standby.", hot_standby_protocol_test_filter },
        &.{
            "storage.lite.",
            "storage.lsm.",
            "storage.lsm_backend.",
            "storage.lsm_backend_sim_test.",
            "storage.lsm_vopr.",
        },
        &.{
            "storage.backend_adapter.",
            "storage.backend_scan.",
            "storage.transaction_cohort_proof.",
            "storage.document_revision_control.",
            "storage.document_revision_reservation.",
            "storage.graph_read_snapshot.",
            "storage.pessimistic_lock.",
            "storage.publication_prepare_sink.",
            "storage.raw_graph_read_lease.",
            "storage.read_consistency.",
            "storage.row_heap.",
            "storage.row_heap_benchmark.",
            "storage.row_heap_restore_test.",
            "storage.row_heap_scope.",
            "storage.sql_population_cohort_test.",
            "storage.transaction_decision_owner.",
            "storage.transaction_debt.",
            "storage.artifact_payload.",
            "storage.artifact_footprint.",
            "storage.artifact_spool.",
            "storage.authenticated_stream.",
            "storage.artifact_input_capture.",
            "storage.artifact_publication_dispatch.",
            "storage.prepared_score_plan.",
            "storage.projection_seal.",
            "storage.retained_frame.",
            "storage.retained_receipt.",
            "storage.verified_retained_frame.",
            "storage.admission_waiter.",
            "storage.dense_work_admission.",
            "storage.maintenance_signal.",
            "storage.projection_page_cache.",
            "storage.projection_read_trace.",
            "storage.range_protection.",
            "storage.relational_read_set.",
            "storage.retained_read_registry.",
            "storage.row_identity.",
            "storage.statement_range.",
            "storage.statement_timeline.",
            "storage.statement_read_fence.",
            "storage.embedded_graph_catalog.",
            "storage.read_session_contract.",
            "storage.read_session_values.",
            "storage.prepared_score_request.",
            "storage.document_mutation_revision.",
            "storage.source_authority.",
            "storage.committed_frame.",
            "storage.control_field_defaults.",
            "storage.committed_history.",
            "storage.history_admission_wire.",
            "storage.history_decision_wire.",
            "storage.history_grant_wire.",
            "storage.history_ordered.",
            "storage.history_page_wire.",
            "storage.history_publication_wire.",
            "storage.history_resolution_wire.",
            "storage.source_admission.",
            "storage.source_checkpoint.",
            "storage.source_checkpoint_read.",
            "storage.source_effects.",
            "storage.source_legacy_terminal_ordered.",
            "storage.source_plan_storage.",
            "storage.source_plan_wire.",
            "storage.source_producer_policy.",
            "storage.source_scope.",
            "storage.source_scope_control.",
            "storage.source_scope_ordered.",
            "storage.source_scope_rebind_test.",
            "storage.source_scope_retirement.",
            "storage.source_transaction.",
            "storage.transaction_completion.",
            "storage.typed_json.",
            "storage.vector_payload_store.",
            "storage.vector_wal_view.",
            "storage.write_amplification_trace.",
            "storage.backend_conformance_test.",
            "storage.backend_erased.",
            "storage.backend_types.",
            "storage.background_runtime.",
            "storage.backup_bundle.",
            "storage.backup_bundle_io.",
            "storage.backup_manifest_attestation.",
            "storage.native_backup_signers.",
            "storage.backup_codec.",
            "storage.encrypted_backup.",
            "storage.backup_restore.",
            "storage.backup_repository.",
            "storage.coverage_identity.",
            "storage.data_raft_projection_wire.",
            "storage.db_split_vopr.",
            "storage.derived_log_test_root.",
            "storage.docstore.",
            "storage.enrichment.",
            "storage.engine.",
            "storage.logical_source.",
            "storage.db.field_projection_source.",
            "storage.db.flight.",
            "storage.source_value_identity.",
            "storage.document_projection.",
            "storage.lifetime_memory.",
            "storage.linked_allocation_probe.",
            "storage.owner_slabs.",
            "storage.filesystem_capacity.",
            "storage.generation_publication.",
            "storage.hbc_adapter.",
            "storage.leann_filter.",
            "storage.leann_store.",
            "storage.leann_replica.",
            "storage.leann_replicated.",
            "storage.hierarchy_navigation.",
            "storage.index_manager_vopr.",
            "storage.internal_keys.",
            "storage.sort_strings.",
            "storage.kernel_owner_client.",
            "storage.kernel_wal_wire.",
            "storage.write.",
            "storage.maintenance.",
            "storage.managed_operation.",
            "storage.protected_text_segment.",
            "storage.mem_backend.",
            "storage.mem_ordered.",
            "storage.native_catalog_backend.",
            "storage.commit_participant.",
            "storage.object_storage.",
            "storage.persistent.",
            "storage.persistent_vopr.",
            "storage.portable_backup.",
            "storage.portable_wal.",
            "storage.benchmark_device_io.",
            "storage.benchmark_payload_aliases.",
            "storage.dense_perf_experiments.",
            "storage.posting_checkpoint_pause.",
            "storage.posting_refresh_progress.",
            "storage.posting_rewrite_window.",
            "storage.primary_ranges_bench.",
            "storage.projection_ranges.",
            "storage.refinement_blocks_bench.",
            "storage.vector_admission_bench.",
            "storage.vector_segment_membership.",
            "storage.wal_io_policy.",
            "storage.posting_segment_store.",
            "storage.posting_directory_reads_bench.",
            "storage.resource_manager.",
            "storage.retained_effects.",
            "storage.rewrite_program_cache.",
            "storage.rewrite_tail_spool.",
            "storage.source_proof_registry.",
            "storage.source_pin_state.",
            "storage.source_snapshot.",
            "storage.restore_owner.",
            "storage.restore_decoder_cache.",
            "storage.relational_index.",
            "storage.replica_protection.",
            "storage.rowsource.",
            "storage.schema.",
            "storage.schema_spool.",
            "storage.shard.",
            "storage.sim_fixture.",
            "storage.sim_runtime.",
            "storage.transactions.",
            "storage.transaction_vopr.",
            "storage.ttl.",
            "storage.vector_block_store.",
            "storage.vector_fetch_batches_bench.",
            "storage.vector_member_bindings.",
            "storage.vector_member_bindings_bench.",
            "storage.vector_member_directory.",
            "storage.vopr_durable_job_lane.",
            "storage.wal.",
            "storage.wal_vopr.",
        },
    };
    const unit_storage_db_core_shard_index = 3;
    // CI run 35277188581 measured the previous lanes at 232s / 887s.
    // Moving relational columnar and source-vector cases to the category lane
    // balances the recorded work without another compiler or test process.
    // The complement excludes these same filters, preserving unique execution.
    const unit_storage_db_core_lane_filters = [_][]const u8{
        "db restore",
        "db explicit doc-id",
        "db artifact repair",
        "db document",
        "db dense",
        "db split",
        "relational columnar",
        "source vector",
    };
    // Nested imported test names contain storage.db.db and survive its compile
    // filter. The enrichment owner already executes them in storage-support,
    // including when this standalone gate runs without aggregate ownership rules.
    const unit_storage_db_core_skip_filters = [_][]const u8{
        "storage.db.enrichment.enrichment_runtime.test.",
    };
    const unit_storage_recall_filters = [_][]const u8{"HBC recall"};
    const unit_storage_sharded_test_step = b.step(
        "unit-storage-test",
        "Run the storage portion of the default antfly-unit-test target in bounded codegen shards",
    );
    unit_storage_sharded_test_step.dependOn(&run_unit_server_db_tests.step);
    unit_storage_sharded_test_step.dependOn(&run_kernel_owner_abi_tests.step);
    // Ordinals are a separately configured module; importing their sources in
    // the storage manifest would give each file two module owners.
    unit_storage_sharded_test_step.dependOn(&b.top_level_steps.get("storage-ordinal-core-test").?.step);
    unit_test_step.dependOn(&b.top_level_steps.get("storage-ordinal-core-test").?.step);
    const unit_storage_shard_audit = b.addSystemCommand(&.{"python3"});
    unit_storage_shard_audit.addFileArg2(b.path("tools/audit_storage_test_shards.py"), .{ .make_absolute = true });
    unit_storage_shard_audit.addArg("--root");
    unit_storage_shard_audit.addDirectoryArg(b.path("pkg/antfly/src/storage"));
    unit_storage_shard_audit.addArg("--local-root");
    unit_storage_shard_audit.addDirectoryArg(b.path("pkg/antfly-embedded/src/storage"));
    unit_storage_shard_audit.addArg("--local-catalog");
    unit_storage_shard_audit.addFileArg(b.path("pkg/antfly-embedded/src/source_catalog.zig"));
    unit_storage_shard_audit.addArgs(&.{ "--local-module", "read_session_backend" });
    unit_storage_shard_audit.addFileArg(b.path(@import("../../../build_support/embedded/source_owner.zig").read_session_source_path));
    unit_storage_shard_audit.addArg("--manifest");
    unit_storage_shard_audit.addFileArg2(b.path("pkg/antfly/src/storage/test_manifest.zig"), .{ .make_absolute = true });
    for (unit_storage_shard_filters) |shard_filters| {
        for (shard_filters) |shard_filter| {
            unit_storage_shard_audit.addArgs(&.{ "--filter", shard_filter });
        }
    }
    for (@import("storage_owner_tests.zig").test_sources) |source| {
        unit_storage_shard_audit.addArg("--dedicated");
        unit_storage_shard_audit.addFileArg2(b.path(b.fmt("pkg/antfly/src/storage/{s}", .{source})), .{ .make_absolute = true });
    }
    for ([_][]const u8{ "server_db_integration_test.zig", "server_transaction_recovery.zig", "artifact_upload_recovery.zig", "server_coordinated_ttl.zig", "server_query_visibility.zig", "server_document_child_range.zig", "server_group_metadata.zig", "kernel_owner_trigger_test.zig", "metadata_raft_apply_client.zig", "auth_directory.zig" }) |source| {
        unit_storage_shard_audit.addArg("--dedicated");
        unit_storage_shard_audit.addFileArg2(b.path(b.fmt("pkg/antfly/src/storage/{s}", .{source})), .{ .make_absolute = true });
    }
    // The C API crash sweep and the write-amplification benchmarks run
    // through capi-contract-test, whose module graph carries the capi
    // wiring the storage test roots do not (both benchmarks open their DB
    // through the real capi.openLiteHandleWithRuntime seam, same reason as
    // the crash sweep).
    for ([_][]const u8{ "ordinals/root.zig", "ordinals/operations.zig", "lite/crash_consistency_capi_test.zig", "lite/write_amplification_bench_test.zig", "lite/write_amplification_cpu_bench_test.zig", "local_query_abi.zig", "kernel_owner_abi.zig", "sim_fixture.zig" }) |source| {
        unit_storage_shard_audit.addArg("--local-dedicated");
        unit_storage_shard_audit.addFileArg2(b.path(b.fmt("pkg/antfly-embedded/src/storage/{s}", .{source})), .{ .make_absolute = true });
    }
    unit_storage_shard_audit.addArg("--runtime-partition-source");
    unit_storage_shard_audit.addFileArg(b.path("pkg/antfly-embedded/src/storage/db/db.zig"));
    for (unit_storage_db_core_lane_filters) |lane_filter| {
        unit_storage_shard_audit.addArgs(&.{ "--runtime-partition-filter", lane_filter });
    }
    const uuid_default_tests = b.addTest(.{
        .name = "uuid-default-tests",
        .root_module = antfly_test_mod,
        .filters = &.{ "relational index system UUID defaults survive cold reopen and both portable restore paths without replacing historical IDs", "SQL UUID defaults backfill once through snapshot tail replay corruption cancellation and cold resume" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .max_rss = 8 * 1024 * 1024 * 1024,
    });
    uuid_default_tests.step.dependOn(&unit_storage_shard_audit.step);
    b.step("antfly-storage-uuid-default-test", "Run durable UUID defaults, portable restore and online backfill fault qualification")
        .dependOn(&addFilteredTestRunArtifact(b, uuid_default_tests).step);
    const unit_storage_shard_audit_step = b.step(
        "unit-storage-test-audit",
        "Verify every test-bearing storage module belongs to a bounded codegen shard",
    );
    unit_storage_shard_audit_step.dependOn(&unit_storage_shard_audit.step);
    const embedded_source_boundary = b.addSystemCommand(&.{"python3"});
    embedded_source_boundary.addFileArg(b.path("tools/audit_embedded_source_boundary.py"));
    embedded_source_boundary.addArgs(&.{ "--root", "pkg/antfly-embedded/src", "--entry", "embedded_root.zig", "--entry", "storage/db/db.zig", "--entry", "public_capi_root.zig" });
    const embedded_source_boundary_tests = b.addSystemCommand(&.{"python3"});
    embedded_source_boundary_tests.addFileArg2(b.path("tools/test_audit_embedded_source_boundary.py"), .{ .make_absolute = true });
    const embedded_source_boundary_step = b.step(
        "embedded-source-boundary-check",
        "Verify the authored local engine sources do not import server coordination",
    );
    embedded_source_boundary_step.dependOn(&embedded_source_boundary.step);
    embedded_source_boundary_step.dependOn(&embedded_source_boundary_tests.step);
    unit_storage_shard_audit.step.dependOn(embedded_source_boundary_step);
    const storage_runtime_filter_is_default =
        lib_storage_runtime_filters.len == 1 and
        std.mem.eql(u8, lib_storage_runtime_filters[0], "storage.");
    const engine_runtime_filters: []const []const u8 = if (storage_runtime_filter_is_default)
        &.{ "storage.", hot_standby_protocol_test_filter }
    else
        lib_storage_runtime_filters;
    // Preserve three independent compiler processes while removing four
    // repeated semantic-analysis/code-generation passes through the broad
    // Antfly test root. DB core remains isolated, the engine artifact owns HA
    // and LSM/Lite, and the support artifact owns the other four logical
    // ownership groups plus the reusable recall tests.
    var unit_storage_support_compile_filters: []const []const u8 = &.{};
    for ([_]usize{ 0, 1, 2, 6 }) |shard_index| {
        unit_storage_support_compile_filters = compileFiltersWithAnchors(
            b,
            unit_storage_support_compile_filters,
            unit_storage_shard_filters[shard_index],
        );
    }
    unit_storage_support_compile_filters = compileFiltersWithAnchors(
        b,
        unit_storage_support_compile_filters,
        &unit_storage_recall_filters,
    );
    var unit_storage_engine_compile_filters: []const []const u8 = &.{};
    for ([_]usize{ 4, 5 }) |shard_index| {
        unit_storage_engine_compile_filters = compileFiltersWithAnchors(
            b,
            unit_storage_engine_compile_filters,
            unit_storage_shard_filters[shard_index],
        );
    }

    const unit_storage_support_tests = b.addTest(.{
        .name = "storage-support-tests",
        .root_module = antfly_test_mod,
        .filters = unit_storage_support_compile_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // The consolidated ReleaseFast support artifact now peaks just over
        // 10 GiB on macOS Zig 0.16. This is a compiler scheduler reservation,
        // not a runtime memory allowance for Antfly.
        .max_rss = 12 * 1024 * 1024 * 1024,
    });
    unit_storage_support_tests.step.dependOn(&unit_storage_shard_audit.step);
    // Exclude the unit lane's fixed ownership set, not user-selected filters:
    // using lib_unit_filters here makes focused storage runs skip themselves.
    const run_unit_storage_support_tests = b.addRunArtifact(unit_storage_support_tests);
    configureUnitStorageTestRun(
        b,
        run_unit_storage_support_tests,
        lib_storage_runtime_filters,
        !storage_runtime_filter_is_default,
        &lib_unit_default_filters,
        &root_test_skip_filters,
        &.{},
        false,
    );
    unit_test_step.dependOn(&run_unit_storage_support_tests.step);
    unit_storage_sharded_test_step.dependOn(&run_unit_storage_support_tests.step);

    const unit_storage_engine_tests = b.addTest(.{
        .name = "storage-engine-tests",
        .root_module = antfly_test_mod,
        .filters = unit_storage_engine_compile_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // The consolidated ReleaseFast engine artifact reaches about 9.1 GiB
        // on current macOS Zig 0.16 builds. Reserve the measured envelope so
        // the scheduler can keep independent artifacts parallel without
        // rejecting this compiler after it crosses the stale 8 GiB estimate.
        .max_rss = 10 * 1024 * 1024 * 1024,
    });
    unit_storage_engine_tests.step.dependOn(&unit_storage_shard_audit.step);
    const run_unit_storage_engine_tests = b.addRunArtifact(unit_storage_engine_tests);
    configureUnitStorageTestRun(
        b,
        run_unit_storage_engine_tests,
        engine_runtime_filters,
        !storage_runtime_filter_is_default,
        &lib_unit_default_filters,
        &root_test_skip_filters,
        &.{},
        // This artifact owns HA, so do not apply the broad-root HA skip.
        true,
    );
    // Keep runtime memory bounded to the existing two lanes. This dependency
    // orders only the Run steps; all three artifacts remain free to compile in
    // parallel.
    run_unit_storage_engine_tests.step.dependOn(&run_unit_storage_support_tests.step);
    unit_test_step.dependOn(&run_unit_storage_engine_tests.step);
    unit_storage_sharded_test_step.dependOn(&run_unit_storage_engine_tests.step);

    const unit_storage_db_core_tests = b.addTest(.{
        .name = "storage-db-core-tests",
        .root_module = antfly_test_mod,
        .filters = unit_storage_shard_filters[unit_storage_db_core_shard_index],
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
        // The consolidated ReleaseFast DB-core artifact now peaks just over
        // 10 GiB on macOS Zig 0.16. This reserves compiler scheduling capacity;
        // it does not raise Antfly's runtime memory budget.
        .max_rss = 12 * 1024 * 1024 * 1024,
    });
    // Debug keeps a separate stack slot for every inline field branch, so
    // std.json over the batch replication payload needs more than the default
    // 8 MiB main thread. Match the 32 MiB Debug stack of the antfly binary.
    if (optimize == .debug) unit_storage_db_core_tests.stack_size = 32 * 1024 * 1024;
    unit_storage_db_core_tests.step.dependOn(&unit_storage_shard_audit.step);
    @import("../../../build_support/antfly/test_support.zig").addOwnerTestRuns(b, db_test_step, &.{
        .{ .artifact = unit_storage_support_tests, .filters = &.{"storage.db."} },
        .{ .artifact = unit_storage_db_core_tests, .filters = &.{ "storage.db.", "storage.vector_migration_offline." }, .skip_filters = unit_storage_support_compile_filters },
    }, &release_scale_test_filters);
    const unit_storage_compile_step = b.step(
        "unit-storage-compile",
        "Compile the three storage antfly-unit-test artifacts without running them",
    );
    // Request the binaries so the compiles are cacheable: Zig cannot cache a
    // compile that emits nothing, so a check-only step recompiled every time.
    // Emitting also lets the run steps reuse these exact artifacts.
    inline for (.{ unit_storage_support_tests, unit_storage_engine_tests, unit_storage_db_core_tests }) |artifact| {
        _ = artifact.getEmittedBin();
        unit_storage_compile_step.dependOn(&artifact.step);
    }

    // Zig 0.17 schedules the native build graph concurrently. Test runs depend
    // on their own artifacts, allowing execution to overlap sibling compilation
    // within the same maxrss budget. The old 0.16 Group.async workaround imposed
    // a compile-all barrier and delayed the longest runtime lanes unnecessarily.

    // Keep an explicit, opt-in equivalence check for future changes to these
    // groupings. It compiles the former seven-artifact layout and compares the
    // union of declared named tests with the default three-artifact layout.
    // Neither the baseline artifacts nor this comparison are dependencies of
    // antfly-unit-test, unit-storage-test, or antfly-storage-vectorindex-recall-test.
    const unit_storage_baseline_names = [_][]const u8{
        "storage-algebraic-baseline-tests",
        "storage-derived-enrichment-baseline-tests",
        "storage-query-catalog-baseline-tests",
        "storage-db-core-baseline-tests",
        "storage-standby-baseline-tests",
        "storage-lsm-lite-baseline-tests",
        "storage-utility-baseline-tests",
    };
    const unit_storage_baseline_max_rss = [_]usize{
        4 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
    };
    var unit_storage_baseline_tests: [unit_storage_shard_filters.len]*std.Build.Step.Compile = undefined;
    for (
        unit_storage_shard_filters,
        unit_storage_baseline_names,
        unit_storage_baseline_max_rss,
        0..,
    ) |shard_filters, shard_name, shard_max_rss, shard_index| {
        const compile_filters = if (shard_index == 6)
            compileFiltersWithAnchors(b, shard_filters, &unit_storage_recall_filters)
        else
            shard_filters;
        unit_storage_baseline_tests[shard_index] = b.addTest(.{
            .name = shard_name,
            .root_module = antfly_test_mod,
            .filters = compile_filters,
            .test_runner = .{
                .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
                .mode = .simple,
            },
            .max_rss = shard_max_rss,
        });
        unit_storage_baseline_tests[shard_index].step.dependOn(&unit_storage_shard_audit.step);
    }
    const compare_unit_storage_inventory = b.addSystemCommand(&.{"python3"});
    compare_unit_storage_inventory.setName("compare consolidated storage test inventory");
    compare_unit_storage_inventory.addFileArg2(b.path("tools/compare_test_inventories.py"), .{ .make_absolute = true });
    compare_unit_storage_inventory.addArg("--baseline");
    for (unit_storage_baseline_tests) |baseline_tests| {
        compare_unit_storage_inventory.addArtifactArg2(baseline_tests, .{ .make_absolute = true });
    }
    compare_unit_storage_inventory.addArg("--candidate");
    compare_unit_storage_inventory.addArtifactArg2(unit_storage_support_tests, .{ .make_absolute = true });
    compare_unit_storage_inventory.addArtifactArg2(unit_storage_engine_tests, .{ .make_absolute = true });
    compare_unit_storage_inventory.addArtifactArg2(unit_storage_db_core_tests, .{ .make_absolute = true });
    compare_unit_storage_inventory.addArgs(&.{ "--label", "storage consolidation" });
    const unit_storage_inventory_step = b.step(
        "unit-storage-test-inventory",
        "Verify the consolidated artifacts preserve the seven-shard named test inventory",
    );
    unit_storage_inventory_step.dependOn(&compare_unit_storage_inventory.step);

    if (storage_runtime_filter_is_default) {
        // Zig serializes independent checked Run steps for one artifact. Use
        // one scheduler-visible step that launches both filtered DB processes,
        // preserving one compile while realizing the overlap.
        const run_db_core_partitioned_tests = b.addSystemCommand(&.{"python3"});
        run_db_core_partitioned_tests.setName("run test storage-db-core-tests partitioned");
        run_db_core_partitioned_tests.addFileArg2(b.path("tools/run_test_partitions.py"), .{ .make_absolute = true });
        run_db_core_partitioned_tests.addArg("--executable");
        run_db_core_partitioned_tests.addArtifactArg2(unit_storage_db_core_tests, .{ .make_absolute = true });
        for (unit_storage_db_core_lane_filters) |lane_filter| {
            run_db_core_partitioned_tests.addArgs(&.{ "--partition-filter", lane_filter });
        }
        for (lib_unit_filters) |filter| {
            run_db_core_partitioned_tests.addArgs(&.{ "--common-skip-filter", filter });
        }
        for (root_test_skip_filters) |filter| {
            run_db_core_partitioned_tests.addArgs(&.{ "--common-skip-filter", filter });
        }
        for (release_scale_test_filters) |filter| {
            run_db_core_partitioned_tests.addArgs(&.{ "--common-skip-filter", filter });
        }
        for (unit_storage_db_core_skip_filters) |filter| {
            run_db_core_partitioned_tests.addArgs(&.{ "--common-skip-filter", filter });
        }
        run_db_core_partitioned_tests.addArg("--");
        run_db_core_partitioned_tests.addPassthruArgs();
        run_db_core_partitioned_tests.stdio = .inherit;
        @import("../../../build_support/antfly/test_support.zig").configureTestRun(run_db_core_partitioned_tests);
        run_db_core_partitioned_tests.step.max_rss = 12 * 1024 * 1024 * 1024;
        unit_test_step.dependOn(&run_db_core_partitioned_tests.step);
        unit_storage_sharded_test_step.dependOn(&run_db_core_partitioned_tests.step);
    } else {
        const run_unit_storage_db_core_tests = b.addRunArtifact(unit_storage_db_core_tests);
        configureUnitStorageTestRun(
            b,
            run_unit_storage_db_core_tests,
            lib_storage_runtime_filters,
            true,
            &lib_unit_default_filters,
            &root_test_skip_filters,
            &unit_storage_db_core_skip_filters,
            false,
        );
        unit_test_step.dependOn(&run_unit_storage_db_core_tests.step);
        unit_storage_sharded_test_step.dependOn(&run_unit_storage_db_core_tests.step);
    }

    // Reuse the storage utility executable instead of compiling another copy
    // of the broad Antfly root solely for the two corpus recall tests. Its
    // ordinary unit run selects `storage.` and therefore never executes these
    // additional compile-time tests.
    const compiled_recall_tests = unit_storage_support_tests;
    const run_compiled_recall_tests = addFilteredTestRunArtifactWithRuntimeFilters(
        b,
        compiled_recall_tests,
        &unit_storage_recall_filters,
    );
    recall_test_step.dependOn(&run_compiled_recall_tests.step);

    // The complete metadata namespace pulls in the VOPR harness and a
    // large amount of control-plane code even though the default unit target
    // excludes simulations at runtime. Compile the production metadata tests
    // in module-owned shards so no individual Linux test image has to load the
    // entire namespace. An explicit, flat production test root gives every
    // shard a stable compile-time ownership prefix without traversing the
    // public metadata namespace or its VOPR imports. The sets are
    // disjoint, and the default runtime selection uses the same ownership
    // prefixes so an accidental empty shard is a hard failure.
    const unit_metadata_shard_filters = [_][]const []const u8{
        &.{"metadata.reconciler."},
        &.{
            "metadata.service.",
            "metadata.catalog_projection_reader.",
            "metadata.admin_read_operations.",
            "metadata.admin_mutation_operations.",
            "metadata.extension_operations.",
            "metadata.node_operations.",
            "metadata.table_operations.",
            "metadata.http_client.",
            "metadata.http_routes.",
            "metadata.http_server.",
            "metadata.remote_transaction_sessions.",
            "metadata.transaction_session_store.",
        },
        &.{
            "metadata.state.",
            "metadata.runtime.",
            "metadata.quepaxa_successor_reconciliation.",
            "metadata.authority.",
            "metadata.incarnation.",
            "metadata.reconcile_lease.",
            "metadata.store_observer.",
        },
        &.{
            "metadata.api.",
            "metadata.admin.",
        },
        &.{"metadata.server."},
        &.{
            "metadata.placement_planner.",
            "metadata.control_loop.",
            "metadata.table_manager.",
            "metadata.table_workflow.",
            "metadata.transition_state.",
            "metadata.relational_topology_admission.",
            "metadata.transition_controller.",
            "metadata.transition_driver.",
            "metadata.online_merge.",
            "metadata.online_merge_driver.",
        },
        &.{"metadata.table_provisioner."},
        &.{"metadata.replication_backfill."},
        &.{"metadata.storage."},
    };
    const metadata_runtime_filter_is_default =
        lib_metadata_runtime_filters.len == 1 and
        std.mem.eql(u8, lib_metadata_runtime_filters[0], "metadata.");
    // Preserve the former two compile lanes while compiling each lane's
    // production metadata ownership groups into one executable. This removes
    // seven repeated semantic-analysis/code-generation passes without
    // constructing the public metadata barrel that also owns VOPR fixtures.
    const unit_metadata_artifact_shard_indices = [_][]const usize{
        &.{ 0, 2, 4, 6, 8 },
        &.{ 1, 3, 5, 7 },
    };
    const unit_metadata_artifact_names = [_][]const u8{
        "metadata-unit-lane-a-tests",
        "metadata-unit-lane-b-tests",
    };
    var unit_metadata_compile_filters: [unit_metadata_artifact_shard_indices.len][]const []const u8 = .{
        &.{},
        &.{},
    };
    for (unit_metadata_artifact_shard_indices, &unit_metadata_compile_filters) |shard_indices, *compile_filters| {
        for (shard_indices) |shard_index| {
            compile_filters.* = compileFiltersWithAnchors(
                b,
                compile_filters.*,
                unit_metadata_shard_filters[shard_index],
            );
        }
    }

    var unit_metadata_tests: [metadata_unit_test_mods.len]*std.Build.Step.Compile = undefined;
    for (
        unit_metadata_artifact_names,
        metadata_unit_test_mods,
        unit_metadata_compile_filters,
        &unit_metadata_tests,
    ) |artifact_name, test_mod, compile_filters, *tests| {
        tests.* = b.addTest(.{
            .name = artifact_name,
            .root_module = test_mod,
            .filters = compile_filters,
            .test_runner = .{
                .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
                .mode = .simple,
            },
            // Host-specific measured floors include the media status profile;
            // retain the established reservation on unqualified targets.
            .max_rss = @import("runtime_memory.zig").testCompileMaxRss(artifact_name, b.graph.host.result, target.result, optimize, 16 * 1024 * 1024 * 1024),
        });
    }
    const unit_metadata_compile_step = b.step(
        "unit-metadata-compile",
        "Compile the two consolidated metadata antfly-unit-test artifacts without running them",
    );
    for (unit_metadata_tests) |tests| unit_metadata_compile_step.dependOn(&tests.step);

    // Keep the prior nine-artifact layout as an opt-in coverage oracle. It is
    // deliberately absent from antfly-unit-test and antfly-metadata-test.
    const unit_metadata_baseline_names = [_][]const u8{
        "metadata-reconciler-tests",
        "metadata-service-http-tests",
        "metadata-core-tests",
        "metadata-api-admin-tests",
        "metadata-server-tests",
        "metadata-planning-transition-tests",
        "metadata-table-provisioner-tests",
        "metadata-replication-backfill-tests",
        "metadata-storage-tests",
    };
    const unit_metadata_baseline_max_rss = [_]usize{
        5 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        7 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        7 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        5 * 1024 * 1024 * 1024,
        7 * 1024 * 1024 * 1024,
        6 * 1024 * 1024 * 1024,
    };
    const unit_metadata_baseline_lanes = [_]usize{ 0, 1, 0, 1, 0, 1, 0, 1, 0 };
    var unit_metadata_baseline_compile_tails = [_]?*std.Build.Step{ null, null };
    var unit_metadata_baseline_tests: [metadata_unit_baseline_mods.len]*std.Build.Step.Compile = undefined;
    for (
        unit_metadata_shard_filters,
        unit_metadata_baseline_names,
        metadata_unit_baseline_mods,
        unit_metadata_baseline_max_rss,
        unit_metadata_baseline_lanes,
        &unit_metadata_baseline_tests,
    ) |shard_filters, artifact_name, test_mod, max_rss, lane, *tests| {
        tests.* = b.addTest(.{
            .name = artifact_name,
            .root_module = test_mod,
            .filters = shard_filters,
            .test_runner = .{
                .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
                .mode = .simple,
            },
            .max_rss = max_rss,
        });
        if (unit_metadata_baseline_compile_tails[lane]) |previous| {
            tests.*.step.dependOn(previous);
        } else {
            for (unit_metadata_tests) |candidate| tests.*.step.dependOn(&candidate.step);
        }
        unit_metadata_baseline_compile_tails[lane] = &tests.*.step;
    }
    const compare_unit_metadata_inventory = b.addSystemCommand(&.{"python3"});
    compare_unit_metadata_inventory.setName("compare consolidated metadata test inventory");
    compare_unit_metadata_inventory.addFileArg2(b.path("tools/compare_test_inventories.py"), .{ .make_absolute = true });
    compare_unit_metadata_inventory.addArg("--baseline");
    for (unit_metadata_baseline_tests) |tests| compare_unit_metadata_inventory.addArtifactArg2(tests, .{ .make_absolute = true });
    compare_unit_metadata_inventory.addArg("--candidate");
    for (unit_metadata_tests) |tests| compare_unit_metadata_inventory.addArtifactArg2(tests, .{ .make_absolute = true });
    compare_unit_metadata_inventory.addArgs(&.{ "--label", "metadata consolidation" });
    const unit_metadata_inventory_step = b.step(
        "unit-metadata-test-inventory",
        "Verify the two consolidated artifacts preserve the nine-shard named test inventory",
    );
    unit_metadata_inventory_step.dependOn(&compare_unit_metadata_inventory.step);

    var unit_metadata_lane_a_pre_filters: []const []const u8 = &.{};
    for ([_]usize{ 0, 2, 4, 6 }) |shard_index| {
        unit_metadata_lane_a_pre_filters = compileFiltersWithAnchors(
            b,
            unit_metadata_lane_a_pre_filters,
            unit_metadata_shard_filters[shard_index],
        );
    }
    var unit_metadata_lane_b_pre_filters: []const []const u8 = &.{};
    for ([_]usize{ 1, 3, 5 }) |shard_index| {
        unit_metadata_lane_b_pre_filters = compileFiltersWithAnchors(
            b,
            unit_metadata_lane_b_pre_filters,
            unit_metadata_shard_filters[shard_index],
        );
    }
    const MetadataRuntimePartition = struct {
        name: []const u8,
        artifact_index: usize,
        filters: []const []const u8,
        other_filters: []const []const u8,
    };
    const unit_metadata_runtime_partitions = [_]MetadataRuntimePartition{
        .{
            .name = "metadata-unit-lane-a-pre-tests",
            .artifact_index = 0,
            .filters = unit_metadata_lane_a_pre_filters,
            .other_filters = unit_metadata_shard_filters[8],
        },
        .{
            .name = "metadata-unit-lane-b-pre-tests",
            .artifact_index = 1,
            .filters = unit_metadata_lane_b_pre_filters,
            .other_filters = unit_metadata_shard_filters[7],
        },
        .{
            .name = "metadata-replication-backfill-tests",
            .artifact_index = 1,
            .filters = unit_metadata_shard_filters[7],
            .other_filters = unit_metadata_lane_b_pre_filters,
        },
        .{
            .name = "metadata-storage-tests",
            .artifact_index = 0,
            .filters = unit_metadata_shard_filters[8],
            .other_filters = unit_metadata_lane_a_pre_filters,
        },
    };
    var unit_metadata_aggregate_runs: [unit_metadata_runtime_partitions.len]*std.Build.Step.Run = undefined;
    var unit_metadata_focused_runs: [unit_metadata_runtime_partitions.len]*std.Build.Step.Run = undefined;
    for (
        unit_metadata_runtime_partitions,
        &unit_metadata_aggregate_runs,
        &unit_metadata_focused_runs,
    ) |partition, *aggregate_run, *focused_run| {
        const runtime_filters = if (metadata_runtime_filter_is_default)
            partition.filters
        else
            lib_metadata_runtime_filters;

        aggregate_run.* = b.addRunArtifact(unit_metadata_tests[partition.artifact_index]);
        aggregate_run.*.setName(b.fmt("run test {s}", .{partition.name}));
        addRuntimeTestFilters(b, aggregate_run.*, runtime_filters);
        addRuntimeSkipTestFilters(aggregate_run.*, lib_unit_filters);
        for (root_test_skip_filters) |filter| {
            aggregate_run.*.addArgs(&.{ "--skip-test-filter", filter });
        }
        if (!metadata_runtime_filter_is_default) {
            aggregate_run.*.addArg("--allow-empty-test-filter");
            addRuntimeSkipTestFilters(aggregate_run.*, partition.other_filters);
        }
        unit_test_step.dependOn(&aggregate_run.*.step);

        // The standalone metadata step owns its selected metadata tests. Use a
        // separate run policy so a caller filter is not mistaken for the root
        // aggregate's overlap exclusion and skipped everywhere.
        focused_run.* = b.addRunArtifact(unit_metadata_tests[partition.artifact_index]);
        focused_run.*.setName(b.fmt("run focused test {s}", .{partition.name}));
        addRuntimeTestFilters(b, focused_run.*, runtime_filters);
        if (!metadata_runtime_filter_is_default) {
            focused_run.*.addArg("--allow-empty-test-filter");
            addRuntimeSkipTestFilters(focused_run.*, partition.other_filters);
        }
        for (root_test_skip_filters) |filter| {
            focused_run.*.addArgs(&.{ "--skip-test-filter", filter });
        }
        lib_metadata_test_step.dependOn(&focused_run.*.step);
    }

    // Preserve the existing runtime isolation: ordinary lane work overlaps,
    // replication backfill runs alone, and metadata storage follows it.
    unit_metadata_aggregate_runs[2].step.dependOn(&unit_metadata_aggregate_runs[0].step);
    unit_metadata_aggregate_runs[2].step.dependOn(&unit_metadata_aggregate_runs[1].step);
    unit_metadata_aggregate_runs[3].step.dependOn(&unit_metadata_aggregate_runs[2].step);
    unit_metadata_focused_runs[2].step.dependOn(&unit_metadata_focused_runs[0].step);
    unit_metadata_focused_runs[2].step.dependOn(&unit_metadata_focused_runs[1].step);
    unit_metadata_focused_runs[3].step.dependOn(&unit_metadata_focused_runs[2].step);

    // Default Antfly unit coverage is hermetic: no network fetchers, no
    // benchmarks, and no soak/conformance suites that require external corpora.
    // Runtime exclusions above give explicit API filters first ownership,
    // storage second ownership, and module-sharded metadata third ownership.
    dependOnAll(unit_test_step, &.{
        &run_source_transaction_tests.step,
        &run_common_http_tests.step,
        &run_api_json_helpers_tests.step,
        &run_antfly_client_pkg_tests.step,
        &run_lib_unit_tests.step,
        &run_sparse_unit_tests.step,
    });

    // Recovery services contend for the same local persistence resources. Run
    // this bounded native integration suffix after ordinary unit work, without
    // another runner or another provider-archive build. Focused targets retain
    // independent run nodes over the same compiler artifacts.
    var recovery_tail: ?*std.Build.Step = null;
    for (api_tests_addTests_result.hosted_recovery_tests) |tests| {
        const run = @import("../../../build_support/antfly/test_support.zig").addRequiredTestRunArtifact(b, tests, 15 * 60 * 1000);
        if (recovery_tail) |previous| {
            run.step.dependOn(previous);
        } else {
            for (unit_test_step.dependencies.items) |dependency| run.step.dependOn(dependency);
        }
        recovery_tail = &run.step;
    }
    unit_test_step.dependOn(recovery_tail.?);
    integration_test_step.dependOn(api_tests_addTests_result.hosted_recovery_step);

    return .{
        .native_return_live = native_return_live,
        .vopr_soak_test_step = vopr_soak_test_step,
        .storage_workload_soak_step = storage_workload_soak_step,
        .antfly_test_mod = antfly_test_mod,
        .run_antfly_embedded_pkg_tests = run_antfly_embedded_pkg_tests,
        .run_lite_native_tests = run_lite_native_tests,
        .run_lite_cmd_tests = run_lite_cmd_tests,
        .run_lib_ha_compat_tests = run_lib_ha_compat_tests,
        .antfly_test_step = antfly_test_step,
        .unit_test_step = unit_test_step,
        .standalone_runtime_test_step = lib_standalone_runtime_test_step,
        .standalone_initial_fk_tests = standalone_initial_fk_tests,
        .standalone_policy_ha_tests = standalone_policy_ha_tests,
        .lite_cmd_tests = lite_cmd_tests,
        .lib_standalone_runtime_tests = lib_standalone_runtime_tests,
        .public_api_parity_tests = public_api_parity_tests,
        .vopr_test_step = vopr_test_step,
        .integration_test_step = integration_test_step,
        .chaos_test_step = chaos_test_step,
        .compiled_recall_tests = compiled_recall_tests,
        .storage_test_step = lib_storage_test_step,
        // Runtime/restore and VOPR CLI/meta/registry slices each share a root.
        // Register both roots once to link their production ABI providers.
        // Co-located fixtures and the linked DataServer cluster each have
        // a dedicated source profile. Register one executable per module.
        // The metadata storage rotation test opens a checkpoint through the
        // kernel ABI. Both lane A and its storage inventory need the providers.
        .linked_consumer_tests = std.mem.concat(b.allocator, *std.Build.Step.Compile, &.{ api_tests_addTests_result.linked_consumer_tests, data_tests_addTests_result.linked_consumer_tests, &.{ unit_metadata_tests[0], unit_metadata_baseline_tests[8], lib_metadata_logic_tests.executable, catalog_remote_tests.executable, managed_raft_recovery_tests, quepaxa_mounted_tests.executable, mounted_batch_tests.executable, leann_replication_consumer_tests.executable, lite_cmd_tests, provisioned_query_visibility_tests.consumer.executable, graph_metric_remote_wire_tests.consumer.executable, lib_standalone_runtime_tests, native_schema_submission_tests.executable, standalone_restore_tests, system_catalog_standalone_tests, vopr_runtime_regression_tests } }) catch @panic("OOM"),
        .vopr_storage_modules = .{ vopr_cli_mod, production_cluster_baseline_vopr_tests.root_module },
    };
}

/// Exercise native PDF decoding without pulling its implementation into every
/// unit-test root. The entrypoint owns the public targets and aggregates.
pub fn createPdfIntegration(b: *std.Build, options: struct {
    root: std.Build.LazyPath,
    fixture: std.Build.LazyPath,
    imports: AntflyRootImports,
    optimize: std.lang.Optimize,
}) struct { run: *std.Build.Step.Run, qualification: *std.Build.Step.Run, apple: *std.Build.Step.Run } {
    const target = options.imports.platform_target;
    const module = b.createModule(.{
        .root_source_file = options.root.path(b, "src/pdf_ocr_integration.zig"),
        .target = target,
        .optimize = options.optimize,
    });
    module.addImport("pdf_integration_fixture", b.createModule(.{
        .root_source_file = options.fixture,
        .target = target,
        .optimize = options.optimize,
    }));
    options.imports.configure(b, module, options.imports.platform_link_libc);
    options.imports.build_info.linkTest(module);
    const executable = b.addExecutable(.{ .name = "pdf-ocr-integration", .root_module = module });
    const run = b.addRunArtifact(executable);
    const qualification = b.addRunArtifact(executable);
    qualification.addArg("--qualify-real");
    const apple = b.addRunArtifact(executable);
    apple.addArg("--qualify-apple");
    return .{ .run = run, .qualification = qualification, .apple = apple };
}

fn buildArguments(b: *std.Build) ?[]const []const u8 {
    if (!b.available_options_map.contains("test-filter"))
        return b.option([]const []const u8, "test-filter", "Compile-time test filters (runtime filters follow --)");
    const input = b.user_input_options.get("test-filter") orelse return null;
    return switch (input) {
        .scalar => |value| blk: {
            const values = b.allocator.alloc([]const u8, 1) catch @panic("OOM");
            values[0] = value;
            break :blk values;
        },
        .list => |values| values.items,
        else => null,
    };
}
