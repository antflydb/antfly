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
const audio_build = @import("lib/audio/build_support.zig");

const pdf_build = @import("lib/pdf/build_support.zig");
const image_build = @import("lib/image/build_support.zig");

const antfly_runtime_build = @import("pkg/antfly/build/runtime.zig");
const lib_sql_build_support = @import("lib/sql/build_support.zig");
const yacc_build = @import("lib/yacc/build_support.zig");
const tools_build = @import("tools/build_support.zig");

const pkg_antfly_build_codegen = @import("build_support/openapi.zig");
const addOpenApiRootCheckStep = pkg_antfly_build_codegen.addOpenApiRootCheckStep;
const addOpenApiSourceSteps = pkg_antfly_build_codegen.addOpenApiSourceSteps;

const pkg_antfly_build_runtime = @import("pkg/antfly/build/runtime.zig");
const RuntimeArtifactRole = @import("build_support/antfly/runtime_roles.zig").RuntimeArtifactRole;
const RuntimeLibraryUnit = pkg_antfly_build_runtime.RuntimeLibraryUnit;

const lib_platform_build_support = @import("antfly_platform");
const addMacosSdkPaths = lib_platform_build_support.addMacosSdkPaths;

const pkg_antfly_build_tests = @import("pkg/antfly/build/tests.zig");

const addRuntimeTestFilters = pkg_antfly_build_tests.addRuntimeTestFilters;
const addFilteredTestRunArtifact = pkg_antfly_build_tests.addFilteredTestRunArtifact;
const dependOnAll = pkg_antfly_build_tests.dependOnAll;
const assignDefaultAggregateMaxRss = pkg_antfly_build_tests.assignDefaultAggregateMaxRss;

const pkg_antfly_build_imports = @import("build_support/antfly/imports.zig");
const AntflyRootImports = pkg_antfly_build_imports.AntflyRootImports;

const pkg_antfly_build_snowball = @import("build_support/embedded/snowball.zig");

const builtin = @import("builtin");
const antfly_benches_build = @import("pkg/antfly/build/benches.zig");
const antfly_embedded_build = @import("build_support/embedded/embedded.zig");
const antfly_storage_build = @import("build_support/embedded/storage.zig");
const antfly_tests_build = @import("pkg/antfly/build/tests.zig");
const inference_runtime_build = @import("pkg/inference/build/runtime.zig");
const platform_build = @import("antfly_platform");

const makeRootBuildOptions = antfly_storage_build.makeRootBuildOptions;
const selectTestFilters = antfly_tests_build.selectTestFilters;

pub fn build(b: *std.Build) void {
    defer @import("build_support/antfly/cache_records.zig").automatic(b, "tools/zig_cache_gc.py");
    if (b.option(bool, "grep-only", "Compose only the standalone native grep CLI") orelse false) {
        defer @import("build_support/compile_memory.zig").applyMemoryOverrides(b);
        @import("pkg/grepaf/build.zig").add(b, b.standardTargetOptions(.{}), b.standardOptimizeOption(.{}));
        return;
    }
    if (b.option(bool, "embedded-only", "Compose only the Apache embedded products") orelse false) {
        return @import("embedded.build.zig").buildDependency(b, @This());
    }

    _ = create(b);
}

pub const Artifacts = struct {
    inference_steps: @import("pkg/inference/build/integration.zig").Steps,
    runtime: antfly_runtime_build.AddRuntimeResult,
    inference: inference_runtime_build.Graph,
    wasm: *std.Build.Step.Compile,
};

/// Compose owners once. Consumers of this constructor can inspect the same
/// artifacts used by public targets without maintaining a second build graph.
pub fn create(b: *std.Build) ?Artifacts {
    defer @import("antfly_platform").finalizeMacosSdk(b);
    defer @import("build_support/test_build_graph.zig").add(b);
    defer @import("build_support/embedded/source_owner.zig").finalize(b);
    const shared = @import("build_support/antfly/dependencies.zig").create(b, @This()) orelse return null;
    @import("build_support/antfly/test_partitions.zig").setMemoryProfile(b, .{
        .native_darwin_cpu_debug = shared.native_cpu_debug_test_profile,
    });
    const api_bench_standalone = shared.api_bench_standalone;
    const conformance_fetch = shared.conformance_fetch;
    const conformance_fixtures = shared.conformance_fixtures;
    const target = shared.target;
    const optimize = shared.optimize;
    @import("build_support/owner_contract_tests.zig").add(b, target, optimize, shared.production_antfly_imports);
    const memory_tests = b.addTest(.{
        .name = "memory-policy-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/memory_policy_test_root.zig"),
            .imports = &.{
                .{ .name = "antfly-json", .module = shared.json_mod },
                // Native memory also exercises shared query-policy attachment.
                // Use the real deterministic core; no model/runtime is linked.
                .{ .name = "antfly_resolver", .module = shared.resolver_mod },
                .{ .name = "antfly_hash", .module = shared.hash_mod },
                .{ .name = "antfly_platform", .module = shared.platform_mod },
            },
            .target = target,
            .optimize = optimize,
        }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const memory_run = b.addRunArtifact(memory_tests);
    addRuntimeTestFilters(b, memory_run, &.{});
    b.step("memory-test", "Run native memory policy, temporal, isolation and replay contracts").dependOn(&memory_run.step);
    // The dependency slice reuses the complete policy artifact. Keep selection
    // at runtime so requesting both targets never compiles this root twice.
    const memory_dependency_run = b.addRunArtifact(memory_tests);
    addRuntimeTestFilters(b, memory_dependency_run, &.{ "resolver curation dependency", "resolver curation incremental repairs" });
    b.step("memory-dependency-test", "Verify bounded resolver dependency repair, read proofs and upgrade recovery")
        .dependOn(&memory_dependency_run.step);
    @import("antfly_media").support.addTests(b, b.path("lib/media"), target, optimize);
    @import("antfly_video").support.addTests(b, b.path("lib/video"), target, optimize);
    const vopr_mod = shared.vopr_mod;
    const strip = shared.strip;
    const with_tla = shared.with_tla;
    const link_libc = shared.link_libc;
    const sanitize_thread = shared.sanitize_thread;
    const runtime_artifact_role = shared.runtime_artifact_role;
    const antfly_bin_name = shared.antfly_bin_name;
    const inference_enable_metal = shared.inference_enable_metal;
    const inference_enable_cuda = shared.inference_enable_cuda;
    b.modules.put(b.allocator, "antfly-inference", shared.inference_graph.inference_mod) catch @panic("OOM");
    const platform_test_step = shared.platform_test_step;
    const standalone_runtime_build_options = shared.standalone_runtime_build_options;
    const raft_engine_mod = shared.raft_engine_mod;
    const json_mod = shared.json_mod;
    const httpx_mod = shared.httpx_mod;
    const structlog_mod = shared.structlog_mod;
    const run_yacc_tests = shared.run_yacc_tests;
    const yacc_steps = shared.yacc_steps;
    const run_sql_tests = shared.run_sql_tests;
    const run_pgwire_tests = shared.run_pgwire_tests;
    const openapi_root_check = shared.openapi_root_check;
    const openapi_docs_test = shared.openapi_docs_test;
    const protobuf_mod = shared.protobuf_mod;
    const platform_mod = shared.platform_mod;
    const objectstore_mod = shared.objectstore_mod;
    const google_mod = shared.google_mod;
    const vector_mod = shared.vector_mod;
    const hash_mod = shared.hash_mod;
    const hash_bench_mod = shared.hash_bench_mod;
    const vectorindex_mod = shared.vectorindex_mod;
    const casbin_mod = shared.casbin_mod;
    const usermgr_mod = shared.usermgr_mod;
    const fst_mod = shared.fst_mod;
    const regex_mod = shared.regex_mod;
    @import("pkg/grepaf/build.zig").addConfigured(b, target, optimize, @import("pkg/grepaf/build.zig").releaseVersion(b), strip);
    const jsonschema_mod = shared.jsonschema_mod;
    const toon_mod = shared.toon_mod;
    const mcp_mod = shared.mcp_mod;
    const a2a_mod = shared.a2a_mod;
    const matcher_mod = shared.matcher_mod;
    const resolver_mod = shared.resolver_mod;
    const generating_mod = shared.generating_mod;
    const chunking_mod = shared.chunking_mod;
    const embeddings_mod = shared.embeddings_mod;
    const scraping_mod = shared.scraping_mod;
    const reranking_mod = shared.reranking_mod;
    const extracting_mod = shared.extracting_mod;
    const image_mod = shared.image_mod;
    const pdf_standard_fonts_mod = shared.pdf_standard_fonts_mod;
    const font_mod = shared.font_mod;
    const pdf_mod = shared.pdf_mod;
    const sentencepiece_proto_source = shared.sentencepiece_proto_source;
    const inference_ml_mod = shared.inference_ml_mod;
    const ml_tabular_mod = shared.ml_tabular_mod;
    const inference_onnx = shared.inference_onnx;
    const inference_graph = shared.inference_graph;
    const run_hf_tokenizer_tests = shared.run_hf_tokenizer_tests;
    const transcribing_mod = shared.transcribing_mod;
    const readers_mod = shared.readers_mod;
    const inference_steps = shared.inference_steps;
    const antfly_imports = shared.antfly_imports;
    var production_antfly_imports = shared.production_antfly_imports;
    production_antfly_imports.configureRuntimeContracts(usermgr_mod);
    production_antfly_imports.storage_boundary.configureSources(usermgr_mod, false, false);
    const onnx_build = @import("onnx_graph").support;
    const install_apple_bridge = shared.apple_bridge;
    const apple_providers_enabled = install_apple_bridge != null;
    const loader_tests = b.addSystemCommand(&.{"python3"});
    loader_tests.addFileArg(b.path("../scripts/test_apple_bridge_loader.py"));
    loader_tests.has_side_effects = true;
    b.step("apple-bridge-loader-test", "Test Apple bridge OS gating, ABI, concurrency, and relocated CLI/Lite layouts").dependOn(&loader_tests.step);

    production_antfly_imports = @import("build_support/antfly/dependencies.zig").finalizeMediaClients(b, production_antfly_imports);
    @import("pkg/antfly/build/lake_execution_tests.zig").add(b, target, optimize, antfly_imports, vopr_mod);
    @import("pkg/antfly/build/read_session_tests.zig").add(b, target, optimize, antfly_imports, vopr_mod);

    const antfly_mod = b.addModule("antfly-zig", .{
        .root_source_file = b.path("pkg/antfly/src/root.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
    });
    production_antfly_imports.configure(b, antfly_mod, link_libc);
    antfly_mod.addImport("antfly_storage_root", antfly_mod);
    antfly_mod.addImport("vopr", vopr_mod);
    antfly_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);

    const wasm = @import("build_support/embedded/wasm.zig").add(b, sentencepiece_proto_source);
    const wasm_step = b.step("wasm", "Build and install the unified Antfly WASM bundle");
    dependOnAll(wasm_step, wasm.install);
    wasm.smoke.step.dependOn(wasm_step);
    b.step("wasm-test", "Build the Antfly WASM bundle and run its Node smoke test").dependOn(&wasm.smoke.step);
    const embedded = antfly_embedded_build.addEmbedded(b, .{
        .version = shared.antfly_version,
        .server_integration_tests = true,
        .vopr = vopr_mod,
        .optimize = optimize,
        .strip = strip,
        .antfly_imports = production_antfly_imports,
        .antfly_mod = antfly_mod,
    });
    const embedded_mod = embedded.embedded_mod;
    const embedded_api_mod = embedded.embedded_api_mod;
    const antfly_embedded_pkg_mod = embedded.antfly_embedded_pkg_mod;
    const antfly_embedded_db_pkg_mod = embedded.antfly_embedded_db_pkg_mod;
    const antfly_embedded_api_pkg_mod = embedded.antfly_embedded_api_pkg_mod;
    const antfly_client_pkg_mod = embedded.antfly_client_pkg_mod;
    const capi_mod = embedded.capi_mod;
    const install_libantfly = embedded.install_libantfly;
    if (install_apple_bridge) |install| install_libantfly.dependOn(&install.step);
    const install_capi_header = embedded.install_capi_header;
    const run_capi_smoke = embedded.run_capi_smoke;
    const run_capi_conformance = embedded.run_capi_conformance;
    const run_lite_go_tests = embedded.run_lite_go_tests;
    const run_lite_py_tests = embedded.run_lite_py_tests;
    const run_lite_rs_tests = embedded.run_lite_rs_tests;
    const run_lite_ts_tests = embedded.run_lite_ts_tests;
    const run_lite_go_example = embedded.run_lite_go_example;
    const run_cabi_packaging_tests = embedded.run_cabi_packaging_tests;
    const run_capi_tests = embedded.run_capi_tests;

    const lib_regex_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = regex_mod,
    });
    const run_lib_regex_tests = b.addRunArtifact(lib_regex_tests);
    const lib_regex_test_step = b.step("lib-regex-test", "Run standalone lib/regex tests");
    lib_regex_test_step.dependOn(&run_lib_regex_tests.step);
    const capture_regex_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = regex_mod.import_table.get("antfly_capture_regex").? });
    const run_capture_regex_tests = b.addRunArtifact(capture_regex_tests);
    lib_regex_test_step.dependOn(&run_capture_regex_tests.step);

    const sql_regex_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = @import("lib/sql_regex/build.zig").createModule(b, target, optimize, b.path("lib/sql_regex")) });
    const run_sql_regex_tests = b.addRunArtifact(sql_regex_tests);
    b.step("sql-regex-test", "Run native PostgreSQL-compatible regex ownership and span contracts").dependOn(&run_sql_regex_tests.step);
    b.step("sql-regex-check", "Compile PostgreSQL ARE backend contracts for the selected target").dependOn(&sql_regex_tests.step);

    const numeric_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/numeric_test_root.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = selectTestFilters(b, &.{}),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_numeric_tests = @import("build_support/antfly/test_support.zig").addFilteredTestRunArtifact(b, numeric_tests);
    b.step("sql-numeric-test", "Run isolated exact NUMERIC arithmetic row and key contracts").dependOn(&run_numeric_tests.step);

    const temporal_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/temporal_test_root.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = selectTestFilters(b, &.{}),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_temporal_tests = @import("build_support/antfly/test_support.zig").addFilteredTestRunArtifact(b, temporal_tests);
    b.step("sql-temporal-test", "Verify native typed temporal domains and PostgreSQL binary precision").dependOn(&run_temporal_tests.step);

    const exact_float_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/common/json_float_decimal.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_exact_float_tests = b.addRunArtifact(exact_float_tests);
    b.step("sql-exact-float-test", "Verify exact binary64 decimal expansion across finite exponents and benchmark its codec")
        .dependOn(&run_exact_float_tests.step);

    const lib_scraping_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = scraping_mod,
    });
    const run_lib_scraping_tests = b.addRunArtifact(lib_scraping_tests);
    const lib_scraping_test_step = b.step("lib-scraping-test", "Run standalone lib/scraping tests");
    lib_scraping_test_step.dependOn(&run_lib_scraping_tests.step);

    const lib_jsonschema_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = jsonschema_mod,
    });
    const run_lib_jsonschema_tests = b.addRunArtifact(lib_jsonschema_tests);
    const lib_jsonschema_test_step = b.step("lib-jsonschema-test", "Run standalone lib/jsonschema tests");
    lib_jsonschema_test_step.dependOn(&run_lib_jsonschema_tests.step);

    const lib_json_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = json_mod,
    });
    const run_lib_json_tests = b.addRunArtifact(lib_json_tests);
    const lib_json_test_step = b.step("lib-json-test", "Run standalone lib/json tests");
    lib_json_test_step.dependOn(&run_lib_json_tests.step);

    const lib_ml_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = inference_ml_mod });
    const run_lib_ml_tests = b.addRunArtifact(lib_ml_tests);
    const lib_ml_test_step = b.step("lib-ml-test", "Run standalone lib/ml graph and optimizer tests");
    lib_ml_test_step.dependOn(&run_lib_ml_tests.step);

    const lib_ml_tabular_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = ml_tabular_mod,
    });
    const run_lib_ml_tabular_tests = b.addRunArtifact(lib_ml_tabular_tests);
    const lib_ml_tabular_test_step = b.step("lib-ml-tabular-test", "Run standalone lib/ml/tabular tests");
    lib_ml_tabular_test_step.dependOn(&run_lib_ml_tabular_tests.step);

    const onnx_tests = onnx_build.createTests(b, inference_onnx, .{
        .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
        .mode = .simple,
    });
    onnx_tests.graph.setEnvironmentVariable("ANTFLY_TEST_FAIL_ON_ERROR_LOGS", "0");
    const lib_onnx_test_step = b.step("lib-onnx-test", "Run standalone lib/onnx tests");
    lib_onnx_test_step.dependOn(&onnx_tests.data.step);
    lib_onnx_test_step.dependOn(&onnx_tests.graph.step);

    const fuzz_tabular_loader = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("lib/ml/tabular/src/fuzz_loader.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_fuzz_tabular_loader = b.addRunArtifact(fuzz_tabular_loader);
    const fuzz_tabular_loader_step = b.step("lib-ml-tabular-fuzz-test", "Fuzz the tabular_model.json loader (--fuzz to keep running)");
    fuzz_tabular_loader_step.dependOn(&run_fuzz_tabular_loader.step);

    const lib_toon_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = toon_mod,
    });
    const run_lib_toon_tests = b.addRunArtifact(lib_toon_tests);
    const lib_toon_test_step = b.step("lib-toon-test", "Run standalone lib/toon tests");
    lib_toon_test_step.dependOn(&run_lib_toon_tests.step);

    const lib_mcp_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = mcp_mod,
    });
    const run_lib_mcp_tests = b.addRunArtifact(lib_mcp_tests);
    const lib_mcp_test_step = b.step("lib-mcp-test", "Run standalone lib/mcp tests");
    lib_mcp_test_step.dependOn(&run_lib_mcp_tests.step);

    const lib_a2a_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = a2a_mod,
    });
    const run_lib_a2a_tests = b.addRunArtifact(lib_a2a_tests);
    const lib_a2a_test_step = b.step("lib-a2a-test", "Run standalone lib/a2a tests");
    lib_a2a_test_step.dependOn(&run_lib_a2a_tests.step);

    const lib_matcher_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = matcher_mod,
    });
    const run_lib_matcher_tests = b.addRunArtifact(lib_matcher_tests);
    const lib_matcher_test_step = b.step("lib-matcher-test", "Run standalone pkg/antfly-embedded/matcher tests");
    lib_matcher_test_step.dependOn(&run_lib_matcher_tests.step);

    const lib_resolver_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = resolver_mod,
    });
    const run_lib_resolver_tests = b.addRunArtifact(lib_resolver_tests);
    const lib_resolver_test_step = b.step("lib-resolver-test", "Run standalone pkg/antfly-embedded/resolver tests");
    lib_resolver_test_step.dependOn(&run_lib_resolver_tests.step);

    const lib_toon_conformance = b.addExecutable(.{
        .name = "lib-toon-conformance",
        .root_module = b.createModule(.{
            .root_source_file = b.path("lib/toon/toon_conformance.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    lib_toon_conformance.root_module.addImport("antfly_toon", toon_mod);

    const run_lib_toon_conformance = b.addRunArtifact(lib_toon_conformance);
    run_lib_toon_conformance.addArgs(&.{ "run", b.pathJoin(&.{ conformance_fixtures, "toon-format-spec" }) });
    if (!conformance_fetch) run_lib_toon_conformance.addArg("--no-fetch");
    const lib_toon_conformance_step = b.step("lib-toon-conformance", "Run lib/toon conformance (fetch missing fixtures)");
    lib_toon_conformance_step.dependOn(&run_lib_toon_conformance.step);

    const httpx_json_test_mod = b.createModule(.{
        .root_source_file = b.path("lib/httpx/src/util/json.zig"),
        .target = target,
        .optimize = optimize,
    });
    httpx_json_test_mod.addImport("antfly-json", json_mod);
    const httpx_json_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = httpx_json_test_mod,
    });
    const run_httpx_json_tests = b.addRunArtifact(httpx_json_tests);
    const lib_httpx_json_test_step = b.step("lib-httpx-json-test", "Run standalone lib/httpx JSON helper tests");
    lib_httpx_json_test_step.dependOn(&run_httpx_json_tests.step);

    // The HTTP protocol corpus uses std.testing.fuzz, which needs Zig's default runner.
    const httpx_tests = b.addTest(.{
        .root_module = httpx_mod,
        .filters = selectTestFilters(b, &.{}),
    });
    const run_httpx_tests = b.addRunArtifact(httpx_tests);
    const lib_httpx_test_step = b.step("lib-httpx-test", "Run standalone lib/httpx tests");
    lib_httpx_test_step.dependOn(&run_httpx_tests.step);

    const httpx_client_lifecycle_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("lib/httpx/src/client_test_root.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
        .filters = &.{ "admitted transport", "request gate", "request watchdog", "request task admission", "request cancellation before socket publication", "successful H1 requests do not wait" },
    });
    const run_httpx_client_lifecycle_tests = b.addRunArtifact(httpx_client_lifecycle_tests);
    b.step("lib-httpx-client-lifecycle-test", "Run HTTP client admission, release, and shutdown contracts").dependOn(&run_httpx_client_lifecycle_tests.step);
    // The complete HTTP library artifact already owns these lifecycle tests.

    const objectstore_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = objectstore_mod,
        .filters = selectTestFilters(b, &.{}),
    });
    const run_objectstore_tests = b.addRunArtifact(objectstore_tests);
    const lib_objectstore_test_step = b.step("lib-objectstore-test", "Run standalone lib/objectstore tests");
    lib_objectstore_test_step.dependOn(&run_objectstore_tests.step);

    const httpx_transport_regression_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = httpx_mod,
        .filters = &.{
            "H2 response serialization strips connection-specific headers",
            "HTTP streaming headers and automatic preflight preserve middleware policy",
        },
    });
    const run_httpx_transport_regression_tests = b.addRunArtifact(httpx_transport_regression_tests);

    const group_source_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/group_sources_test_root.zig"), .target = target, .optimize = optimize }) });
    group_source_tests.root_module.addImport("antfly-json", json_mod);
    const run_group_source_tests = b.addRunArtifact(group_source_tests);
    b.step("group-sources-test", "Run durable grouped-source membership and fencing tests").dependOn(&run_group_source_tests.step);
    const structured_test_module = b.createModule(.{ .root_source_file = b.path("lib/structured/root.zig"), .target = target, .optimize = optimize });
    var structured_imports = b.modules.get("antfly_structured").?.import_table.iterator();
    while (structured_imports.next()) |entry| structured_test_module.addImport(entry.key_ptr.*, entry.value_ptr.*);
    const structured_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = structured_test_module });
    const run_structured_tests = b.addRunArtifact(structured_tests);
    b.step("lib-structured-test", "Run constrained output, evidence and generated extraction tests").dependOn(&run_structured_tests.step);
    const decisions_test_module = b.createModule(.{ .root_source_file = b.path("lib/decisions/root.zig"), .target = target, .optimize = optimize });
    decisions_test_module.addImport("antfly_cloudflare", b.modules.get("antfly_cloudflare").?);
    decisions_test_module.addImport("antfly_structured", b.modules.get("antfly_structured").?);
    const decisions_tests = b.addTest(.{
        .root_module = decisions_test_module,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_decisions_tests = @import("build_support/antfly/test_support.zig").addFilteredTestRunArtifact(b, decisions_tests);
    // Grep owns the standalone shared evidence wire tests in the aggregate.
    // The focused decisions target retains its complete imported inventory.
    const run_decisions_unit_tests = @import("build_support/antfly/test_support.zig").addFilteredTestRunArtifact(b, decisions_tests);
    run_decisions_unit_tests.addArgs(&.{ "--skip-test-filter", "^evidence.test." });
    b.step("lib-decisions-test", "Run shared decision wire and generated contract tests").dependOn(&run_decisions_tests.step);

    const cloudflare_test_module = b.createModule(.{ .root_source_file = b.path("lib/cloudflare/root.zig"), .target = target, .optimize = optimize });
    var cloudflare_imports = b.modules.get("antfly_cloudflare").?.import_table.iterator();
    while (cloudflare_imports.next()) |entry| cloudflare_test_module.addImport(entry.key_ptr.*, entry.value_ptr.*);
    const cloudflare_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = cloudflare_test_module });
    b.step("lib-cloudflare-test", "Run Cloudflare wire and response validation tests").dependOn(&b.addRunArtifact(cloudflare_tests).step);

    const chat_context_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{ .root_source_file = b.path("lib/chat_context/root.zig"), .target = target, .optimize = optimize }) });
    const run_chat_context_tests = b.addRunArtifact(chat_context_tests);
    b.step("lib-chat-context-test", "Run provider-neutral context planning and transactional preparation tests").dependOn(&run_chat_context_tests.step);

    const lib_generating_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = generating_mod,
    });
    const run_lib_generating_tests = b.addRunArtifact(lib_generating_tests);
    @import("lib/apple_native/build_support.zig").configureTest(b, run_lib_generating_tests, if (install_apple_bridge) |install| install.source else null);
    // Model readiness and installed speech assets can change without code edits.
    run_lib_generating_tests.has_side_effects = apple_providers_enabled;
    const lib_generating_test_step = b.step("lib-generating-test", "Run standalone lib/generating tests");
    b.step("lib-generating-check", "Compile generating tests without executing them").dependOn(&lib_generating_tests.step);
    lib_generating_test_step.dependOn(&run_lib_generating_tests.step);

    const lib_embeddings_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = embeddings_mod,
    });
    const run_lib_embeddings_tests = b.addRunArtifact(lib_embeddings_tests);
    const lib_embeddings_test_step = b.step("lib-embeddings-test", "Run standalone lib/embeddings tests");
    lib_embeddings_test_step.dependOn(&run_lib_embeddings_tests.step);

    const lib_hash_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = hash_mod,
        .filters = buildArguments(b) orelse &.{},
    });
    const run_lib_hash_tests = b.addRunArtifact(lib_hash_tests);
    const lib_hash_test_step = b.step("lib-hash-test", "Run standalone lib/hash tests");
    lib_hash_test_step.dependOn(&run_lib_hash_tests.step);

    const lib_compress_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = antfly_imports.compress });
    const run_lib_compress_tests = b.addRunArtifact(lib_compress_tests);
    b.step("lib-compress-test", "Run bounded native compression and differential decoder tests").dependOn(&run_lib_compress_tests.step);

    const pressure = b.createModule(.{
        .root_source_file = b.path("lib/vectorindex/posting_pressure.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    pressure.addImport("vectorindex", vectorindex_mod);
    pressure.addImport("antfly_vector", vector_mod);
    pressure.addImport("device", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/storage/benchmark_device_io.zig"),
        .target = target,
        .optimize = optimize,
    }));
    const pressure_bench = b.addExecutable(.{ .name = "posting-pressure", .root_module = pressure });
    b.step("install-posting-pressure", "Measure immutable posting cache eviction on Linux")
        .dependOn(&b.addInstallArtifact(pressure_bench, .{}).step);

    const reuse_module = b.createModule(.{
        .root_source_file = b.path("lib/vectorindex/quantized_reuse.zig"),
        .target = target,
        .optimize = optimize,
    });
    reuse_module.addImport("vectorindex", vectorindex_mod);
    reuse_module.addImport("antfly_hash", hash_mod);
    const reuse_bench = b.addExecutable(.{ .name = "quantized-reuse", .root_module = reuse_module });
    b.step("install-quantized-reuse", "Measure immutable HBC leaf reuse across checkpoints")
        .dependOn(&b.addInstallArtifact(reuse_bench, .{}).step);
    const reuse_tests = b.addTest(.{ .root_module = reuse_module });
    b.step("test-quantized-reuse", "Test HBC checkpoint reuse classification")
        .dependOn(&b.addRunArtifact(reuse_tests).step);

    const lib_vectorindex_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = vectorindex_mod,
        .filters = buildArguments(b) orelse &.{},
    });
    const run_lib_vectorindex_tests = b.addRunArtifact(lib_vectorindex_tests);
    const lib_vectorindex_test_step = b.step("lib-vectorindex-test", "Run standalone lib/vectorindex tests");
    lib_vectorindex_test_step.dependOn(&run_lib_vectorindex_tests.step);

    const shared_tile_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("lib/tile/src/tests.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    b.step("lib-tile-test", "Run shared portable Tile operation tests").dependOn(&b.addRunArtifact(shared_tile_tests).step);
    const leann_storage_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/leann_storage_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    production_antfly_imports.configureStorage(b, leann_storage_mod, true);
    production_antfly_imports.storage_boundary.configureSources(leann_storage_mod, false, false);
    const leann_storage_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .filters = &.{"storage.leann_"},
        .root_module = leann_storage_mod,
    });
    b.step("leann-storage-test", "Run local and replicated LEANN storage tests")
        .dependOn(&b.addRunArtifact(leann_storage_tests).step);

    const leann_storage_bench_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/leann_storage_benchmark.zig"),
        .target = target,
        .optimize = optimize,
        .strip = strip,
    });
    production_antfly_imports.configureStorage(b, leann_storage_bench_mod, true);
    production_antfly_imports.storage_boundary.configureSources(leann_storage_bench_mod, false, false);
    // Like the tests above this drives LeannStore directly with an in-memory
    // primary loader. It never opens the embedded storage or inference ABI.
    @import("build_support/embedded/source_owner.zig").registerStorageIndependent(leann_storage_bench_mod);
    const leann_storage_bench = b.addExecutable(.{ .name = "leann-storage-bench", .root_module = leann_storage_bench_mod });
    b.step("leann-storage-bench", "Build the paired plaintext and protected LEANN graph benchmark")
        .dependOn(&b.addInstallArtifact(leann_storage_bench, .{}).step);

    const leann_bench_mod = b.createModule(.{
        .root_source_file = b.path("lib/vectorindex/src/leann_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    leann_bench_mod.addImport("antfly_vector", vector_mod);
    leann_bench_mod.addImport("antfly_hash", hash_mod);
    const leann_bench = b.addExecutable(.{ .name = "leann_bench", .root_module = leann_bench_mod });
    b.step("leann-bench", "Build the LEANN search and churn benchmark")
        .dependOn(&b.addInstallArtifact(leann_bench, .{}).step);

    const vector_kernel_mod = b.createModule(.{ .root_source_file = b.path("lib/vector/src/quantizer.zig"), .target = target, .optimize = optimize });
    vector_kernel_mod.addImport("protobuf", protobuf_mod);
    vector_kernel_mod.addImport("antfly_tile", shared.tile_mod);
    const vector_kernel_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = vector_kernel_mod, .filters = buildArguments(b) orelse &.{} });
    const run_vector_kernel_tests = b.addRunArtifact(vector_kernel_tests);
    b.step("lib-vector-kernel-test", "Run standalone quantizer kernel tests (no external recall fixtures)").dependOn(&run_vector_kernel_tests.step);

    const packing_bench_mod = b.createModule(.{ .root_source_file = b.path("tools/bench_query_packing.zig"), .target = target, .optimize = optimize });
    packing_bench_mod.addImport("antfly_vector", vector_mod);
    const packing_bench = b.addExecutable(.{ .name = "bench-query-packing", .root_module = packing_bench_mod });
    const run_packing_bench = b.addRunArtifact(packing_bench);
    b.step("bench-query-packing", "Compare exact query bitplane packing and complete scoring kernels").dependOn(&run_packing_bench.step);

    const subgroup_scan_mod = b.createModule(.{ .root_source_file = b.path("tools/bench_subgroup_scan.zig"), .target = target, .optimize = optimize });
    subgroup_scan_mod.addImport("antfly_vector", vector_mod);
    subgroup_scan_mod.addImport("antfly_vector_index", vectorindex_mod);
    const subgroup_scan_bench = b.addExecutable(.{ .name = "bench-subgroup-scan", .root_module = subgroup_scan_mod });
    const install_subgroup_scan_bench = b.addInstallArtifact(subgroup_scan_bench, .{});
    b.step("bench-subgroup-scan", "Build offline weighted selection and native range scan benchmark").dependOn(&install_subgroup_scan_bench.step);

    const vector_projection_bounds_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/vector_projection_bounds_bench.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    vector_projection_bounds_mod.addImport("antfly_vector", vector_mod);
    vector_projection_bounds_mod.addImport("antfly_vector_index", vectorindex_mod);
    vector_projection_bounds_mod.addImport("antfly_platform", platform_mod);
    vector_projection_bounds_mod.addImport("antfly_hash", hash_mod);
    const vector_projection_bounds_bench = b.addExecutable(.{
        .name = "vector_projection_bounds_bench",
        .root_module = vector_projection_bounds_mod,
    });
    b.step("vector-projection-bounds-bench", "Build and install persisted projection bounds benchmark")
        .dependOn(&b.addInstallArtifact(vector_projection_bounds_bench, .{}).step);

    const vector_cancellation_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = vector_mod,
        .filters = &.{"RaBitQuantizer checks cancellation inside distance scans"},
    });
    const run_vector_cancellation_tests = b.addRunArtifact(vector_cancellation_tests);
    const vector_cancellation_test_step = b.step("lib-vector-cancellation-test", "Run bounded vector-kernel cancellation tests");
    vector_cancellation_test_step.dependOn(&run_vector_cancellation_tests.step);

    const lib_chunking_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = chunking_mod,
    });
    const run_lib_chunking_tests = b.addRunArtifact(lib_chunking_tests);
    const lib_chunking_test_step = b.step("lib-chunking-test", "Run standalone lib/chunking tests");
    lib_chunking_test_step.dependOn(&run_lib_chunking_tests.step);

    const lib_readers_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = readers_mod,
    });
    const run_lib_readers_tests = b.addRunArtifact(lib_readers_tests);
    const lib_readers_test_step = b.step("lib-readers-test", "Run standalone lib/readers tests");
    lib_readers_test_step.dependOn(&run_lib_readers_tests.step);
    b.step("lib-readers-check", "Compile reader tests without executing them").dependOn(&lib_readers_tests.step);

    const lib_extracting_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = extracting_mod,
    });
    const run_lib_extracting_tests = b.addRunArtifact(lib_extracting_tests);
    const lib_extracting_test_step = b.step("lib-extracting-test", "Run standalone lib/extracting tests");
    lib_extracting_test_step.dependOn(&run_lib_extracting_tests.step);

    const image_tests = image_build.addTests(b, .{
        .root = b.path("lib/image"),
        .target = target,
        .optimize = optimize,
        .hash_mod = hash_mod,
        .image_mod = image_mod,
    });
    const run_lib_image_tests = image_tests.run_lib_image_tests;
    const run_png_tests = image_tests.run_png_tests;
    const run_jpeg_tests = image_tests.run_jpeg_tests;
    const run_webp_tests = image_tests.run_webp_tests;
    const run_jpeg2000_decode_tests = image_tests.run_jpeg2000_decode_tests;
    b.step("lib-image-webp-test", "Run direct WebP decoder tests").dependOn(&run_webp_tests.step);
    b.step("lib-image-jpeg-test", "Run direct JPEG decoder tests").dependOn(&run_jpeg_tests.step);
    b.step("lib-image-png-test", "Run PNG codec and checksum compatibility tests").dependOn(&run_png_tests.step);
    b.step("lib-image-jpeg2000-test", "Run direct JPEG 2000 decoder tests").dependOn(&run_jpeg2000_decode_tests.step);
    const image_test_step = b.step("lib-image-test", "Run shared image tests");
    image_test_step.dependOn(&run_lib_image_tests.step);
    image_test_step.dependOn(&image_tests.run_processing_tests.step);
    image_test_step.dependOn(&run_png_tests.step);
    image_test_step.dependOn(&run_jpeg_tests.step);
    image_test_step.dependOn(&run_webp_tests.step);
    image_test_step.dependOn(&run_jpeg2000_decode_tests.step);

    const pdf_tests = pdf_build.addTests(b, .{
        .root = b.path("lib/pdf"),
        .target = target,
        .optimize = optimize,
        .image_mod = image_mod,
        .hash_mod = hash_mod,
        .pdf_standard_fonts_mod = pdf_standard_fonts_mod,
        .font_mod = font_mod,
        .platform_mod = platform_mod,
        .filters = buildArguments(b) orelse &.{},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run_lib_pdf_tests = pdf_tests.run_lib_pdf_tests;
    const documents_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = inference_runtime_build.sourceDocumentsModule(b, b.modules.get("antfly_documents").?, shared.pdf_mod) });
    const run_documents_tests = b.addRunArtifact(documents_tests);
    b.step("lib-documents-test", "Run checked OOXML, DrawingML, slide and layout tests without inference").dependOn(&run_documents_tests.step);
    const pdf_integration = antfly_tests_build.createPdfIntegration(b, .{
        .root = b.path("pkg/antfly"),
        .fixture = b.path("lib/pdf/integration_fixture.zig"),
        .imports = production_antfly_imports,
        .optimize = optimize,
    });
    b.step("lib-pdf-unit-test", "Run shared PDF unit tests without OCR integration").dependOn(&run_lib_pdf_tests.step);
    const pdf_test_step = b.step("lib-pdf-test", "Run shared PDF tests");
    pdf_test_step.dependOn(&run_lib_pdf_tests.step);
    pdf_test_step.dependOn(&pdf_integration.run.step);
    b.step("apple-pdf-ocr-test", "Run scanned PDF OCR and grounding through Apple Vision").dependOn(&pdf_integration.apple.step);
    b.step("pdf-ocr-integration-test", "Run native PDF rendering and encoded reader batching through the OCR coordinator").dependOn(&pdf_integration.run.step);
    b.step("pdf-model-qualification-test", "Run opt-in real Florence/Gemma4/ClipClap PDF qualification against ANTFLY_PDF_QUALIFICATION_URL").dependOn(&pdf_integration.qualification.step);

    const lib_image_spng_paths = image_build.detectSpngPaths(b, target);
    const image_benchmark = image_build.addBenchmark(b, .{
        .root = b.path("lib/image"),
        .target = target,
        .hash_bench_mod = hash_bench_mod,
        .spng_paths = lib_image_spng_paths,
    });
    b.step("lib-image-bench", "Build and install lib-image-bench").dependOn(&b.addInstallArtifact(image_benchmark, .{}).step);
    const webp_bench = image_build.addWebpBenchmark(b, b.path("lib/image"), target);
    b.step("lib-image-webp-bench", "Build the bounded WebP decode batch benchmark").dependOn(&b.addInstallArtifact(webp_bench, .{}).step);

    // libwebp is an optional qualification dependency of this executable only.
    const codec_module = b.createModule(.{
        .root_source_file = b.path("lib/image/src/ocr_encode_bench.zig"),
        .target = target,
        .optimize = .fast,
        .link_libc = true,
    });
    codec_module.addImport("antfly_image", image_build.createModule(b, b.path("lib/image"), target, .fast, hash_bench_mod));
    codec_module.addCSourceFile(.{ .file = b.path("lib/image/src/ocr_webp_bench.c") });
    codec_module.linkSystemLibrary("webp", .{ .use_pkg_config = .force });
    const codec_bench = b.addExecutable(.{ .name = "ocr-encode-bench", .root_module = codec_module });
    b.step("ocr-encode-bench", "Compare raster encoders for OCR transport (requires libwebp)").dependOn(&b.addInstallArtifact(codec_bench, .{}).step);

    const pdf_bench_optimize = b.option(std.lang.Optimize, "pdf-optimize", "Optimization for the isolated PDF executable") orelse .fast;
    const pdf_bench_hash = if (pdf_bench_optimize == .fast) hash_bench_mod else if (pdf_bench_optimize == optimize) hash_mod else b.createModule(.{
        .root_source_file = b.path("lib/hash/src/mod.zig"),
        .target = target,
        .optimize = pdf_bench_optimize,
    });
    const pdf_bench_image = image_build.createModule(b, b.path("lib/image"), target, pdf_bench_optimize, pdf_bench_hash);
    const pdf_bench_font = b.createModule(.{
        .root_source_file = b.path("lib/font/src/mod.zig"),
        .target = target,
        .optimize = pdf_bench_optimize,
    });
    const pdf_bench_fonts = @import("build_support/antfly/fonts.zig").create(b, target, pdf_bench_optimize);
    const pdf_bench_platform = if (pdf_bench_optimize == optimize) platform_mod else platform_build.createModule(b, .{
        .root_source_file = b.path("lib/platform/src/root.zig"),
        .filesystem_capacity_source_file = b.path("lib/platform/src/filesystem_capacity.c"),
        .target = target,
        .optimize = pdf_bench_optimize,
        .link_libc = link_libc,
    });
    const pdf_bench_pdf = pdf_build.createModule(b, b.path("lib/pdf"), target, pdf_bench_optimize, pdf_bench_image, pdf_bench_hash, pdf_bench_font, pdf_bench_fonts, pdf_bench_platform);
    const pdf_bench = pdf_build.addBenchmark(b, .{
        .root = b.path("lib/pdf"),
        .target = target,
        .optimize = pdf_bench_optimize,
        .pdf_mod = pdf_bench_pdf,
    });
    b.step("lib-pdf-bench", "Build and install lib-pdf-bench").dependOn(&b.addInstallArtifact(pdf_bench, .{}).step);
    const pdf_safety = addFilteredTestRunArtifact(b, pdf_build.addSafetyTests(b, pdf_mod));
    b.step("lib-pdf-safety-test", "Run focused PDF OCR rendering and parser safety tests").dependOn(&pdf_safety.step);

    const image_conformance = image_build.addConformance(b, .{
        .root = b.path("lib/image"),
        .add_test_run = antfly_tests_build.addFilteredTestRunArtifact,
        .conformance_fetch = conformance_fetch,
        .conformance_fixtures = conformance_fixtures,
        .target = target,
        .optimize = optimize,
        .hash_mod = hash_mod,
        .image_mod = image_mod,
        .spng_paths = lib_image_spng_paths,
    });
    const lib_image_conformance_run_step = b.step("lib-image-conformance", "Run lib/image conformance (fetch missing fixtures)");
    for (image_conformance.runs) |run| lib_image_conformance_run_step.dependOn(&run.step);
    b.step("image-jpeg-seed-corpora-e2e", "Build the lib/image upstream JPEG seed-corpora e2e runner").dependOn(&b.addInstallArtifact(image_conformance.jpeg_seed_corpora, .{}).step);
    b.step("image-jpeg2000-fuzz", "Build the JPEG 2000 fuzz runner").dependOn(&b.addInstallArtifact(image_conformance.jpeg2000_fuzz, .{}).step);

    const lib_google_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = google_mod });
    const run_lib_google_tests = addFilteredTestRunArtifact(b, lib_google_tests);
    const lib_google_test_step = b.step("lib-google-test", "Run Google credential cache and transport tests");
    lib_google_test_step.dependOn(&run_lib_google_tests.step);

    const lib_reranking_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = reranking_mod,
    });
    const run_lib_reranking_tests = b.addRunArtifact(lib_reranking_tests);
    const lib_reranking_test_step = b.step("lib-reranking-test", "Run standalone lib/reranking tests");
    lib_reranking_test_step.dependOn(&run_lib_reranking_tests.step);

    const lib_casbin_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = casbin_mod,
    });
    const run_lib_casbin_tests = b.addRunArtifact(lib_casbin_tests);
    const lib_casbin_test_step = b.step("lib-casbin-test", "Run standalone lib/casbin tests");
    lib_casbin_test_step.dependOn(&run_lib_casbin_tests.step);

    const raft_library_tests = b.addTest(.{
        .name = "raft-library-tests",
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = raft_engine_mod,
        .filters = selectTestFilters(b, &.{}),
    });
    const run_raft_library_tests = addFilteredTestRunArtifact(b, raft_library_tests);
    const raft_library_test_step = b.step("lib-raft-test", "Run standalone raft library tests");
    raft_library_test_step.dependOn(&run_raft_library_tests.step);

    const quepaxa_mod = antfly_imports.quepaxa;
    const consensus_options = b.addOptions();
    consensus_options.addOption(?u64, "seed", b.option(u64, "consensus-vopr-seed", "Replay one consensus VOPR seed instead of the default campaign"));
    const owner_tests = antfly_tests_build.addTests(b, .{
        .consensus_vopr_options = consensus_options,
        .quepaxa = quepaxa_mod,
        .native_inference = embedded.native_inference,
        .strip = strip,
        .inference_enable_cuda = inference_enable_cuda,
        .apple_bridge = if (install_apple_bridge) |install| install.source else null,
        .vopr = vopr_mod,
        .optimize = optimize,
        .standalone_runtime_build_options = standalone_runtime_build_options,
        .openapi_root_check = openapi_root_check,
        .usermgr_mod = usermgr_mod,
        .antfly_imports = antfly_imports,
        .antfly_mod = antfly_mod,
        .embedded_mod = embedded_mod,
        .embedded_api_mod = embedded_api_mod,
        .antfly_embedded_pkg_mod = antfly_embedded_pkg_mod,
        .antfly_embedded_db_pkg_mod = antfly_embedded_db_pkg_mod,
        .antfly_embedded_api_pkg_mod = antfly_embedded_api_pkg_mod,
        .antfly_client_pkg_mod = antfly_client_pkg_mod,
        .embedded_db_mod = embedded.embedded_db_mod,
        .embedded_support_mod = embedded.embedded_support_mod,
        .capi_root_mod = embedded.capi_root_mod,
        .capi_mod = embedded.capi_mod,
        .run_capi_tests = run_capi_tests,
        .run_raft_library_tests = run_raft_library_tests,
    });
    const antfly_test_mod = owner_tests.antfly_test_mod;
    const model_chunk_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod,
        .filters = &.{ "model aware media", "model chunk artifact", "chunked dense", "ordered artifact inventory chunk vector callback" },
    });
    const model_chunk_step = b.step("antfly-media-chunking-test", "Qualify typed chunk provider ownership, artifact recipes and incomplete coverage");
    model_chunk_step.dependOn(&b.addRunArtifact(model_chunk_tests).step);
    const output_recipe_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{ .root_source_file = b.path("lib/chunker/src/outputs.zig"), .target = target, .optimize = optimize }) });
    model_chunk_step.dependOn(&b.addRunArtifact(output_recipe_tests).step);
    const chunk_capability_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod.import_table.get("antfly_inference_remote_capabilities").?,
        .filters = &.{"model aware media remote capability"},
    });
    const remote_capability_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod.import_table.get("antfly_inference_remote_capabilities").?,
    });
    b.step("antfly-remote-capabilities-test", "Verify remote capability discovery, caching and execution lease revocation")
        .dependOn(&b.addRunArtifact(remote_capability_tests).step);
    model_chunk_step.dependOn(&b.addRunArtifact(chunk_capability_tests).step);
    const chunk_error_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod.import_table.get("storage_engine_errors").?,
    });
    const chunk_error_run = b.addRunArtifact(chunk_error_tests);
    model_chunk_step.dependOn(&chunk_error_run.step);
    const error_identity_step = b.step("runtime-error-identities-test", "Validate native error names and model-aware chunk failure transport");
    error_identity_step.dependOn(&chunk_error_run.step);
    const storage_status_run = b.addRunArtifact(b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_antfly_imports.storage_boundary.failure,
    }));
    error_identity_step.dependOn(&storage_status_run.step);
    const storage_identity_run = b.addRunArtifact(b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = production_antfly_imports.storage_boundary.identity,
    }));
    error_identity_step.dependOn(&storage_identity_run.step);
    model_chunk_step.dependOn(&storage_status_run.step);
    const error_provider = b.addLibrary(.{ .name = "chunk-error-test-provider", .root_module = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/runtime_chunk_error_roundtrip_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    }) });
    const error_consumer = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/runtime_chunk_error_roundtrip_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    });
    error_consumer.addImport("storage_engine_errors", antfly_test_mod.import_table.get("storage_engine_errors").?);
    error_consumer.addImport("antfly_test_error_logs", antfly_test_mod.import_table.get("antfly_test_error_logs").?);
    error_consumer.linkLibrary(error_provider);
    const error_roundtrip = b.addRunArtifact(b.addTest(.{
        .root_module = error_consumer,
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    }));
    const graph_reply_provider_mod = b.createModule(.{ .root_source_file = b.path("lib/runtime/src/runtime_graph_reply_roundtrip_test.zig"), .target = target, .optimize = optimize, .link_libc = link_libc });
    graph_reply_provider_mod.addImport("cypher", antfly_test_mod.import_table.get("cypher").?);
    const graph_reply_provider = b.addLibrary(.{ .name = "graph-reply-test-provider", .root_module = graph_reply_provider_mod });
    const graph_reply_consumer = b.createModule(.{ .root_source_file = b.path("lib/runtime/src/runtime_graph_reply_roundtrip_test.zig"), .target = target, .optimize = optimize, .link_libc = link_libc });
    graph_reply_consumer.addImport("cypher", antfly_test_mod.import_table.get("cypher").?);
    graph_reply_consumer.linkLibrary(graph_reply_provider);
    const graph_reply_test = b.addRunArtifact(b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = graph_reply_consumer, .filters = &.{"typed graph callback preserves"} }));
    b.step("cypher-callback-abi-test", "Verify typed graph callbacks across independent native runtimes").dependOn(&graph_reply_test.step);
    error_identity_step.dependOn(&graph_reply_test.step);
    error_identity_step.dependOn(&error_roundtrip.step);
    model_chunk_step.dependOn(&error_roundtrip.step);
    const error_status_run = b.addRunArtifact(b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/runtime_error_abi.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    }) }));
    error_identity_step.dependOn(&error_status_run.step);
    const storage_status_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/runtime_failure_abi.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    error_identity_step.dependOn(&b.addRunArtifact(storage_status_tests).step);
    const provider_failure_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = antfly_test_mod.import_table.get("antfly_inference_provider_failure").?,
    });
    error_identity_step.dependOn(&b.addRunArtifact(provider_failure_tests).step);
    model_chunk_step.dependOn(&error_status_run.step);

    const run_antfly_embedded_pkg_tests = owner_tests.run_antfly_embedded_pkg_tests;
    const run_lite_native_tests = owner_tests.run_lite_native_tests;
    const run_lite_cmd_tests = owner_tests.run_lite_cmd_tests;
    const run_lib_ha_compat_tests = owner_tests.run_lib_ha_compat_tests;
    const antfly_test_step = owner_tests.antfly_test_step;
    const unit_test_step = owner_tests.unit_test_step;
    unit_test_step.dependOn(&@import("build_support/focused_tests.zig").addDagTests(b, target, optimize).step);
    @import("build_support/focused_tests.zig").addDagBench(b, target, optimize);
    unit_test_step.dependOn(&run_documents_tests.step);
    unit_test_step.dependOn(&b.addRunArtifact(openapi_docs_test).step);
    unit_test_step.dependOn(&run_sql_tests.step);
    unit_test_step.dependOn(&run_temporal_tests.step);
    unit_test_step.dependOn(&run_exact_float_tests.step);
    unit_test_step.dependOn(&run_capture_regex_tests.step);
    unit_test_step.dependOn(&run_sql_regex_tests.step);
    unit_test_step.dependOn(&run_pgwire_tests.step);
    unit_test_step.dependOn(&pdf_integration.run.step);
    // HTTP client lifecycle tests belong to lib-test; keep their focused target.
    const vopr_test_step = owner_tests.vopr_test_step;
    const integration_test_step = owner_tests.integration_test_step;
    const chaos_test_step = owner_tests.chaos_test_step;
    const compiled_recall_tests = owner_tests.compiled_recall_tests;

    const test_step = b.step("test", "Run default package test aggregates");
    const conformance_test_step = b.step("conformance-test", "Fetch and run conformance suites");
    const soak_test_step = b.step("soak-test", "Run long-running soak test aggregates");
    const lib_test_step = b.step("lib-test", "Run default standalone library tests");
    lib_test_step.dependOn(&b.top_level_steps.get("grep-test").?.step);
    dependOnAll(conformance_test_step, &.{ lib_toon_conformance_step, lib_image_conformance_run_step });
    lib_test_step.dependOn(&b.top_level_steps.get("lib-cypher-test").?.step);
    lib_test_step.dependOn(&b.top_level_steps.get("cypher-grammar-generated-check").?.step);
    lib_test_step.dependOn(&run_yacc_tests.step);
    lib_test_step.dependOn(&yacc_steps.run_parser_tests.step);
    lib_test_step.dependOn(&run_lib_regex_tests.step);
    lib_test_step.dependOn(&run_raft_library_tests.step);
    lib_test_step.dependOn(&run_lib_jsonschema_tests.step);
    lib_test_step.dependOn(&run_lib_generating_tests.step);
    lib_test_step.dependOn(&run_chat_context_tests.step);
    lib_test_step.dependOn(&run_structured_tests.step);
    lib_test_step.dependOn(&run_group_source_tests.step);
    lib_test_step.dependOn(&run_decisions_unit_tests.step);
    lib_test_step.dependOn(&run_lib_embeddings_tests.step);
    lib_test_step.dependOn(&run_lib_vectorindex_tests.step);
    lib_test_step.dependOn(&run_lib_hash_tests.step);
    lib_test_step.dependOn(&run_lib_compress_tests.step);
    lib_test_step.dependOn(&run_lib_resolver_tests.step);
    lib_test_step.dependOn(&run_vector_cancellation_tests.step);
    lib_test_step.dependOn(&run_lib_chunking_tests.step);
    lib_test_step.dependOn(&run_lib_google_tests.step);
    lib_test_step.dependOn(&run_lib_reranking_tests.step);
    lib_test_step.dependOn(&run_httpx_transport_regression_tests.step);
    lib_test_step.dependOn(&run_lib_casbin_tests.step);
    lib_test_step.dependOn(&run_lib_toon_tests.step);
    lib_test_step.dependOn(&run_lib_mcp_tests.step);
    lib_test_step.dependOn(&run_lib_a2a_tests.step);
    lib_test_step.dependOn(&run_lib_image_tests.step);
    lib_test_step.dependOn(&run_png_tests.step);
    lib_test_step.dependOn(&run_jpeg2000_decode_tests.step);
    lib_test_step.dependOn(&run_lib_pdf_tests.step);
    lib_test_step.dependOn(&run_documents_tests.step);
    lib_test_step.dependOn(&b.top_level_steps.get("test-media").?.step);
    lib_test_step.dependOn(&b.top_level_steps.get("test-video").?.step);
    lib_test_step.dependOn(&run_lib_scraping_tests.step);
    lib_test_step.dependOn(&run_hf_tokenizer_tests.step);
    lib_test_step.dependOn(platform_test_step);
    dependOnAll(lib_test_step, &.{
        &run_lib_json_tests.step,
        lib_onnx_test_step,
        &run_objectstore_tests.step,
        &run_httpx_json_tests.step,
        &run_httpx_tests.step,
    });
    soak_test_step.dependOn(owner_tests.vopr_soak_test_step);
    soak_test_step.dependOn(owner_tests.storage_workload_soak_step);
    const lib_transcribing_tests = b.addTest(.{
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = transcribing_mod,
    });
    const run_lib_transcribing_tests = b.addRunArtifact(lib_transcribing_tests);
    @import("lib/apple_native/build_support.zig").configureTest(b, run_lib_transcribing_tests, if (install_apple_bridge) |install| install.source else null);
    run_lib_transcribing_tests.has_side_effects = apple_providers_enabled;
    const lib_transcribing_test_step = b.step("lib-transcribing-test", "Run standalone lib/transcribing tests");
    b.step("lib-transcribing-check", "Compile transcribing tests without executing them").dependOn(&lib_transcribing_tests.step);
    lib_transcribing_test_step.dependOn(&run_lib_transcribing_tests.step);

    const audio_conformance = audio_build.addConformance(b, .{
        .root = b.path("lib/audio"),
        .conformance_fetch = conformance_fetch,
        .conformance_fixtures = conformance_fixtures,
        .target = target,
    });
    const audio_conformance_step = b.step("lib-audio-conformance", "Run lib/audio conformance (fetch missing fixtures)");
    for (audio_conformance) |run| audio_conformance_step.dependOn(&run.step);
    conformance_test_step.dependOn(audio_conformance_step);

    const regex_bench_mod = b.createModule(.{
        .root_source_file = b.path("lib/regex/bench/regex_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    regex_bench_mod.addImport("antfly_regex", regex_mod);
    regex_bench_mod.addImport("antfly_fst", fst_mod);
    const regex_bench = b.addExecutable(.{
        .name = "regex_bench",
        .root_module = regex_bench_mod,
    });

    const regex_bench_step = b.step("regex-bench", "Build and install regex_bench");
    regex_bench_step.dependOn(&b.addInstallArtifact(regex_bench, .{}).step);

    const json_bench_mod = b.createModule(.{
        .root_source_file = b.path("lib/json/bench/json_bench.zig"),
        .target = target,
        .optimize = optimize,
    });
    json_bench_mod.addImport("antfly-json", json_mod);

    const json_bench = b.addExecutable(.{
        .name = "json_bench",
        .root_module = json_bench_mod,
    });

    const json_bench_step = b.step("json-bench", "Build and install json_bench");
    json_bench_step.dependOn(&b.addInstallArtifact(json_bench, .{}).step);

    inline for (.{ "gemmarilla", "memorilla" }) |name| {
        const reader_mod = b.createModule(.{
            .root_source_file = b.path("pkg/inference/src/bench/" ++ name ++ ".zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        reader_mod.addImport("inference_internal", inference_graph.inference_internal_mod);
        inference_graph.identities.addImports(reader_mod);
        const reader = b.addExecutable(.{ .name = "antfly-" ++ name, .root_module = reader_mod });
        b.step("inference-" ++ name, "Build the native " ++ name ++ " reader and decoder")
            .dependOn(&b.addInstallArtifact(reader, .{}).step);
    }

    const tokenizer_bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/tokenizer_benchmark.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tokenizer_bench_mod.addImport("inference_tokenizer", inference_graph.inference_tokenizer_mod);
    const tokenizer_bench = b.addExecutable(.{
        .name = "tokenizer_benchmark",
        .root_module = tokenizer_bench_mod,
    });
    const install_tokenizer_bench = b.addInstallArtifact(tokenizer_bench, .{});
    const tokenizer_bench_build_step = b.step(
        "bench-tokenizer-build",
        "Build the native Zig HuggingFace tokenizer benchmark binary",
    );
    tokenizer_bench_build_step.dependOn(&install_tokenizer_bench.step);

    const tokenizer_bench_step = b.step("bench-tokenizer", "Build and install tokenizer_benchmark");
    tokenizer_bench_step.dependOn(&b.addInstallArtifact(tokenizer_bench, .{}).step);

    const benchmarks = antfly_benches_build.addBenchmarks(b, .{
        .consensus_vopr_options = consensus_options,
        .quepaxa = quepaxa_mod,
        .vopr = vopr_mod,
        .api_bench_standalone = api_bench_standalone,
        .optimize = optimize,
        .strip = strip,
        .with_tla = with_tla,
        .antfly_imports = antfly_imports,
        .antfly_mod = antfly_mod,
        .antfly_test_mod = antfly_test_mod,
        .run_lib_ha_compat_tests = run_lib_ha_compat_tests,
        .compiled_recall_tests = compiled_recall_tests,
        .conformance_fetch = conformance_fetch,
        .conformance_fixtures = conformance_fixtures,
    });
    const recall_ci_test_step = benchmarks.recall_ci_test_step;
    vopr_test_step.dependOn(benchmarks.quepaxa_vopr_test_step);

    const runtime = antfly_runtime_build.addRuntime(b, .{
        .target = target,
        .optimize = optimize,
        .strip = strip,
        .link_libc = link_libc,
        .sanitize_thread = sanitize_thread,
        .cpu_inference = !inference_enable_cuda and !inference_enable_metal,
        .runtime_artifact_role = runtime_artifact_role,
        .structlog_mod = structlog_mod,
        .platform_mod = platform_mod,
        .hash_mod = hash_mod,
        .production_antfly_imports = production_antfly_imports,
        .antfly_client_pkg_mod = antfly_client_pkg_mod,
        .capi_mod = capi_mod,
        .native_storage = embedded.native_storage,
        .native_enrichment = embedded.native_enrichment,
        .native_inference = embedded.native_inference,
    });
    b.step("linked-inference-abi-integration-test", "Run the production-linked inference function-table and binary-payload ABI probe").dependOn(&runtime.run_linked_inference_abi_integration.step);
    owner_tests.standalone_runtime_test_step.dependOn(&runtime.run_linked_inference_abi_integration.step);
    const antfly_main = runtime.antfly_main;
    const runtime_library_artifacts = runtime.runtime_library_artifacts;
    // This fixture intentionally tests the inline host implementation. Compile
    // its function-table export in the same image, so the shared storage owner
    // resolves to that host instead of introducing a second codec/TLS owner.
    owner_tests.lib_standalone_runtime_tests.root_module.addImport("antfly_inference_native_exports", embedded.native_inference.root_module);
    if (production_antfly_imports.shared_inference_core) @import("build_support/embedded/source_owner.zig").registerLocalProvider(owner_tests.lib_standalone_runtime_tests.root_module, embedded.native_inference);
    const consumer_test_metadata = @import("lib/build_info/build_support.zig").create(b, .{
        .root = b.path("lib/build_info"),
        .target = target,
        .optimize = optimize,
        .version = "test",
    });
    // Filtered executables can share a root module. Link inputs belong to the
    // module, so attach them once even when several compile steps consume it.
    var linked_consumer_modules: std.AutoHashMapUnmanaged(*std.Build.Module, void) = .empty;
    defer linked_consumer_modules.deinit(b.allocator);
    for (owner_tests.linked_consumer_tests) |tests| {
        const entry = linked_consumer_modules.getOrPut(b.allocator, tests.root_module) catch @panic("OOM");
        if (entry.found_existing) continue;
        tests.root_module.addObject(consumer_test_metadata.object);
        antfly_runtime_build.linkStorageRuntime(tests.root_module, runtime_library_artifacts, production_antfly_imports.local_inference);
    }
    for (owner_tests.vopr_storage_modules) |module| module.addObject(consumer_test_metadata.object);
    antfly_runtime_build.linkVoprStorageRuntime(b, &owner_tests.vopr_storage_modules, runtime_library_artifacts, embedded.native_storage, production_antfly_imports.local_inference);
    const standalone_initial_fk_tests = owner_tests.standalone_initial_fk_tests;
    standalone_initial_fk_tests.root_module.addObject(consumer_test_metadata.object);
    antfly_runtime_build.linkStorageRuntime(standalone_initial_fk_tests.root_module, runtime_library_artifacts, production_antfly_imports.local_inference);
    const run_standalone_initial_fk_tests = antfly_tests_build.addFilteredTestRunArtifact(b, standalone_initial_fk_tests);
    b.step("antfly-standalone-initial-fk-test", "Run linked native standalone initial-FK owner publication tests").dependOn(&run_standalone_initial_fk_tests.step);
    const sql_connection_admission_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/api/sql/session/connection_admission.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    b.step("antfly-sql-connection-admission-test", "Verify bounded per-connection execution and safe lease reuse").dependOn(&b.addRunArtifact(sql_connection_admission_tests).step);
    const pessimistic_lock_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/storage/pessimistic_lock/contract.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    b.step("antfly-pessimistic-lock-contract-test", "Verify PostgreSQL lock modes, reentrance and savepoint-owned grants").dependOn(&b.addRunArtifact(pessimistic_lock_tests).step);
    const pessimistic_authority_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/pessimistic_lock_authority_test.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    b.step("antfly-pessimistic-lock-authority-test", "Verify native command namespaces and lock authority contracts").dependOn(&b.addRunArtifact(pessimistic_authority_tests).step);
    const pessimistic_ledger_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/storage/pessimistic_lock/ledger.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    b.step("antfly-pessimistic-lock-ledger-test", "Verify exact lock effects, atomic ownership and bounded receipts").dependOn(&b.addRunArtifact(pessimistic_ledger_tests).step);

    const retained_graph_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .filters = &.{
        "retained graph ",
        "graph maintenance artifact reset",
        "graph maintenance counter",
        "graph maintenance interrupted encrypted counter repair",
        "graph maintenance reverse rebuild",
        "graph private writer view advances both catalogs",
    }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/retained_graph_test_root.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    production_antfly_imports.configureStorage(b, retained_graph_tests.root_module, true);
    production_antfly_imports.storage_boundary.configureSources(retained_graph_tests.root_module, false, false);
    b.step("antfly-retained-graph-test", "Verify immutable graph cuts retain backing stores across index retirement").dependOn(&b.addRunArtifact(retained_graph_tests).step);

    const retained_graph_db_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .filters = &.{ "retained graph statement cut", "storage.db snapshot admission rechecks privacy before delivering", "storage.db snapshot admission replays an ordered cursor from a retained timeline", "graph read ownership", "core close retires cached text readers", "db portable restore graph repair publishes", "db portable restore binds direct edges", "db graph repair backfills field contributions", "db index repair streams graph artifact rebuild in batches", "db encrypted posting vector WAL close seals", "IndexManager encrypted vector WAL idle publication", "raw graph opaque lease retains", "db document join text membership", "ranked text predicates use the pinned primary", "privacy SQL text sessions" }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/retained_graph_db_test_root.zig"),
        .strip = strip,
        .target = target,
        .optimize = optimize,
    }) });
    production_antfly_imports.configureStorage(b, retained_graph_db_tests.root_module, true);
    production_antfly_imports.storage_boundary.configureSources(retained_graph_db_tests.root_module, false, false);
    b.step("antfly-retained-graph-db-test", "Verify primary, graph and text snapshots retain one statement cut").dependOn(&b.addRunArtifact(retained_graph_db_tests).step);

    const native_fk_generation_tests = b.addTest(.{
        .filters = &.{ "SQL relation lifetime native missing BEGIN retention snapshots", "SQL relation lifetime native completed ordinary close history", "row-policy coupled schema", "storage.db snapshot mutation move releases its sole reader before capture", "db native checked atomic intent commits rows and unique effects once without participant records", "db native checked atomic providers", "db SQL relation lifetime FK receipt positions", "SQL relation lifetime applied FK receipt", "db owner reopen pins old child schema", "db native FK generation receipts survive restart", "db native lost-image target", "db native schema-only snapshot target", "db native unpublished empty image replacement", "native empty origins", "native empty attempt marker", "native lost-image", "db native never acknowledged", "db native source retirement", "SQL relation lifetime abandoned private group", "UNLOGGED schema only", "UNLOGGED portable logical manifest", "native dense vector storage authority", "unacknowledged policy generations replay" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/native_fk_generation_test_root.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    production_antfly_imports.configureStorage(b, native_fk_generation_tests.root_module, true);
    production_antfly_imports.storage_boundary.configureSources(native_fk_generation_tests.root_module, false, false);
    @import("build_support/antfly/test_support.zig").addTestCheckStep(b, native_fk_generation_tests, "antfly-native-fk-generation-check", "Type-check the owning native generation tests without emitting their binary");
    const native_fk_generation_run = b.addRunArtifact(native_fk_generation_tests);
    native_fk_generation_run.addArg("--require-no-skips");
    b.step("antfly-native-fk-generation-test", "Verify native FK control and schema receipts commit atomically and survive replay/restart").dependOn(&native_fk_generation_run.step);

    const native_graph_contract = b.addTest(.{
        .filters = &.{ "db graph transaction effects", "db graph schema NONE", "prepared graph", "graph intent reader fence", "graph preparation native absence", "graph preparation schema NONE", "shared mutation coalescing", "SQL trigger frame uses stable logical identity", "trigger absence layout accepts opaque unsigned identity" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        .root_module = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/graph_transaction_test_root.zig"), .target = target, .optimize = optimize }),
    });
    production_antfly_imports.configureStorage(b, native_graph_contract.root_module, true);
    production_antfly_imports.storage_boundary.configureSources(native_graph_contract.root_module, false, false);
    const native_graph_contract_run = b.addRunArtifact(native_graph_contract);
    native_graph_contract_run.addArg("--require-no-skips");
    b.step("antfly-native-graph-transaction-test", "Qualify real graph intent vote atomic commit abort and cold replay").dependOn(&native_graph_contract_run.step);

    const graph_transfer_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .filters = &.{ "online graph transfer", "ordered artifact inventory graph mutation", "physical artifact catalog view", "source artifact batch", "source artifact descriptors", "ordered artifact inventory source layout cache" }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/graph_transfer_test.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    production_antfly_imports.configureRuntimeContracts(graph_transfer_tests.root_module);
    graph_transfer_tests.root_module.addImport("antfly_hash", hash_mod);
    production_antfly_imports.storage_boundary.configureSources(graph_transfer_tests.root_module, false, false);
    const run_graph_transfer_tests = b.addRunArtifact(graph_transfer_tests);
    b.step("antfly-graph-transfer-test", "Validate certified graph artifact generation transfer").dependOn(&run_graph_transfer_tests.step);
    // The storage lanes already own every named graph-transfer contract.
    // Keep this focused target without compiling a duplicate aggregate image.
    const standalone_policy_ha_tests = owner_tests.standalone_policy_ha_tests;
    standalone_policy_ha_tests.root_module.addObject(consumer_test_metadata.object);
    antfly_runtime_build.linkStorageRuntime(standalone_policy_ha_tests.root_module, runtime_library_artifacts, production_antfly_imports.local_inference);
    const run_standalone_policy_ha_tests = antfly_tests_build.addFilteredTestRunArtifact(b, standalone_policy_ha_tests);
    b.step("antfly-standalone-policy-ha-test", "Run native standalone and HA row-policy publication regressions").dependOn(&run_standalone_policy_ha_tests.step);
    // Native activation must remain covered by the existing physical-owner
    // CI gates, not only by developer-invoked focused targets.
    for ([_]*std.Build.Step.Run{ run_standalone_initial_fk_tests, run_standalone_policy_ha_tests }) |run| {
        owner_tests.storage_test_step.dependOn(&run.step);
        owner_tests.integration_test_step.dependOn(&run.step);
    }

    // These three compile real CLI/server boot paths (Lite command tests,
    // the standalone runtime's HA/hot-standby/Lite surface, and the public
    // API parity e2e suite) that reach the real storage-kernel owner through
    // api/kernel_owner_source.zig the same way production does, independent
    // of the control-only source selection most unit tests use. Each already
    // compiles from its own dedicated module (not the shared antfly_test_mod
    // or standalone_runtime_test_mod), so linking the owner archive here
    // reaches only this one compile per fixture.
    for ([_]*std.Build.Step.Compile{
        owner_tests.lite_cmd_tests,
        owner_tests.lib_standalone_runtime_tests,
        owner_tests.public_api_parity_tests,
    }) |tests| {
        const entry = linked_consumer_modules.getOrPut(b.allocator, tests.root_module) catch @panic("OOM");
        if (entry.found_existing) continue;
        tests.root_module.addObject(consumer_test_metadata.object);
        antfly_runtime_build.linkStorageRuntime(tests.root_module, runtime_library_artifacts, production_antfly_imports.local_inference);
    }

    const storage_owner_runs = @import("pkg/antfly/build/storage_owner_tests.zig").add(b, target, optimize, production_antfly_imports, vopr_mod, runtime_library_artifacts);
    const storage_failure_identity_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = production_antfly_imports.storage_boundary.identity });
    storage_owner_runs.runs[0].step.dependOn(&b.addRunArtifact(storage_failure_identity_tests).step);
    b.step("antfly-storage-owner-test", "Run real compiled storage owner ABI regressions").dependOn(&storage_owner_runs.runs[0].step);
    b.step("antfly-storage-owner-source-test", "Run compiled owner source and callback regressions").dependOn(&storage_owner_runs.runs[1].step);
    owner_tests.storage_test_step.dependOn(&b.top_level_steps.get("local-query-contract-test").?.step);
    owner_tests.unit_test_step.dependOn(&b.top_level_steps.get("aggregation-plan-test").?.step);
    owner_tests.unit_test_step.dependOn(&b.top_level_steps.get("query-paging-test").?.step);
    owner_tests.integration_test_step.dependOn(&b.top_level_steps.get("local-query-contract-test").?.step);
    for (storage_owner_runs.runs) |run| {
        owner_tests.storage_test_step.dependOn(&run.step);
        owner_tests.integration_test_step.dependOn(&run.step);
    }

    const install_storage_boundary_bench = b.addInstallArtifact(storage_owner_runs.benchmark, .{});
    b.top_level_steps.get("antfly-storage-bench").?.step.dependOn(&install_storage_boundary_bench.step);
    b.step("storage-boundary-bench", "Build only the production storage-owner transport benchmark").dependOn(&install_storage_boundary_bench.step);

    const antfly_main_tests = runtime.antfly_main_tests;
    const run_antfly_main_tests = b.addRunArtifact(antfly_main_tests);
    addRuntimeTestFilters(b, run_antfly_main_tests, selectTestFilters(b, &.{}));
    const antfly_main_test_step = b.step("antfly-main-test", "Run top-level Antfly CLI tests");
    antfly_main_test_step.dependOn(&run_antfly_main_tests.step);
    unit_test_step.dependOn(&run_antfly_main_tests.step);

    const maintenance_process_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/maintenance_process_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configure(b, maintenance_process_mod, link_libc);
    maintenance_process_mod.addImport("vopr", vopr_mod);
    maintenance_process_mod.addImport("antfly_openapi_specs", antfly_imports.embedded_openapi);
    maintenance_process_mod.addImport("antfly_platform", platform_mod);
    maintenance_process_mod.addImport("httpx", httpx_mod);
    const maintenance_process = b.addExecutable(.{
        .name = "maintenance-process-tests",
        .root_module = maintenance_process_mod,
    });
    maintenance_process.root_module.linkLibrary(
        runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.api_kernel)].?,
    );
    const run_maintenance_process = b.addRunArtifact(maintenance_process);
    run_maintenance_process.has_side_effects = true;
    if (@import("antfly_platform").canRunNativeProcess(b, maintenance_process)) {
        integration_test_step.dependOn(&run_maintenance_process.step);
    } else {
        // Child processes execute this same target directly. Keep cross-build
        // coverage without attempting to spawn foreign binaries from a fixture.
        integration_test_step.dependOn(&maintenance_process.step);
    }

    // The aggregate intentionally runs with normal CPU concurrency. Give every
    // compile step a conservative scheduler claim unless it already has a
    // measured, domain-specific claim above; CI supplies the cgroup-aware
    // aggregate budget through --maxrss.
    assignDefaultAggregateMaxRss(
        b,
        unit_test_step,
        @as(usize, if (target.result.os.tag == .macos) 10 else 7) * 1024 * 1024 * 1024,
        6 * 1024 * 1024 * 1024,
    );

    const analysis_map = b.option(bool, "server-analysis-map", "Keep private raw linker input ranges and paths for size analysis") orelse false;
    const server_map = (b.option(bool, "server-link-map", "Install a private address map from the stripped server link") orelse false) or analysis_map;
    if (server_map and (!strip or !link_libc or (target.result.os.tag != .macos and target.result.os.tag != .linux)))
        std.process.fatal("-Dserver-link-map requires a stripped Linux or macOS server with libc", .{});
    const native_debug = target.result.os.tag == .macos and optimize == .debug and target.result.cpu.arch == b.graph.host.result.cpu.arch;
    const install_antfly: *std.Build.Step = if (server_map or native_debug) external: {
        // External linkers expose the final address map and handle the
        // large Debug server beyond Zig's Mach-O relocation range.
        const native = @import("build_support/embedded/shared_library.zig");
        // Provider archives own these C/ObjC implementations. A relocatable
        // entry must import only their declarations: bundling them again
        // corrupts selector references during the final Mach-O link.
        @import("build_support/embedded/source_owner.zig").finalizeExecutableLinks(b, antfly_main);
        const entry_module = native.nativeExecutableEntryModule(b, antfly_main.root_module);
        const object = b.addObject(.{
            .name = if (native_debug) "antfly-debug-entry" else "antfly-server-entry",
            .root_module = entry_module,
            .use_llvm = true,
        });
        // Linux CRT supplies _start only at the final executable link.
        object.entry = if (target.result.os.tag == .linux) .{ .symbol_name = "main" } else .enabled;
        object.bundle_compiler_rt = false;
        object.bundle_ubsan_rt = false;
        const image = native.executableLink(b, object, "antfly", server_map, analysis_map);
        // Lite CLI commands open storage on the main thread. Match the 32 MiB
        // Debug stack used by embedded runtime-open workers for dense indexes.
        if (native_debug) image.link.addArgs(&.{ "-stack_size", "0x2000000" });
        native.addNativeExecutableLinks(b, image, object, antfly_main.root_module);
        const install = b.addInstallFileWithDir(image.binary, .bin, antfly_bin_name);
        if (image.analysis) |map| install.step.dependOn(&b.addInstallFile(map, "antfly.analysis.map").step);
        if (image.map) |map| install.step.dependOn(&b.addInstallFile(map, "antfly.map").step);
        break :external &install.step;
    } else &b.addInstallArtifact(antfly_main, .{ .dest_sub_path = antfly_bin_name }).step;
    if (install_apple_bridge) |install| install_antfly.dependOn(&install.step);
    const install_antfarm_assets = b.addInstallDirectory(.{
        .source_dir = b.path("pkg/antfly/antfarm"),
        .install_dir = .prefix,
        .install_subdir = "share/antfly/antfarm",
    });
    b.getInstallStep().dependOn(install_antfly);
    b.getInstallStep().dependOn(&install_antfarm_assets.step);
    const antfly_step = b.step("antfly", "Build and install the top-level Antfly CLI");
    antfly_step.dependOn(install_antfly);
    antfly_step.dependOn(&install_antfarm_assets.step);
    const cli_licenses = @import("lib/product_licenses/build.zig").installApache(b, b.path(".."), "antfly", "share/licenses/antfly");
    antfly_step.dependOn(cli_licenses);
    for (owner_tests.native_return_live) |run| run.step.dependOn(antfly_step);
    b.getInstallStep().dependOn(cli_licenses);

    const lite_cli_smoke = b.addExecutable(.{
        .name = "antfly-lite-cli-smoke",
        .root_module = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/tests/lite_cli_smoke.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    lite_cli_smoke.root_module.addImport("antfly_build_capabilities", production_antfly_imports.build_capabilities);
    const run_antfly_lite_cli_smoke = b.addRunArtifact(lite_cli_smoke);
    run_antfly_lite_cli_smoke.addArtifactArg2(antfly_main, .{ .make_absolute = true });
    b.step("cli-smoke-test", "Exercise public Lite and inference commands without model downloads").dependOn(&run_antfly_lite_cli_smoke.step);
    const library_step = b.step("libantfly", "Build and install the embedding library, header, and pkg-config metadata");
    library_step.dependOn(&b.top_level_steps.get("licenses-libantfly").?.step);
    library_step.dependOn(install_libantfly);
    library_step.dependOn(&install_capi_header.step);
    const release_step = b.step("release", "Build the Antfly CLI and embedding library");
    release_step.dependOn(antfly_step);
    release_step.dependOn(library_step);

    const lite_test_step = b.step("lite-test", "Run Lite backend, CLI, bindings, examples, and C ABI packaging checks");
    lite_test_step.dependOn(&run_antfly_main_tests.step);
    lite_test_step.dependOn(&run_lite_cmd_tests.step);
    lite_test_step.dependOn(&run_lite_native_tests.step);
    lite_test_step.dependOn(&run_capi_smoke.step);
    lite_test_step.dependOn(&run_capi_conformance.step);
    lite_test_step.dependOn(&run_lite_go_tests.step);
    lite_test_step.dependOn(&run_lite_py_tests.step);
    lite_test_step.dependOn(&run_lite_rs_tests.step);
    lite_test_step.dependOn(&run_lite_ts_tests.step);
    lite_test_step.dependOn(&run_lite_go_example.step);
    lite_test_step.dependOn(&run_antfly_lite_cli_smoke.step);
    lite_test_step.dependOn(&run_cabi_packaging_tests.step);
    lite_test_step.dependOn(&run_capi_tests.step);
    lite_test_step.dependOn(&run_antfly_embedded_pkg_tests.step);

    dependOnAll(antfly_test_step, &.{
        unit_test_step,
        vopr_test_step,
        integration_test_step,
        recall_ci_test_step,
        chaos_test_step,
    });

    dependOnAll(test_step, &.{
        lib_test_step,
        antfly_test_step,
        inference_steps.inference_test,
        inference_steps.inference_finetune_test,
    });

    // `test` owns more than the Antfly unit-test subgraph. Fill in claims for
    // simulation, integration, recall, chaos, and inference steps
    // too so --maxrss bounds the complete aggregate instead of only one arm.
    assignDefaultAggregateMaxRss(
        b,
        test_step,
        @as(usize, if (target.result.os.tag == .macos) 10 else 7) * 1024 * 1024 * 1024,
        6 * 1024 * 1024 * 1024,
    );

    // The VOPR workflow also selects focused and build-only roots that need
    // not be reachable from `test`. Account for every compile/run before the
    // cgroup-aware wrapper admits parallel work; preserve measured claims.
    for ([_][]const u8{
        "antfly-raft-transport-test",  "standby-vopr-test",                "vopr-runtime-test",
        "restore-admission-vopr-test", "vopr-determinism-audit",           "vopr-build",
        "antfly",                      "antfly-storage-owner-source-test", "antfly-api-hosted-recovery-test",
    }) |name| {
        assignDefaultAggregateMaxRss(
            b,
            &b.top_level_steps.get(name).?.step,
            @as(usize, if (target.result.os.tag == .macos) 10 else 7) * 1024 * 1024 * 1024,
            6 * 1024 * 1024 * 1024,
        );
    }

    const hbc_trace_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/tools/hbc_trace.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_trace_mod.addImport("antfly-zig", antfly_mod);
    const recall_common_mod = b.createModule(.{
        .root_source_file = b.path("bench/vectors/recall_common.zig"),
        .target = target,
        .optimize = optimize,
    });
    recall_common_mod.addImport("antfly-zig", antfly_mod);
    hbc_trace_mod.addImport("recall_common", recall_common_mod);

    const hbc_trace = b.addExecutable(.{
        .name = "hbc_trace",
        .root_module = hbc_trace_mod,
    });

    const hbc_trace_step = b.step("hbc-trace", "Build and install hbc_trace");
    hbc_trace_step.dependOn(&b.addInstallArtifact(hbc_trace, .{}).step);

    const hbc_leaf_debug_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/tools/hbc_leaf_debug.zig"),
        .target = target,
        .optimize = optimize,
    });
    hbc_leaf_debug_mod.addImport("antfly-zig", antfly_mod);
    hbc_leaf_debug_mod.addImport("recall_common", recall_common_mod);

    const hbc_leaf_debug = b.addExecutable(.{
        .name = "hbc_leaf_debug",
        .root_module = hbc_leaf_debug_mod,
    });

    const hbc_leaf_debug_step = b.step("hbc-leaf-debug", "Build and install hbc_leaf_debug");
    hbc_leaf_debug_step.dependOn(&b.addInstallArtifact(hbc_leaf_debug, .{}).step);
    if (b.option(bool, "test-progress", "Label existing antfly-unit-test run nodes without changing test selection or scheduling") orelse false) {
        antfly_tests_build.labelTestRuns(b, unit_test_step);
        antfly_tests_build.labelTestRuns(b, lib_test_step);
    }
    @import("build_support/antfly/test_support.zig").configureSimpleTestRuns(b, test_step);
    @import("build_support/embedded/source_owner.zig").finalize(b);
    const unit_ownership_baseline = @import("pkg/antfly/build/unit_test_ownership.zig").applyWithSourceOwners(b, unit_test_step, @import("build_support/antfly/test_partitions.zig").consumerFor);
    @import("pkg/antfly/build/unit_test_inventory.zig").add(b, unit_test_step, unit_ownership_baseline, &.{
        lib_test_step,
        &b.top_level_steps.get("inference-test").?.step,
        &b.top_level_steps.get("inference-finetune-test").?.step,
    });
    const unit_gate = b.step("unit-test", "Run unit ownership gates and mandatory SQL extension contracts");
    // Keep the exact audited extension owners in this same build DAG. Cache
    // release below must see their shared compiler/linker/runtime consumers.
    for ([_][]const u8{ "lib-test", "antfly-unit-test", "inference-test", "inference-finetune-test", "unit-test-inventory", "antfly-api-sql-extension-originals-test", "antfly-metadata-sql-extension-test", "sql-package-callable-test" }) |name|
        unit_gate.dependOn(&b.top_level_steps.get(name).?.step);
    // The macOS final link adds runtime archives that need the same strip policy.
    @import("pkg/antfly/build/linked_tests.zig").finalizeNativeLinks(b);
    @import("antfly_platform").strip_policy.apply(b, strip);
    @import("build_support/antfly/test_cache_lifetime.zig").add(b, unit_gate);
    if (server_map and target.result.os.tag == .linux) {
        // ELF local symbol names disappear under -fstrip. LLD retains the
        // names of live input sections, including private Zig functions.
        var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
        defer steps.deinit();
        @import("build_support/compile_memory.zig").collectSteps(install_antfly, &steps, false);
        var it = steps.keyIterator();
        while (it.next()) |step| {
            const artifact = step.*.cast(std.Build.Step.Compile) orelse continue;
            if (artifact.kind == .lib or artifact.kind == .obj) {
                artifact.link_function_sections = true;
                if (analysis_map) artifact.link_data_sections = true;
            }
        }
    }
    // Maker can reuse the normal configuration when only --time-report changes.
    // Key the higher diagnostic reservations into the build graph explicitly.
    const timed = b.option(bool, "profile-compiler-time", "Reserve memory for --time-report instrumentation") orelse b.graph.time_report;
    if (production_antfly_imports.stripped_remote) |profile| profile.apply(b, install_antfly, timed);
    @import("build_support/compile_memory.zig").applyMemoryOverrides(b);
    return .{ .runtime = runtime, .inference = inference_graph, .wasm = wasm.artifact, .inference_steps = inference_steps };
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
