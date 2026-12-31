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
const Translator = @import("translate_c").Translator;
const AntflyRootImports = @import("../antfly/imports.zig").AntflyRootImports;

/// Freestanding composition has no native cloud authentication or lake I/O.
pub fn configureBrowserModule(
    b: *std.Build,
    storage_boundary: @import("storage_boundary.zig").Modules,
    mod: *std.Build.Module,
    build_options: *std.Build.Step.Options,
    build_capabilities: *std.Build.Module,
    json_mod: *std.Build.Module,
    public_openapi_mod: *std.Build.Module,
    query_openapi_mod: *std.Build.Module,
    indexes_openapi_mod: *std.Build.Module,
    sort_openapi_mod: *std.Build.Module,
    metadata_openapi_mod: *std.Build.Module,
    schema_openapi_mod: *std.Build.Module,
    reranking_mod: *std.Build.Module,
    objectstore_mod: *std.Build.Module,
    httpx_mod: *std.Build.Module,
    platform_mod: *std.Build.Module,
    chunking_mod: *std.Build.Module,
    bloom_mod: *std.Build.Module,
    vector_mod: *std.Build.Module,
    vectorindex_mod: *std.Build.Module,
    hash_mod: *std.Build.Module,
    fst_mod: *std.Build.Module,
    regex_mod: *std.Build.Module,
    sql_regex_mod: *std.Build.Module,
    image_mod: *std.Build.Module,
    font_mod: *std.Build.Module,
    pdf_mod: *std.Build.Module,
    handlebars_mod: *std.Build.Module,
    add_snowball_module: *const fn (*std.Build, *std.Build.Module) void,
) void {
    storage_boundary.configure(mod, false, false);
    mod.addOptions("build_options", build_options);
    mod.addImport("antfly_build_capabilities", build_capabilities);
    mod.addImport("antfly-json", json_mod);
    mod.addImport("antfly_public_openapi", public_openapi_mod);
    mod.addImport("antfly_query_openapi", query_openapi_mod);
    mod.addImport("antfly_indexes_openapi", indexes_openapi_mod);
    mod.addImport("antfly_sort_openapi", sort_openapi_mod);
    mod.addImport("antfly_metadata_openapi", metadata_openapi_mod);
    // schema/table_schema_impl.zig takes the public table storage mode and
    // the relational wire types from the schema OpenAPI module (#784).
    mod.addImport("antfly_schema_openapi", schema_openapi_mod);
    mod.addImport("antfly_reranking", reranking_mod);
    mod.addImport("objectstore", objectstore_mod);
    mod.addImport("httpx", httpx_mod);
    mod.addImport("antfly_platform", platform_mod);
    mod.addImport("antfly_chunking", chunking_mod);
    mod.addImport("antfly_chunking_api_openapi", chunking_mod.import_table.get("antfly_chunking_api_openapi").?);
    mod.addImport("bloom", bloom_mod);
    mod.addImport("antfly_vector", vector_mod);
    mod.addImport("antfly_vectorindex", vectorindex_mod);
    mod.addImport("antfly_hash", hash_mod);
    mod.addImport("antfly_fst", fst_mod);
    mod.addImport("antfly_regex", regex_mod);
    mod.addImport("antfly_sql_regex", sql_regex_mod);
    mod.addImport("antfly_image", image_mod);
    mod.addImport("antfly_font", font_mod);
    mod.addImport("antfly_pdf", pdf_mod);
    mod.addImport("handlebars", handlebars_mod);
    add_snowball_module(b, mod);
}
const addMacosSdkPaths = @import("antfly_platform").addMacosSdkPaths;
const addFilteredTestRunArtifact = @import("../antfly/test_support.zig").addFilteredTestRunArtifact;
const linked_tests = @import("../../pkg/antfly/build/linked_tests.zig");
const addSnowballModule = @import("snowball.zig").addSnowballModule;
const selectTestFilters = @import("../antfly/test_support.zig").selectTestFilters;

pub const AddEmbeddedOptions = struct {
    version: []const u8,
    server_integration_tests: bool = false,
    vopr: *std.Build.Module,
    optimize: std.lang.Optimize,
    strip: bool,
    antfly_imports: AntflyRootImports,
    antfly_mod: *std.Build.Module,
};
pub const AddEmbeddedResult = struct {
    native_storage: ?*std.Build.Step.Compile,
    native_inference: *std.Build.Step.Compile,
    native_enrichment: *std.Build.Step.Compile,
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
    libantfly_link_mod: *std.Build.Module,
    install_libantfly: *std.Build.Step,
    install_capi_header: *std.Build.Step.InstallFile,
    run_capi_smoke: *std.Build.Step.Run,
    run_capi_conformance: *std.Build.Step.Run,
    run_lite_go_tests: *std.Build.Step.Run,
    run_lite_py_tests: *std.Build.Step.Run,
    run_lite_rs_tests: *std.Build.Step.Run,
    run_lite_ts_tests: *std.Build.Step.Run,
    run_lite_go_example: *std.Build.Step.Run,
    run_cabi_packaging_tests: *std.Build.Step.Run,
    run_capi_tests: *std.Build.Step.Run,
};

pub fn addEmbedded(b: *std.Build, options: AddEmbeddedOptions) AddEmbeddedResult {
    const target = options.antfly_imports.platform_target;
    const optimize = options.optimize;
    const strip = options.strip;
    const link_libc = options.antfly_imports.platform_link_libc;
    const httpx_mod = options.antfly_imports.httpx;
    const structlog_mod = options.antfly_imports.structlog;
    const client_openapi_mod = options.antfly_imports.client_openapi;
    const platform_mod = options.antfly_imports.platform;
    const vector_mod = options.antfly_imports.vector;
    const antfly_imports = options.antfly_imports;
    const antfly_mod = options.antfly_mod;
    const embedded_support_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/embedded_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    // The public package and independent products use one native dependency
    // composer. Browser composition remains a separate freestanding profile.
    antfly_imports.configureEmbedded(b, embedded_support_mod, link_libc);

    const embedded_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    embedded_mod.addImport("embedded_support", embedded_support_mod);

    const embedded_db_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/db.zig"),
        .target = target,
        .optimize = optimize,
    });
    embedded_db_mod.addImport("embedded_support", embedded_support_mod);

    const embedded_api_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/api.zig"),
        .target = target,
        .optimize = optimize,
    });
    embedded_api_mod.addImport("embedded_support", embedded_support_mod);
    embedded_api_mod.addImport("embedded_db_surface", embedded_db_mod);
    embedded_mod.addImport("embedded_db_surface", embedded_db_mod);
    embedded_mod.addImport("embedded_api_surface", embedded_api_mod);

    const antfly_embedded_pkg_mod = b.addModule("antfly-embedded", .{
        .root_source_file = b.path("pkg/antfly-embedded/src/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_embedded_pkg_mod.addImport("embedded_surface", embedded_mod);

    const antfly_embedded_db_pkg_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/db.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_embedded_db_pkg_mod.addImport("embedded_db_surface", embedded_db_mod);

    const antfly_embedded_api_pkg_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/api.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_embedded_api_pkg_mod.addImport("embedded_api_surface", embedded_api_mod);

    const antfly_client_pkg_mod = b.addModule("antfly-client", .{
        .root_source_file = b.path("pkg/antfly-client/src/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_client_pkg_mod.addImport("antfly_client_openapi", client_openapi_mod);
    antfly_client_pkg_mod.addImport("httpx", httpx_mod);

    // Static library
    const lib = b.addLibrary(.{
        .linkage = .static,
        .name = "antfly-zig",
        .root_module = antfly_mod,
    });
    _ = lib;

    const capi_root_mod = b.createModule(.{
        .root_source_file = b.path(if (options.server_integration_tests) "pkg/antfly/src/capi_test_root.zig" else "pkg/antfly-embedded/src/public_capi_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    // Server integration tests supply their own root. Independent tests and
    // the installed library own only local public C API sources.
    const test_imports = @import("../antfly/test_support.zig").Imports{ .runtime = antfly_imports, .vopr = options.vopr };
    test_imports.configure(b, capi_root_mod, link_libc);
    if (options.server_integration_tests) {
        const capi_usermgr_storage_mod = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
            .target = target,
            .optimize = optimize,
        });
        capi_usermgr_storage_mod.addImport("antfly_root", capi_root_mod);
        capi_usermgr_storage_mod.addImport("antfly_platform", platform_mod);
        capi_root_mod.addImport("usermgr_storage", capi_usermgr_storage_mod);
    }

    const capi_mod = b.createModule(.{
        .root_source_file = b.path(if (antfly_imports.storage_boundary.shared_core) "pkg/antfly-embedded/src/storage_engine_root.zig" else "pkg/antfly-embedded/src/public_capi_root.zig"),
        .target = target,
        .optimize = optimize,
        .pic = true,
        .sanitize_thread = antfly_imports.sanitize_thread,
    });
    antfly_imports.storage_boundary.configure(capi_mod, false, false);
    capi_mod.addImport("antfly_platform", platform_mod);
    const capi_options = b.addOptions();
    capi_options.addOption(bool, "linked_storage", false);
    capi_mod.addOptions("capi_build_options", capi_options);
    capi_root_mod.addOptions("capi_build_options", capi_options);
    embedded_support_mod.addOptions("capi_build_options", capi_options);
    embedded_support_mod.addImport("antfly_storage_root", embedded_support_mod);
    capi_root_mod.addImport("antfly_storage_root", capi_root_mod);
    capi_mod.addImport("antfly_vector", vector_mod);
    capi_mod.addImport("structlog", structlog_mod);

    // Public C API compilation has its own physical/local source owner. No
    // private storage-provider archive is needed to analyze this object.
    antfly_imports.configureEmbedded(b, capi_mod, link_libc);
    capi_mod.addImport("antfly_storage_root", capi_mod);
    const capi_native_object = b.addObject(.{
        .name = "antfly-embedded-capi",
        .root_module = capi_mod,
        .max_rss = @as(usize, if (target.result.os.tag == .macos) 14 else 7) * 1024 * 1024 * 1024,
    });
    const capi_native_check = b.step("embedded-capi-check", "Compile the public C API with its independent local source owner");
    capi_native_check.dependOn(&capi_native_object.step);
    const capi_boundary = @import("embedded_boundary.zig").add(b, capi_mod);
    b.step("embedded-native-module-boundary-check", "Resolve the native public C API source and module boundary").dependOn(&capi_boundary.step);

    // Public C ABI and native inference have independent compilation owners.
    // The server storage archive keeps its private operations and handle owner;
    // the embedded library never links that server archive.
    const native_inference_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/host/native_exports.zig"),
        .target = target,
        .optimize = optimize,
        .pic = true,
    });
    native_inference_mod.sanitize_thread = antfly_imports.sanitize_thread;
    antfly_imports.configureInference(b, native_inference_mod, link_libc);
    const shared_library = @import("shared_library.zig");
    const inference_compile_rss = shared_library.inferenceCompileMaxRss(target.result.os.tag, antfly_imports.shared_inference_core, antfly_imports.darwin_release_memory, antfly_imports.darwin_cross_release_memory);
    // Both release entry points emit identical inference and storage compiler commands on this profile.
    // Darwin-to-Linux ARM64 Debug peaked at 13.02 GB.
    const native_inference = shared_library.addProviderArchive(
        b,
        native_inference_mod,
        "antfly-inference-core",
        if (b.graph.host.result.os.tag == .macos and target.result.os.tag == .linux and
            target.result.cpu.arch == .aarch64 and optimize == .debug)
            14 * 1024 * 1024 * 1024
        else
            shared_library.nativeInferenceCompileMaxRss(b.graph.host.result, target.result, .{
                .optimize = optimize,
                .inference_optimize = antfly_imports.inference_server.optimize orelse optimize,
                .strip = strip,
                .sanitize_thread = antfly_imports.sanitize_thread,
            }, inference_compile_rss),
    );
    native_inference.link_function_sections = true;
    native_inference.link_data_sections = true;
    const native_enrichment_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/enrichment_compute_root.zig"),
        .target = target,
        .optimize = optimize,
        .pic = true,
        .sanitize_thread = antfly_imports.sanitize_thread,
    });
    antfly_imports.configureEnrichment(b, native_enrichment_mod, link_libc);
    const native_enrichment = @import("shared_library.zig").addProviderArchive(
        b,
        native_enrichment_mod,
        if (options.server_integration_tests) "antfly-runtime-enrichment_compute" else "antfly-embedded-enrichment",
        @as(u64, if (antfly_imports.darwin_release_memory or antfly_imports.darwin_cross_release_memory) 3 else 8) * 1024 * 1024 * 1024,
    );
    // Source-level embedded API consumers can use compiled media without a
    // shared storage engine. Link that owner independently of storage discovery.
    if (antfly_imports.image_native_contract != null or antfly_imports.pdf_native_contract != null)
        embedded_api_mod.linkLibrary(native_enrichment);
    // Contract tests can render shared PDF templates directly from their
    // local C API root. Its consumer must link the compute owner even when
    // no embedded API facade (or installed shared library) is reachable.
    if (antfly_imports.shared_pdf_templates)
        capi_root_mod.linkLibrary(native_enrichment);
    const providers: []const *std.Build.Step.Compile = if (antfly_imports.local_inference)
        &.{ native_inference, native_enrichment }
    else
        &.{native_enrichment};
    const native_storage = if (antfly_imports.storage_boundary.shared_core) blk: {
        capi_mod.addImport("antfly_runtime_tables", b.modules.get("antfly_runtime_tables").?);
        const owner_options = b.addOptions();
        owner_options.addOption(bool, "shared_storage_core", true);
        owner_options.addOption(bool, "storage_engine_owner", true);
        capi_mod.addOptions("storage_engine_options", owner_options);
        const storage_compile_rss = shared_library.storageCompileMaxRss(target.result.os.tag, antfly_imports.darwin_shared_storage_sdk27, antfly_imports.darwin_release_memory, antfly_imports.darwin_cross_release_memory);
        const stage_storage = options.server_integration_tests and antfly_imports.linux_cpu_debug_archives and !strip;
        const archive_rss = if (stage_storage)
            shared_library.linux_engine_archive_rss
        else
            shared_library.nativeStorageCompileMaxRss(b.graph.host.result, target.result, optimize, strip, storage_compile_rss);
        const owner = shared_library.addProviderArchive(b, capi_mod, "antfly-storage-engine", archive_rss);
        owner.link_function_sections = true;
        owner.link_data_sections = true;
        if (stage_storage)
            _ = shared_library.stageArchive(b, owner, "antfly-storage-engine-bitcode", shared_library.linux_storage_bitcode_rss);
        @import("source_owner.zig").registerStorageProvider(owner, b.allocator.dupe(*std.Build.Step.Compile, providers) catch @panic("OOM"));
        break :blk owner;
    } else null;
    // Release metadata belongs to the final product, never to a provider
    // imported by unit tests or another independently compiled archive.
    const libantfly_link_mod = if (native_storage != null) b.createModule(.{
        .target = target,
        .optimize = optimize,
        .pic = true,
        .link_libc = link_libc,
        .sanitize_thread = antfly_imports.sanitize_thread,
    }) else capi_mod;
    libantfly_link_mod.strip = strip;
    // Final native library consumers need release metadata even in the
    // embedded-only composition. Attach it before creating link artifacts
    // and before any consumer can cache this module's dependency graph.
    antfly_imports.build_info.link(libantfly_link_mod);
    addMacosSdkPaths(b, libantfly_link_mod, target);
    const libantfly = @import("shared_library.zig").addWithStorageOwner(b, libantfly_link_mod, providers, native_storage);
    const install_libantfly = libantfly.install;
    // `zig build lite-mp-bench`, then `zig-out/bin/lite-mp-bench --dir DIR`:
    // the multi-writer Lite benchmark, linked against the same storage, inference
    // and enrichment archives as libantfly, so only storage edits recompile.
    if (native_storage) |storage_owner| {
        const bench_mod = b.createModule(.{
            .root_source_file = b.path("pkg/antfly-embedded/src/bench/lite_mp_bench.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        antfly_imports.build_info.link(bench_mod);
        addMacosSdkPaths(b, bench_mod, target);
        bench_mod.linkLibrary(storage_owner);
        if (antfly_imports.local_inference) bench_mod.linkLibrary(native_inference);
        bench_mod.linkLibrary(native_enrichment);
        const bench_exe = b.addExecutable(.{ .name = "lite-mp-bench", .root_module = bench_mod });
        b.step("lite-mp-bench", "Build the multi-writer Lite C API benchmark (zig-out/bin/lite-mp-bench)").dependOn(&b.addInstallArtifact(bench_exe, .{}).step);
    }

    b.addNamedLazyPath("libantfly", libantfly.binary);
    if (native_storage) |owner| {
        const client_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/public_capi_root.zig"), .target = target, .optimize = optimize });
        antfly_imports.configureEmbedded(b, client_mod, link_libc);
        client_mod.addOptions("capi_build_options", capi_options);
        client_mod.addImport("antfly_storage_root", client_mod);
        const probe_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage_owner_linkage_probe.zig"), .target = target, .optimize = optimize });
        probe_mod.addImport("storage_client", @import("shared_library.zig").storageConsumerModule(b, client_mod));
        probe_mod.linkLibrary(owner);
        antfly_imports.build_info.link(probe_mod);
        if (antfly_imports.local_inference) probe_mod.linkLibrary(native_inference);
        probe_mod.linkLibrary(native_enrichment);
        const run = @import("shared_library.zig").addStorageProbe(b, probe_mod, "storage-owner-linkage-probe");
        _ = run.addOutputDirectoryArg("storage-owner-linkage");
        run.has_side_effects = true;
        b.step("storage-owner-linkage-test", "Exercise actual shared storage calls, state ownership and incompatible ABI rejection").dependOn(&run.step);
    }

    b.dependOnFileContents(b.path("pkg/antfly-embedded/libantfly.pc.in"));
    const pc_path = b.root.join(b.allocator, "pkg/antfly-embedded/libantfly.pc.in") catch @panic("OOM");
    const pc_template = pc_path.root_dir.handle.readFileAlloc(b.graph.io, pc_path.sub_path, b.allocator, .limited(16 * 1024)) catch @panic("unable to read libantfly.pc.in");
    const pc_contents = std.mem.replaceOwned(u8, b.allocator, pc_template, "@VERSION@", options.version) catch @panic("OOM");
    const pc_file = b.addWriteFiles().add("libantfly.pc", pc_contents);
    const install_pkg_config = b.addInstallFileWithDir(pc_file, .lib, "pkgconfig/libantfly.pc");
    install_libantfly.dependOn(&install_pkg_config.step);
    b.step("pkgconfig", "Install relocatable libantfly pkg-config metadata").dependOn(&install_pkg_config.step);

    const install_capi_header = b.addInstallFileWithDir(
        b.path("pkg/antfly-embedded/include/antfly.h"),
        .header,
        "antfly.h",
    );

    const public_consumer_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/tests/lake.zig"),
        .target = target,
        .optimize = optimize,
    });
    public_consumer_mod.addImport("antfly-embedded", antfly_embedded_pkg_mod);
    const public_consumer_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = public_consumer_mod });
    b.step("embedded-package-test", "Exercise lake readers and SQL through the public Zig package")
        .dependOn(&b.addRunArtifact(public_consumer_tests).step);
    const package_boundary = @import("embedded_boundary.zig").add(b, antfly_embedded_pkg_mod);
    b.top_level_steps.get("embedded-native-module-boundary-check").?.step.dependOn(&package_boundary.step);

    const install_licenses = @import("../../lib/product_licenses/build.zig").installApache(b, b.path(".."), "libantfly", "share/licenses/libantfly");
    b.getInstallStep().dependOn(install_licenses);
    const capi_step = b.step("capi", "Build the public libantfly C ABI shared library");
    capi_step.dependOn(install_licenses);
    capi_step.dependOn(install_libantfly);
    capi_step.dependOn(&install_capi_header.step);

    const capi_smoke_mod = b.createModule(.{
        .target = target,
        .optimize = optimize,
    });
    capi_smoke_mod.link_libc = true;
    capi_smoke_mod.addIncludePath(b.path("pkg/antfly-embedded/include"));
    capi_smoke_mod.addCSourceFile(.{
        .file = b.path("pkg/antfly-embedded/tests/capi_smoke.c"),
        .flags = if (antfly_imports.local_inference)
            &.{ "-std=c11", "-Wall", "-Wextra", "-Werror" }
        else
            &.{ "-std=c11", "-Wall", "-Wextra", "-Werror", "-DANTFLY_EXPECT_NO_LOCAL_INFERENCE" },
    });
    const capi_smoke = b.addExecutable(.{
        .name = "antfly-c-smoke",
        .root_module = capi_smoke_mod,
    });
    libantfly.link(capi_smoke.root_module);
    const run_capi_smoke = b.addRunArtifact(capi_smoke);
    if (target.result.os.tag == .macos or target.result.ofmt == .elf) b.step("capi-exports-check", "Verify that libantfly exports exactly the public C header functions").dependOn(&libantfly.check.step);
    const capi_smoke_step = b.step("capi-smoke", "Compile and run a C consumer smoke test for libantfly");
    capi_smoke_step.dependOn(&run_capi_smoke.step);
    if (target.result.os.tag == .macos or target.result.ofmt == .elf) capi_smoke_step.dependOn(&libantfly.check.step);
    if (b.top_level_steps.get("capi-linkage-test")) |linkage| capi_smoke_step.dependOn(&linkage.step);

    // Reference runner for the shared conformance cases every binding runs
    // (pkg/antfly-embedded/capi-conformance/README.md). It calls libantfly only
    // through the public header, so a case that fails here is an ABI bug
    // rather than a binding bug.
    const capi_conformance_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/capi/conformance_runner.zig"),
        .target = target,
        .optimize = optimize,
    });
    capi_conformance_mod.link_libc = true;
    const capi_header = Translator.init(b.dependency("translate_c", .{}), .{
        .libc_file = @import("antfly_platform").macosSdkLibCFile(b, target),
        .c_source_file = b.path("pkg/antfly-embedded/include/antfly.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    capi_conformance_mod.addImport("antfly_c", capi_header.mod);
    const capi_conformance = b.addExecutable(.{
        .name = "antfly-capi-conformance",
        .root_module = capi_conformance_mod,
    });
    libantfly.link(capi_conformance.root_module);
    const run_capi_conformance = b.addRunArtifact(capi_conformance);
    run_capi_conformance.addDirectoryArg2(b.path("pkg/antfly-embedded/capi-conformance/cases"), .{ .make_absolute = true });
    _ = run_capi_conformance.addOutputDirectoryArg2("capi-conformance-work", .{ .make_absolute = true });
    const capi_conformance_step = b.step("capi-conformance", "Run the shared libantfly conformance cases against the C ABI");
    capi_conformance_step.dependOn(&run_capi_conformance.step);

    const run_lite_go_tests = b.addSystemCommand(&.{
        "env",
        "GOWORK=off",
        "go",
        "test",
        "-tags",
        "libantfly",
        "-count=1",
        "./...",
    });
    run_lite_go_tests.argv.insert(b.allocator, 2, .{ .decorated_directory = .{ .lazy_path = b.graph.path(.install_lib, "pkgconfig"), .prefix = "PKG_CONFIG_PATH=", .suffix = "", .make_absolute = true } }) catch @panic("OOM");
    run_lite_go_tests.setCwd(b.path("../go/pkg/embedded"));
    run_lite_go_tests.step.dependOn(install_libantfly);
    run_lite_go_tests.step.dependOn(&install_capi_header.step);
    const lite_go_test_step = b.step("lite-go-test", "Run Go Antfly Lite binding tests against libantfly");
    lite_go_test_step.dependOn(&run_lite_go_tests.step);

    // The Python, Rust, and TypeScript bindings skip their native tests
    // when libantfly is absent; ANTFLY_LITE_REQUIRE_LIBRARY turns that into
    // a failure here, and ANTFLY_LIB_DIR points them at this build's copy.
    const run_lite_py_tests = b.addSystemCommand(&.{
        "env",
        "ANTFLY_LITE_REQUIRE_LIBRARY=1",
        "uv",
        "run",
        "--locked",
        "pytest",
        "-q",
    });
    run_lite_py_tests.argv.insert(b.allocator, 2, .{ .decorated_directory = .{ .lazy_path = b.graph.path(.install_lib, ""), .prefix = "ANTFLY_LIB_DIR=", .suffix = "", .make_absolute = true } }) catch @panic("OOM");
    run_lite_py_tests.setCwd(b.path("../py/packages/embedded"));
    run_lite_py_tests.step.dependOn(install_libantfly);
    const lite_py_test_step = b.step("lite-py-test", "Run Python Antfly Lite binding tests against libantfly");
    lite_py_test_step.dependOn(&run_lite_py_tests.step);

    const run_lite_rs_tests = b.addSystemCommand(&.{
        "env",
        "cargo",
        "test",
        "--locked",
        "--manifest-path",
        "../rs/Cargo.toml",
        "--package",
        "antfly-embedded",
        "--features",
        "libantfly",
    });
    run_lite_rs_tests.argv.insert(b.allocator, 1, .{ .decorated_directory = .{ .lazy_path = b.graph.path(.install_lib, ""), .prefix = "ANTFLY_LIB_DIR=", .suffix = "", .make_absolute = true } }) catch @panic("OOM");
    run_lite_rs_tests.setCwd(b.path("."));
    run_lite_rs_tests.step.dependOn(install_libantfly);
    const lite_rs_test_step = b.step("lite-rs-test", "Run Rust Antfly Lite binding tests against libantfly");
    lite_rs_test_step.dependOn(&run_lite_rs_tests.step);

    const run_lite_ts_tests = b.addSystemCommand(&.{
        "env",
        "ANTFLY_LITE_REQUIRE_LIBRARY=1",
        "pnpm",
        "run",
        "test",
    });
    run_lite_ts_tests.argv.insert(b.allocator, 2, .{ .decorated_directory = .{ .lazy_path = b.graph.path(.install_lib, ""), .prefix = "ANTFLY_LIB_DIR=", .suffix = "", .make_absolute = true } }) catch @panic("OOM");
    run_lite_ts_tests.setCwd(b.path("../ts/packages/embedded"));
    run_lite_ts_tests.step.dependOn(install_libantfly);
    const lite_ts_test_step = b.step("lite-ts-test", "Run TypeScript Antfly Lite binding tests against libantfly (needs pnpm install in ts/)");
    lite_ts_test_step.dependOn(&run_lite_ts_tests.step);

    const run_lite_go_example = b.addSystemCommand(&.{
        "env",
        "GOWORK=off",
        "go",
        "run",
        ".",
        "smoke",
        "-reset",
        "-db",
        "../../zig/.zig-cache/antfly-docs-knowledge-base-smoke.aflite",
        "-backup",
        "../../zig/.zig-cache/antfly-docs-knowledge-base-smoke.afb",
    });
    run_lite_go_example.argv.insert(b.allocator, 2, .{ .decorated_directory = .{ .lazy_path = b.graph.path(.install_lib, "pkgconfig"), .prefix = "PKG_CONFIG_PATH=", .suffix = "", .make_absolute = true } }) catch @panic("OOM");
    run_lite_go_example.setCwd(b.path("../examples/antfly-docs-knowledge-base"));
    run_lite_go_example.step.dependOn(install_libantfly);
    run_lite_go_example.step.dependOn(&install_capi_header.step);
    const lite_go_example_step = b.step("lite-go-example", "Run the embedded Go knowledge-base example's model-free smoke check");
    lite_go_example_step.dependOn(&run_lite_go_example.step);

    const run_cabi_packaging_tests = b.addSystemCommand(&.{
        "env",
        "PYTHONPYCACHEPREFIX=/tmp/antfly-pycache",
        "python3",
        "scripts/packaging/test_cabi_packaging.py",
    });
    run_cabi_packaging_tests.setCwd(b.path(".."));
    const capi_package_test_step = b.step("capi-package-test", "Run Antfly C ABI release packaging regression tests");
    capi_package_test_step.dependOn(&run_cabi_packaging_tests.step);

    const capi_model_filters = [_][]const u8{"capi local model "};
    const extractor_contract_filter = "capi Lite models_dir loads a real extractor";
    const capi_default_filters = [_][]const u8{
        "lite write amplification",
        "capi lite standalone snapshots",
        "capi Lite cross-table context sources",
        "issue1015",
        "capi SQL",
        "capi path gate",
        "storage owner runtime status",
        "storage owner cold retirement",
        "native restore progress returns the exact scoped ordered import marker",
        "capi storage owner candidate batches",
        "storage owner remote content source",
        "capi relational expression errors preserve public status semantics",
        "bounded Lite retirement admission is retryable while uncertain publication is not",
        "capi artifact decode and lookup json",
        "capi lite opens exports imports checks and vacuums aflite",
        "capi zero buffer helper wipes bytes before free",
        "capi system write cursor",
        "capi lite exposes hosted and status-only profiles",
        "capi lite open options validate and configure ttl cleanup",
        "capi managed inference connections",
        "capi directory keyring",
        "capi mounted directory import rechecks",
        "streamed embedded archive verifies",
        "embedded archive staging cannot grant a server table ID",
        "capi directory restore coordinates with open handles and publishes atomically",
        "capi directory restore publishes with derived work drained",
        "capi handle ids are safe to use after close and across slot reuse",
        "capi handle registry retires a slot instead of wrapping its generation",
        "capi concurrent calls and closes on one handle never touch freed memory",
        "capi text and dense searches succeed while writes commit",
        "capi search json computes aggregations over named relations",
        "capi execute graph queries honors identity read generation",
        "capi embedded graph catalog and query retain table identities across reopen",
        "capi fact relationships preserve identities and filter before ranking",
        "capi fact path serialization and parsing release partial allocations",
        "capi fact algebraic paths retain provenance and respect frontier limits",
        "capi fact edge cleanup releases the owned array exactly once",
        "capi search rejects stale identity generation before readable lease hook",
        "capi search json returns stamped identity generation",
        "capi Lite binds an unnamed semantic index like the server",
        "packed dense response exposes public ids not doc ordinals",
        "dense response identity generation footer",
        "capi aggregate hits rejects stale identity generation before aggregation materialization",
        "capi lite local-runtime-configured flag reports local_embedded only when the build links inference",
        "capi lite explicit resource budget overrides are reported in status",
        "capi lite inference service survives foreground and maintenance snapshots",
        "capi lite inference producer retry is visible in graph replacement status",
        "capi lite inference failed open drains the configured generation before releasing its service",
        "capi lite defaults embedded generation budgets when no override is given",
        "capi inference options are prefix compatible and reject unknown flags and reserved bits",
        "capi inference calls reject null, closed, and database handles",
        "capi inference lists models and reports route errors",
        "capi inference decide validates requests and preserves error bodies",
        "capi inference chunks text without a model",
        "capi inference legacy generation rejects streaming without a model",
        "capi inference pull rejects invalid requests with a JSON error",
        "capi inference pulls a model with progress",
        "capi inference streaming reports request errors without a model",
        "capi get edges json does not double free a non-empty edge slice",
        "capi native memory",
        "capi native short lived writers",
        "capi native separate writer processes",
        "queued sparse publication releases and resumes admission",
        "capi native maintenance demand survives",
        "capi native first ranked read",
        "capi native marker sweep",
        "capi native unbounded writer admits reusable pool before a large request",
        "capi native allocator proof",
        "capi native recovery agenda",
        "capi native logical generations",
        "capi native close bounds proof work",
        "capi native text queries",
        "capi native replacement wait",
        "capi native full-text index dropped",
        "capi native text merge drain waits",
        "capi native full-text index drop interrupted",
        "capi native full-text index recreated",
        "capi graph replacement retains indexed serving edges",
        "capi native resolver maintenance retries",
        "capi native idle maintenance",
        "capi native idle redo fold",
        "capi native refresh during a lane-pinned write does not mark that generation read-only",
        "SQL overlay native pages retain typed cells",
        extractor_contract_filter,
        "capi Lite promotion resolves ANN",
        "capi Lite promotion retains writer admission",
        "capi inline resolver ownership",
        "capi retired resolver identities",
        "capi query retry errors",
        "field rekey cancellation accepts a cleanup deadline without a copy window",
        "managed SQL parameter and capability errors",
        "embedded SQL work and result limits",
        "capi Cypher authority",
        "capi resolver",
        "resolver import cross",
        "run until idle no-progress error maps to a dedicated stalled ABI code, not internal",
        "DAG violations retain their identity",
        "capi lite merged indexes JSON discovers a standalone asset extractor and chunk enrichment with no owning index",
        "capi lite run until idle drains a standalone chunk enrichment with no owning index",
        "capi lite AddIndexJSON registers a graph config",
        "inline resolver replacement",
        "capi lite AddIndexJSON restores the enrichment catalog when admission rejects the index",
        "batch wire",
    };
    const memory_capi_check = linked_tests.add(b, .{ .name = "memory-capi-check", .root_module = capi_root_mod, .filters = &.{"capi native memory"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("memory-capi-check", "Compile native memory C ABI persistence tests").dependOn(&memory_capi_check.object.step);
    const memory_capi_tests = linked_tests.add(b, .{ .root_module = capi_root_mod, .filters = &.{"capi native memory"}, .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple } });
    b.step("memory-capi-test", "Verify native memory persistence through the public C ABI").dependOn(&capiTestRun(b, memory_capi_tests, &.{"capi native memory"}, false).step);
    const capi_compile_filters = capi_default_filters ++ capi_model_filters;
    const capi_contract_name = @import("../../pkg/antfly/build/test_owner_names.zig").capi_contract;
    var capi_contract_gib: usize = switch (target.result.os.tag) {
        .macos => if (optimize == .debug) 20 else 14,
        else => 7,
    };
    const requested_capi_filters = selectTestFilters(b, &.{});
    if (!options.server_integration_tests and b.graph.host.result.os.tag == .linux and b.graph.host.result.cpu.arch == .aarch64 and
        shared_library.isStrippedArm64LinuxDebug(target.result, optimize, strip))
    {
        // Peak + 10% rounded up for the full contracts (19,463,667,712
        // bytes) and the real extractor contract alone (16,858,439,680).
        if (requested_capi_filters.len == 0) {
            capi_contract_gib = 20;
        } else if (requested_capi_filters.len == 1 and std.mem.eql(u8, requested_capi_filters[0], extractor_contract_filter)) {
            capi_contract_gib = 18;
        }
    }
    const capi_tests = linked_tests.add(b, .{
        .name = capi_contract_name,
        .root_module = capi_root_mod,
        // Keep this consumer's measured native floor separate from its
        // implementation partition; retain authored claims on other profiles.
        .max_rss = @import("../../pkg/antfly/build/runtime_memory.zig").testCompileMaxRss(capi_contract_name, b.graph.host.result, target.result, optimize, capi_contract_gib * 1024 * 1024 * 1024),
        .filters = if (requested_capi_filters.len == 0) &capi_compile_filters else requested_capi_filters,
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    // Share compilation and its memory admission between hermetic API contracts
    // and explicit model qualification. Installed models must not silently
    // change the cost or selection of the ordinary unit gate.
    const run_capi_tests = capiTestRun(b, capi_tests, &capi_default_filters, false);
    if (b.graph.host.result.os.tag == .linux and b.graph.host.result.cpu.arch == .x86_64 and
        target.result.os.tag == .linux and target.result.cpu.arch == .x86_64 and
        target.result.abi == .gnu and optimize == .debug)
    {
        // Main's GNU Debug implementation completed under its existing 7 GiB
        // claim. The 17.14 GB overrun was the separate consumer test object.
        @import("../antfly/test_partitions.zig").setAuthoredMaxRss(b, capi_tests.object, 7 * 1024 * 1024 * 1024);
    }
    run_capi_tests.addArgs(&.{ "--skip-test-filter", "capi local model " });
    // The remote-content boundary fixture shares this C API compilation.
    // Its focused target remains independently selectable; the unit gate runs
    // it once through capi_default_filters.
    b.step("antfly-remote-content-owner-test", "Verify live remote-content policy snapshots across the storage owner boundary")
        .dependOn(&capiTestRun(b, capi_tests, &.{"storage owner remote content source"}, true).step);
    // The on-demand harness steps run the report-only harnesses too, with
    // real barriers so their wall-clock figures mean something. The unit
    // gate runs only the gates, counting barriers without performing them.
    const run_write_amplification = capiTestRun(b, capi_tests, &.{"lite write amplification"}, true);
    run_write_amplification.setEnvironmentVariable("ANTFLY_LITE_WA_REPORTS", "1");
    run_write_amplification.setEnvironmentVariable("ANTFLY_LITE_WA_REAL_SYNC", "1");
    b.step("lite-write-amplification", "Run the Lite write-amplification counting harness and print its JSON report")
        .dependOn(&run_write_amplification.step);
    const run_write_amplification_cpu = capiTestRun(b, capi_tests, &.{"lite write amplification cpu"}, true);
    run_write_amplification_cpu.setEnvironmentVariable("ANTFLY_LITE_WA_REPORTS", "1");
    run_write_amplification_cpu.setEnvironmentVariable("ANTFLY_LITE_WA_REAL_SYNC", "1");
    b.step("lite-write-amplification-cpu", "Run the Lite write-amplification CPU-cost harness (allocations/syscalls/CPU time per write) and print its JSON report")
        .dependOn(&run_write_amplification_cpu.step);
    const run_capi_models = capiTestRun(b, capi_tests, &capi_model_filters, true);
    run_capi_models.addArg("--require-no-skips");
    b.step("capi-local-model-test", "Qualify embedded inference with installed embedding, reranking and generation models")
        .dependOn(&run_capi_models.step);
    if (options.server_integration_tests) {
        const native_index_owner_tests = b.addTest(.{
            .root_module = capi_root_mod,
            .filters = &.{ "storage owner native index", "storage owner Raft index", "storage owner runtime status" },
            .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
        });
        const index_owner_run = addFilteredTestRunArtifact(b, native_index_owner_tests);
        b.step("native-index-owner-capi-test", "Verify private native index controls and Raft owner observations through the C ABI")
            .dependOn(&index_owner_run.step);
        b.step("index-owner-capi-test", "Verify authority-specific index owner contracts through the C ABI")
            .dependOn(&index_owner_run.step);
    }
    const maintenance_activity_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/capi/maintenance_activity.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    }) });
    const run_maintenance_activity = b.addRunArtifact(maintenance_activity_tests);
    run_capi_tests.step.dependOn(&run_maintenance_activity.step);
    b.step("capi-maintenance-activity-test", "Verify manual drains yield admission to detached publishers")
        .dependOn(&run_maintenance_activity.step);
    const cypher_capi_tests = b.addTest(.{
        .root_module = capi_root_mod,
        .filters = &.{ "capi embedded graph", "capi Cypher authority" },
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("capi-cypher-test", "Qualify local graph catalog and retained Cypher queries")
        .dependOn(&addFilteredTestRunArtifact(b, cypher_capi_tests).step);
    const lake_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/lake_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureEmbedded(b, lake_test_mod, link_libc);
    const lake_tests = b.addTest(.{
        .name = "embedded-lake",
        .root_module = lake_test_mod,
        // Compile reader/cursor regressions, not unrelated server fixture tests
        // reachable through shared schema and credential modules.
        .filters = selectTestFilters(b, &.{ "lake SQL", "lake catalog", "Parquet ", "parquet ", "Iceberg ", "iceberg ", "external source inventory", "external lake identities", "external lake pruning", "external lake retirement", "external lake bootstrap", "external lake immutable", "lake host resolver" }),
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    b.step("embedded-lake-test", "Test lake readers and SQL cursors without the server")
        .dependOn(&addFilteredTestRunArtifact(b, lake_tests).step);

    const capi_test_step = b.step("capi-test", "Run C API tests");
    capi_test_step.dependOn(&run_capi_tests.step);
    // Share the exact contract executable while allowing focused API
    // regressions to avoid compiling unrelated resolver replay fixtures.
    b.step("capi-contract-test", "Run hermetic C API contracts without resolver replay suites")
        .dependOn(&run_capi_tests.step);
    // Physical C API regressions can build their existing implementation owner
    // directly. The ordinary gate still audits and runs both partitions.
    @import("../antfly/test_partitions.zig").installLocalArtifact(b, capi_tests.executable, "capi-contract-owner-test-build", "Build physical C API contract tests without consumer discovery", "capi-contract-owner-tests");

    // Resolver and scorer are owned by embedded storage. Run their pure tests
    // in embedded CI as well as the compatibility lib-* test targets.
    const matcher_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = antfly_imports.matcher });
    const run_matcher = b.addRunArtifact(matcher_tests);
    b.step("embedded-matcher-test", "Test the embedded entity matching scorer").dependOn(&run_matcher.step);
    capi_test_step.dependOn(&run_matcher.step);
    const resolver_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = antfly_imports.resolver });
    const run_resolver = b.addRunArtifact(resolver_tests);
    b.step("embedded-resolver-test", "Test the embedded resolver and Unicode helpers").dependOn(&run_resolver.step);
    capi_test_step.dependOn(&run_resolver.step);
    const resolution_test_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/resolver_replay_test_root.zig"),
        .target = target,
        .optimize = optimize,
    });
    antfly_imports.configureEmbedded(b, resolution_test_mod, link_libc);
    const resolution_tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .root_module = resolution_test_mod, .filters = &.{ "resolver curation", "resolver review", "resolver adjudication", "resolver backfill skips", "incremental resolution", "processRecordKeys", "reresolveAll", "embedding (cosine) scoring", "db ttl cleanup defers transaction guarded" } });
    const run_resolution = b.addRunArtifact(resolution_tests);
    b.step("embedded-resolver-replay-test", "Test selective embedded resolver replay").dependOn(&run_resolution.step);
    capi_test_step.dependOn(&run_resolution.step);

    return .{
        .native_storage = native_storage,
        .native_inference = native_inference,
        .native_enrichment = native_enrichment,
        .embedded_mod = embedded_mod,
        .embedded_api_mod = embedded_api_mod,
        .antfly_embedded_pkg_mod = antfly_embedded_pkg_mod,
        .antfly_embedded_db_pkg_mod = antfly_embedded_db_pkg_mod,
        .antfly_embedded_api_pkg_mod = antfly_embedded_api_pkg_mod,
        .antfly_client_pkg_mod = antfly_client_pkg_mod,
        .embedded_db_mod = embedded_db_mod,
        .embedded_support_mod = embedded_support_mod,
        .capi_root_mod = capi_root_mod,
        .capi_mod = capi_root_mod,
        .libantfly_link_mod = libantfly_link_mod,
        .install_libantfly = install_libantfly,
        .install_capi_header = install_capi_header,
        .run_capi_smoke = run_capi_smoke,
        .run_capi_conformance = run_capi_conformance,
        .run_lite_go_tests = run_lite_go_tests,
        .run_lite_py_tests = run_lite_py_tests,
        .run_lite_rs_tests = run_lite_rs_tests,
        .run_lite_ts_tests = run_lite_ts_tests,
        .run_lite_go_example = run_lite_go_example,
        .run_cabi_packaging_tests = run_cabi_packaging_tests,
        .run_capi_tests = run_capi_tests,
    };
}

// C ABI consumers use the same independently emitted test objects and native
// final links as other runtime-owner tests. In particular, large Mach-O Debug
// images must not send C/ObjC provider relocations through Zig's direct linker.
fn capiTestRun(b: *std.Build, artifact: linked_tests.Artifact, filters: []const []const u8, curated: bool) *std.Build.Step.Run {
    const support = @import("../antfly/test_support.zig");
    const run = b.addRunArtifact(artifact.executable);
    support.configureTestRun(run);
    if (curated) for (filters) |filter| run.addArgs(&.{ "--suite-filter", filter });
    support.addRuntimeTestFilters(b, run, support.selectTestFilters(b, filters));
    return run;
}
