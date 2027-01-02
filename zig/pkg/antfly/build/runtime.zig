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

pub const RuntimeArtifactRole = @import("../../../build_support/antfly/runtime_roles.zig").RuntimeArtifactRole;

const shared_library = @import("../../../build_support/embedded/shared_library.zig");
const runtime_memory = @import("runtime_memory.zig");
pub const RuntimeLibraryUnit = runtime_memory.RuntimeLibraryUnit;
const runtimeCompileMaxRss = runtime_memory.runtimeCompileMaxRss;

// Static archives must be presented from consumers to providers. The
// distributed/application unit calls into both the API kernel and inference
// unit, while the remote CLI is an executable-facing leaf. Keep this separate
// from RuntimeLibraryUnit declaration order: declaration order controls build
// graph construction, not the final link's dependency topology.

pub const runtime_library_link_order = [_]RuntimeLibraryUnit{
    .cli,
    .serverless,
    .distributed,
    .api_kernel,
    .storage_kernel,
    .local_query,
    .enrichment_compute,
    .inference,
};

comptime {
    const unit_count = @typeInfo(RuntimeLibraryUnit).@"enum".field_names.len;
    if (runtime_library_link_order.len != unit_count)
        @compileError("runtime_library_link_order must contain every runtime library unit exactly once");
    var seen = @as([unit_count]bool, @splat(false));
    for (runtime_library_link_order) |unit| {
        const index = @backingInt(unit);
        if (seen[index])
            @compileError("runtime_library_link_order contains a duplicate runtime library unit");
        seen[index] = true;
    }
}

pub fn setStripRecursively(module: *std.Build.Module, visited: *std.AutoHashMap(*std.Build.Module, void)) void {
    shared_library.setStripRecursively(module, visited);
}

const addMacosSdkPaths = @import("antfly_platform").addMacosSdkPaths;

pub const AddRuntimeOptions = struct {
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    strip: bool,
    link_libc: bool,
    sanitize_thread: bool,
    cpu_inference: bool = false,
    runtime_artifact_role: ?RuntimeArtifactRole,
    structlog_mod: *std.Build.Module,
    platform_mod: *std.Build.Module,
    hash_mod: *std.Build.Module,
    production_antfly_imports: AntflyRootImports,
    antfly_client_pkg_mod: *std.Build.Module,
    capi_mod: *std.Build.Module,
    native_storage: ?*std.Build.Step.Compile,
    native_enrichment: *std.Build.Step.Compile,
    native_inference: *std.Build.Step.Compile,
};
pub const RuntimeArtifacts = [@typeInfo(RuntimeLibraryUnit).@"enum".field_names.len]?*std.Build.Step.Compile;

/// Focused roles, qualification tests and benchmarks use the same storage
/// dependencies, in consumer-to-provider order for static linking.
pub fn linkStorageRuntime(module: *std.Build.Module, artifacts: RuntimeArtifacts, local_inference: bool) void {
    for ([_]RuntimeLibraryUnit{ .storage_kernel, .local_query, .enrichment_compute, .inference }) |unit| {
        if (unit == .inference and !local_inference) continue;
        module.linkLibrary(artifacts[@backingInt(unit)].?);
    }
}

pub const AddRuntimeResult = struct {
    runtime_bitcode: [@typeInfo(RuntimeLibraryUnit).@"enum".field_names.len]?*std.Build.Step.Compile,
    antfly_main_tests: *std.Build.Step.Compile,
    antfly_main: *std.Build.Step.Compile,
    run_linked_inference_abi_integration: *std.Build.Step.Run,
    runtime_library_artifacts: RuntimeArtifacts,
};

fn sqlCompileModule(b: *std.Build, options: AddRuntimeOptions, kind: enum { owner, client, bench }) *std.Build.Module {
    const imports = options.production_antfly_imports;
    const mod = b.createModule(.{
        .root_source_file = b.path(switch (kind) {
            .owner => "pkg/antfly-embedded/src/sql_compile_root.zig",
            .client => "pkg/antfly-embedded/src/sql_compile_test_root.zig",
            .bench => "pkg/antfly-embedded/src/sql_compile_bench.zig",
        }),
        .target = options.target,
        .optimize = options.optimize,
        .strip = options.strip,
        .pic = true,
        .sanitize_thread = options.sanitize_thread,
    });
    mod.addImport("antfly_sql_grammar", b.modules.get(if (kind == .client) "antfly_sql_linked" else "antfly_sql_grammar").?);
    mod.addImport("sql_parser", imports.sql_parser);
    mod.addImport("antfly_schema_openapi", imports.schema_openapi);
    if (kind == .client) {
        // The existing compiler regression tests also bind and inspect
        // catalog values. These capabilities stay out of the provider.
        imports.configureRuntimeContracts(mod);
        mod.addImport("antfly_decisions", imports.decisions);
        mod.addImport("antfly-json", imports.json);
        mod.addImport("antfly_hash", imports.hash);
        mod.addImport("antfly_regex", imports.regex);
        mod.addImport("antfly_sql_regex", imports.sql_regex);
        mod.addImport("antfly_vector", imports.vector);
        mod.addImport("bloom", imports.bloom);
    } else {
        mod.addImport("cypher", imports.cypher);
        mod.addImport("antfly_runtime_abi", imports.runtime_abi);
        mod.addImport("antfly_public_limits", imports.public_limits);
    }
    if (kind != .owner) mod.addImport("antfly_platform", imports.platform);
    return mod;
}

fn addSqlCompiler(b: *std.Build, options: AddRuntimeOptions) *std.Build.Step.Compile {
    const mod = sqlCompileModule(b, options, .owner);
    const owner = b.addLibrary(.{
        .name = "antfly-sql-compiler",
        .root_module = mod,
        .linkage = .static,
        .use_llvm = shared_library.llvmBackend(options.target.result),
        .max_rss = 2 * 1024 * 1024 * 1024,
    });
    b.step("runtime-unit-sql-compiler", "Compile the schema-independent SQL frontend").dependOn(&owner.step);
    const client = sqlCompileModule(b, options, .client);
    client.linkLibrary(owner);
    const tests = b.addTest(.{
        .root_module = client,
        .use_llvm = owner.use_llvm,
        .filters = &.{ "native SQL client", "sql.compiler." },
    });
    const check = b.step("sql-compiler-owner-test", "Check the linked native SQL frontend");
    b.top_level_steps.get("operation-tests").?.step.dependOn(check);
    check.dependOn(&b.addRunArtifact(tests).step);
    check.dependOn(&@import("../../../build_support/embedded/embedded_boundary.zig").add(b, mod.import_table.get("antfly_sql_grammar").?).step);
    const bench = sqlCompileModule(b, options, .bench);
    bench.linkLibrary(owner);
    bench.link_libc = true;
    @import("operation_bench.zig").add(b, bench, "sql-compiler-bench", "paired SQL frontend");
    return owner;
}

pub fn addRuntime(b: *std.Build, options: AddRuntimeOptions) AddRuntimeResult {
    const target = options.target;
    const optimize = options.optimize;
    const strip = options.strip;
    const link_libc = options.link_libc;
    const sanitize_thread = options.sanitize_thread;
    const runtime_artifact_role = options.runtime_artifact_role;
    const structlog_mod = options.structlog_mod;
    const platform_mod = options.platform_mod;
    const hash_mod = options.hash_mod;
    const production_antfly_imports = options.production_antfly_imports;
    const sql_compiler = addSqlCompiler(b, options);
    const share_sql = shared_library.sharedSqlCompiler(target.result.os.tag, target.result.cpu.arch, optimize);
    if (b.modules.get("operation_sql_probe")) |probe| {
        const config = b.addOptions();
        config.addOption(bool, "shared", share_sql);
        probe.addOptions("selection", config);
        b.modules.get("operation_sql_lite").?.linkLibrary(sql_compiler);
        b.modules.get("operation_sql_requests").?.linkLibrary(sql_compiler);
    }
    const antfly_client_pkg_mod = options.antfly_client_pkg_mod;
    const capi_mod = options.capi_mod;
    const local_inference = production_antfly_imports.local_inference;
    const stage_remote = b.option(bool, "stage-remote-debug", "Split stripped remote Debug API and storage compilation at LLVM bitcode") orelse false;
    if (stage_remote and production_antfly_imports.stripped_remote != .darwin_debug and production_antfly_imports.stripped_remote != .linux_debug)
        std.process.fatal("-Dstage-remote-debug requires the native stripped remote Debug profile", .{});
    const main_module_options: std.Build.Module.CreateOptions = .{
        .root_source_file = b.path("pkg/antfly/src/main.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
        .imports = &.{
            .{ .name = "antfly_build_capabilities", .module = production_antfly_imports.build_capabilities },
            .{ .name = "antfly-client", .module = antfly_client_pkg_mod },
            .{ .name = "structlog", .module = structlog_mod },
            .{ .name = "antfly_platform", .module = platform_mod },
            .{ .name = "antfly_hash", .module = hash_mod },
            .{ .name = "build_info", .module = production_antfly_imports.build_info.module },
        },
    };
    const antfly_main_mod = b.createModule(main_module_options);
    // Tests share imports, not the product's final-link inputs and archives.
    const antfly_main_tests = b.addTest(.{
        .root_module = b.createModule(main_module_options),
        .test_runner = .{
            .path = b.path("pkg/antfly-embedded/src/test_runner.zig"),
            .mode = .simple,
        },
    });
    addMacosSdkPaths(b, antfly_main_tests.root_module, target);
    production_antfly_imports.build_info.link(antfly_main_mod);
    addMacosSdkPaths(b, antfly_main_mod, target);

    const antfly_main = b.addExecutable(.{
        .name = "antfly",
        .root_module = antfly_main_mod,
        .use_llvm = shared_library.llvmBackend(target.result),
    });

    var runtime_bitcode: [@typeInfo(RuntimeLibraryUnit).@"enum".field_names.len]?*std.Build.Step.Compile = @splat(null);
    var runtime_library_artifacts: RuntimeArtifacts = @splat(null);
    // Experiment on the cold command entry module without changing the
    // optimization of shared storage/search/inference dependencies or tests.
    const cli_optimize = b.option(std.lang.Optimize, "cli-optimize", "Optimization of the CLI runtime entry module (defaults to product mode)") orelse optimize;
    // Zig records every literal import, even in unused declarations. Keep
    // the observer and direct imports on the same Raft type definitions.
    const raft_contracts = b.createModule(.{
        .root_source_file = b.path("lib/raft/src/contracts.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "replication_checkpoint", .module = production_antfly_imports.replication_checkpoint }},
    });
    const read_observer = b.createModule(.{
        .root_source_file = b.path("lib/raft/src/read_state_observer.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "raft_engine", .module = raft_contracts }},
    });
    inline for (std.meta.tags(RuntimeLibraryUnit)) |unit| {
        // The server executable and focused server artifacts reuse their owning
        // runtime units. Public embedded products have independent owners.
        const role_mod = b.createModule(.{
            .root_source_file = if (production_antfly_imports.shared_lake_execution and (unit == .api_kernel or unit == .distributed)) b.path(b.fmt("pkg/antfly/src/runtime_{s}_native_lake_root.zig", .{@tagName(unit)})) else b.path(b.fmt("pkg/antfly/src/runtime_{s}_root.zig", .{@tagName(unit)})),
            .target = target,
            .optimize = if (unit == .cli) cli_optimize else optimize,
            .sanitize_thread = sanitize_thread,
            .pic = if (unit == .storage_kernel or unit == .local_query or unit == .enrichment_compute) true else null,
        });
        if (unit == .distributed or unit == .serverless or unit == .api_kernel or unit == .storage_kernel) role_mod.addImport("antfly_runtime_tables", b.modules.get("antfly_runtime_tables").?);
        // The storage kernel provides audio kernels for the other server archives.
        if (unit == .storage_kernel) role_mod.addImport("inference_audio", production_antfly_imports.inference_audio);
        var role_imports = production_antfly_imports;
        role_imports.linked_sql = switch (unit) {
            .distributed, .api_kernel, .storage_kernel => share_sql,
            .serverless => target.result.os.tag == .macos or target.result.os.tag == .linux,
            else => false,
        };
        // Serverless imports SQL result types but never parses text. Keep
        // the grammar out of its cache key without building an unused archive.
        if (role_imports.linked_sql and unit != .serverless) role_mod.linkLibrary(sql_compiler);
        if (unit == .api_kernel or unit == .storage_kernel) {
            role_imports.raft_engine = raft_contracts;
            role_imports.read_state_observer = read_observer;
        }
        role_imports.boundary_profile = switch (unit) {
            .cli, .inference => .common,
            .distributed, .api_kernel, .serverless => .owner,
            .enrichment_compute => .enrichment,
            .storage_kernel => .all,
            .local_query => .common,
        };
        if (unit == .distributed or unit == .storage_kernel) role_mod.addImport("quepaxa", role_imports.quepaxa);
        switch (unit) {
            .cli => role_imports.configureCli(role_mod, link_libc),
            .inference => role_imports.configureInference(b, role_mod, link_libc),
            .distributed, .storage_kernel => role_imports.configureStorage(b, role_mod, link_libc),
            .local_query => {
                role_mod.addImport("local_query_abi", role_imports.storage_boundary.query);
                role_mod.addImport("kernel_error_identity", role_imports.storage_boundary.identity);
                @import("../../../build_support/embedded/source_owner.zig").registerStorageIndependent(role_mod);
                role_mod.link_libc = true;
            },
            .enrichment_compute => role_imports.configureEnrichment(b, role_mod, link_libc),
            .api_kernel => role_imports.configureApi(role_mod, link_libc),
            .serverless => role_imports.configureServerless(b, role_mod, link_libc),
        }
        if (unit == .local_query) {
            const tests = b.addTest(.{ .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }, .name = "local-query-dispatch-tests", .root_module = role_mod, .filters = &.{"opaque query dispatcher"} });
            const run = b.addRunArtifact(tests);
            run.has_side_effects = true;
            b.step("local-query-dispatch-test", "Verify opaque query capabilities without storage layouts").dependOn(&run.step);
        }
        // Compute owns document/media processing, not a physical storage handle.
        // Storage and complete local query operations declare physical DB inputs.
        if (unit != .local_query) role_imports.storage_boundary.configureProfile(role_mod, unit != .storage_kernel, true, role_imports.boundary_profile);
        if (unit == .inference) {
            const native_exports = b.createModule(.{
                .root_source_file = b.path("pkg/inference/src/host/native_exports.zig"),
                .target = target,
                .optimize = optimize,
            });
            production_antfly_imports.configureInference(b, native_exports, link_libc);
            role_mod.addImport("antfly_inference_native_exports", native_exports);
        }
        if (unit == .storage_kernel) {
            const capi_options = b.addOptions();
            capi_options.addOption(bool, "linked_storage", true);
            role_mod.addOptions("capi_build_options", capi_options);
        }
        addMacosSdkPaths(b, role_mod, target);
        if (unit == .cli or unit == .distributed or unit == .storage_kernel) role_mod.addImport("antfly-client", antfly_client_pkg_mod);
        if (unit == .storage_kernel) role_mod.addImport("antfly_storage_root", role_mod);
        if (unit != .cli and unit != .inference and unit != .enrichment_compute and unit != .local_query) {
            const role_usermgr_storage_mod = b.createModule(.{
                .root_source_file = b.path("pkg/antfly/src/usermgr/storage_imports.zig"),
                .target = target,
                .optimize = optimize,
            });
            role_usermgr_storage_mod.addImport("antfly_root", role_mod);
            role_usermgr_storage_mod.addImport("antfly_platform", platform_mod);
            role_mod.addImport("usermgr_storage", role_usermgr_storage_mod);
        }

        // Both products consume the same three coarse compute exports. The
        // Apache owner is already PIC and storage-free, and receives the
        // same sanitizer setting as the server.
        const memory_profile: runtime_memory.CompileMemoryProfile = .{
            .host = b.graph.host.result,
            .target = target.result,
            .optimize = if (unit == .cli) cli_optimize else optimize,
            .strip = strip,
            .cpu_inference = options.cpu_inference,
            .sanitize_thread = sanitize_thread,
            .linux_cpu_debug_archives = production_antfly_imports.linux_cpu_debug_archives,
            .macos_metal_blas_release = production_antfly_imports.darwin_release_memory,
            .macos_shared_storage_sdk27 = production_antfly_imports.darwin_shared_storage_sdk27,
            .linux_macos_sdk26_release = production_antfly_imports.darwin_cross_release_memory,
        };
        const compile_max_rss = if (unit == .inference and production_antfly_imports.shared_inference_core)
            4 * 1024 * 1024 * 1024
        else
            runtimeCompileMaxRss(unit, memory_profile);
        const role_artifact = if (unit == .enrichment_compute) blk: {
            // Reuse the implementation without replacing the runtime's
            // measured profile reservation with the embedded default.
            options.native_enrichment.step.max_rss = compile_max_rss;
            break :blk options.native_enrichment;
        } else b.addLibrary(.{
            .name = if (unit == .storage_kernel)
                "antfly-storage-kernel"
            else
                b.fmt("antfly-runtime-{s}", .{@tagName(unit)}),
            .root_module = role_mod,
            .linkage = .static,
            .use_llvm = shared_library.llvmBackend(target.result),
            .max_rss = compile_max_rss,
        });
        // Final images select their inference provider. Source-level owner
        // fixtures compile it locally; production images link the archive.
        // Keep that choice off this shared adapter's transitive link graph.
        const runtime_unit_step = b.step(
            b.fmt("runtime-unit-{s}", .{@tagName(unit)}),
            b.fmt("Build only the {s} runtime library unit", .{@tagName(unit)}),
        );
        runtime_unit_step.dependOn(&role_artifact.step);
        if (unit == .storage_kernel and options.native_storage != null)
            b.step("runtime-unit-storage-adapter", "Compile only the server storage adapter without waiting for shared engine emission").dependOn(&role_artifact.step);
        if (unit == .storage_kernel) {
            if (options.native_storage) |owner| runtime_unit_step.dependOn(&owner.step);
        }
        runtime_library_artifacts[@backingInt(unit)] = role_artifact;
        if (unit == .storage_kernel) {
            // The executable and C ABI libraries share this one optimized
            // PIC object. Give the final links enough section granularity
            // to retain only the C ABI roots in the shared libraries while
            // the executable retains the runtime entry points as well.
            role_artifact.link_function_sections = true;
            role_artifact.link_data_sections = true;
        }
        // The stripped AArch64 Debug API exceeds the branch range of a
        // single ELF text section on both glibc and musl. The linker can
        // insert range-extension thunks between function sections.
        if (unit == .api_kernel and strip and optimize == .debug and
            target.result.cpu.arch == .aarch64 and target.result.os.tag == .linux)
            role_artifact.link_function_sections = true;
        if (stage_remote and (unit == .api_kernel or unit == .storage_kernel)) {
            // Release Zig's frontend before LLVM emits the two largest adapters.
            // Keep both steps inside the existing owner and link contract.
            const name = b.fmt("{s}-bc", .{role_artifact.name});
            runtime_bitcode[@backingInt(unit)] = shared_library.stageArchive(b, role_artifact, name, compile_max_rss);
            role_artifact.root_module.strip = true;
        } else if (unit == .api_kernel and runtime_memory.separateApiCodegen(memory_profile)) {
            runtime_bitcode[@backingInt(unit)] = shared_library.stageArchive(b, role_artifact, "antfly-api-bitcode", runtime_memory.api_bitcode_max_rss);
        } else if (unit == .storage_kernel and production_antfly_imports.linux_cpu_debug_archives and !strip) {
            runtime_bitcode[@backingInt(unit)] = shared_library.stageArchive(b, role_artifact, "antfly-storage-kernel-bitcode", shared_library.linux_storage_bitcode_rss);
        }
        // Zig's build runner uses these claims to run as many LLVM codegen
        // steps concurrently as fit in available RAM. The server storage
        // archive owns private operations used by the executable.
        if (strip) {
            var visited = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
            defer visited.deinit();
            setStripRecursively(role_mod, &visited);
        }
    }

    // Install the exact production owners for emitted-code attribution. This
    // reuses their compiler steps; it does not create a second build profile.
    const archive_step = b.step("runtime-archives", "Install all production runtime and physical owner archives for attribution");
    const operation_archives = &b.top_level_steps.get("operation-archives").?.step;
    archive_step.dependOn(operation_archives);
    if (share_sql)
        operation_archives.dependOn(&b.addInstallArtifact(sql_compiler, .{}).step);
    for (runtime_library_link_order) |unit| {
        if (!local_inference and unit == .inference) continue;
        const owner = runtime_library_artifacts[@backingInt(unit)].?;
        const install = &b.addInstallArtifact(owner, .{}).step;
        switch (unit) {
            .api_kernel, .distributed, .storage_kernel, .serverless => operation_archives.dependOn(install),
            else => archive_step.dependOn(install),
        }
    }
    if (options.native_storage) |owner| {
        archive_step.dependOn(&b.addInstallArtifact(owner, .{}).step);
        b.step("runtime-unit-storage-engine", "Compile only the shared physical storage engine").dependOn(&owner.step);
    }
    if (local_inference) archive_step.dependOn(&b.addInstallArtifact(options.native_inference, .{}).step);
    b.step("runtime-unit-inference-core", "Compile only the shared physical inference engine").dependOn(&options.native_inference.step);

    const query_archives = b.step("query-owner-archives", "Install the independently compiled storage adapter and complete query owner archives");
    inline for (.{ .storage_kernel, .local_query }) |unit| {
        query_archives.dependOn(&b.addInstallArtifact(runtime_library_artifacts[@backingInt(@as(RuntimeLibraryUnit, unit))].?, .{}).step);
    }

    if (options.native_storage) |owner| {
        // Exercise the server's production build/source options against the
        // independently compiled Apache owner, not just the embedded profile.
        const client = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/public_capi_root.zig"), .target = target, .optimize = optimize });
        production_antfly_imports.configureStorage(b, client, link_libc);
        production_antfly_imports.storage_boundary.configureProfile(client, false, true, .all);
        const capi_options = b.addOptions();
        capi_options.addOption(bool, "linked_storage", true);
        client.addOptions("capi_build_options", capi_options);
        client.addImport("antfly_storage_root", client);
        const probe_mod = b.createModule(.{ .root_source_file = b.path("pkg/antfly-embedded/src/storage_owner_linkage_probe.zig"), .target = target, .optimize = optimize });
        probe_mod.addImport("storage_client", shared_library.storageConsumerModule(b, client));
        probe_mod.linkLibrary(owner);
        production_antfly_imports.build_info.link(probe_mod);
        if (local_inference) probe_mod.linkLibrary(options.native_inference);
        probe_mod.linkLibrary(options.native_enrichment);
        const run = shared_library.addStorageProbe(b, probe_mod, "storage-server-owner-linkage-probe");
        _ = run.addOutputDirectoryArg("storage-server-owner-linkage");
        run.has_side_effects = true;
        b.top_level_steps.get("storage-owner-linkage-test").?.step.dependOn(&run.step);
    }

    // Exercise the real production archive boundary for encoded-image reads.
    // The probe resolves only the exported C function table, so it cannot
    // accidentally pass by importing pkg/inference/src/host/host.zig into the test root.
    const linked_inference_abi_integration_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/inference_abi_integration.zig"),
        .target = target,
        .optimize = optimize,
    });
    linked_inference_abi_integration_mod.addImport("antfly_inference_bridge", production_antfly_imports.inference_bridge);
    linked_inference_abi_integration_mod.addImport("antfly_runtime_abi", production_antfly_imports.runtime_abi);
    // This executable loads the production archive, including version consumers.
    production_antfly_imports.build_info.link(linked_inference_abi_integration_mod);
    linked_inference_abi_integration_mod.link_libc = link_libc;
    addMacosSdkPaths(b, linked_inference_abi_integration_mod, target);
    const linked_inference_abi_integration = b.addExecutable(.{
        .name = "linked-inference-abi-integration",
        .root_module = linked_inference_abi_integration_mod,
        .use_llvm = shared_library.llvmBackend(target.result),
    });
    linked_inference_abi_integration.root_module.linkLibrary(
        runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.inference)].?,
    );
    if (production_antfly_imports.shared_inference_core) linked_inference_abi_integration_mod.linkLibrary(options.native_inference);
    // Retained document operations execute in the separately compiled media
    // owner. Keep the dependency at final composition so its edits leave the
    // inference compiler output reusable.
    if (production_antfly_imports.pdf_native_contract != null)
        linked_inference_abi_integration_mod.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.enrichment_compute)].?);
    const run_linked_inference_abi_integration = b.addRunArtifact(linked_inference_abi_integration);

    for (runtime_library_link_order) |unit| {
        if (!local_inference and unit == .inference) continue;
        antfly_main.root_module.linkLibrary(runtime_library_artifacts[@backingInt(unit)].?);
    }
    // ELF's archive extraction must see the adapter's undefined calls before
    // the shared physical owner. Mach-O also permits this dependency order.
    if (options.native_storage) |owner| antfly_main.root_module.linkLibrary(owner);

    const additional_role = if (runtime_artifact_role == .inference) null else runtime_artifact_role;
    for ([_]?RuntimeArtifactRole{ .inference, additional_role }) |maybe_role| {
        const role = maybe_role orelse continue;
        if (!local_inference and role == .inference) continue;
        const role_options = b.addOptions();
        role_options.addOption(RuntimeArtifactRole, "role", role);

        const role_mod = b.createModule(.{
            .root_source_file = b.path("pkg/antfly/src/runtime_artifact_main.zig"),
            .target = target,
            .optimize = optimize,
            .sanitize_thread = sanitize_thread,
        });
        role_mod.addImport("structlog", structlog_mod);
        role_mod.addImport("antfly_platform", platform_mod);
        role_mod.link_libc = link_libc;
        addMacosSdkPaths(b, role_mod, target);
        role_mod.addOptions("runtime_artifact_options", role_options);
        role_mod.addImport("antfly_build_capabilities", production_antfly_imports.build_capabilities);
        production_antfly_imports.build_info.link(role_mod);

        const role_name = @tagName(role);
        const role_exe = b.addExecutable(.{
            .name = b.fmt("antfly-{s}", .{role_name}),
            .root_module = role_mod,
            .use_llvm = shared_library.llvmBackend(target.result),
        });
        role_exe.link_gc_sections = true;
        switch (role) {
            .cli => {
                role_exe.root_module.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.cli)].?);
                role_exe.root_module.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.distributed)].?);
            },
            .data, .metadata, .standalone => {
                role_exe.root_module.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.distributed)].?);
                role_exe.root_module.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.api_kernel)].?);
            },
            .inference => {
                role_exe.root_module.linkLibrary(runtime_library_artifacts[@backingInt(RuntimeLibraryUnit.inference)].?);
                if (production_antfly_imports.shared_inference_core) role_exe.root_module.linkLibrary(options.native_inference);
            },
        }
        if (role != .inference) linkStorageRuntime(role_mod, runtime_library_artifacts, local_inference);
        if (strip) {
            var visited = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
            defer visited.deinit();
            setStripRecursively(role_mod, &visited);
        }
        const install_role = b.addInstallArtifact(role_exe, .{});
        if (role == .inference) {
            b.step("inference-artifact", "Build and install the inference-only Antfly executable").dependOn(&install_role.step);
        }
        if (runtime_artifact_role == role) {
            b.step("runtime-artifact", "Build and install one focused server runtime artifact").dependOn(&install_role.step);
        }
    }
    if (strip) {
        var visited = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
        defer visited.deinit();
        setStripRecursively(antfly_main_mod, &visited);
        setStripRecursively(capi_mod, &visited);
    }
    return .{
        .antfly_main_tests = antfly_main_tests,
        .antfly_main = antfly_main,
        .run_linked_inference_abi_integration = run_linked_inference_abi_integration,
        .runtime_library_artifacts = runtime_library_artifacts,
        .runtime_bitcode = runtime_bitcode,
    };
}
