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
const workflows_wasm = @import("build/wasm.zig");
const workflows_tests = @import("build/tests.zig");
const workflows_checks = @import("build/checks.zig");
const workflows_benches = @import("build/benches.zig");
const builtin = @import("builtin");
const build_test_filters = @import("build/test_filters.zig");
const runtime_build = @import("build/runtime.zig");
const finetune_common = @import("build/finetune/common.zig");
const finetune_tests = @import("build/finetune/tests.zig");
const finetune_tools = @import("build/finetune/tools.zig");
const finetune_workflows = @import("build/finetune/workflows.zig");

fn resolveSharedLibRoot(b: *std.Build) []const u8 {
    return b.option(
        []const u8,
        "shared-lib-root",
        "Path to the shared Zig library tree used by Antfly inference (defaults to ../..)",
    ) orelse "../..";
}

fn selectTestFilters(b: *std.Build, default_filters: []const []const u8) []const []const u8 {
    return build_test_filters.select(
        b.allocator,
        buildArguments(b) orelse &.{},
        default_filters,
    );
}

fn tileModule(b: *std.Build, source: std.Build.LazyPath, target: std.Build.ResolvedTarget, optimize: std.builtin.Optimize) *std.Build.Module {
    return b.createModule(.{ .root_source_file = source, .target = target, .optimize = optimize });
}

fn targetRunsOnBuildHost(b: *std.Build, target: std.Build.ResolvedTarget) bool {
    const host = b.graph.host.result;
    return target.result.os.tag == host.os.tag and
        target.result.cpu.arch == host.cpu.arch and
        target.result.abi == host.abi;
}

fn addMacosSdkPaths(b: *std.Build, module: *std.Build.Module, target: std.Build.ResolvedTarget) void {
    @import("antfly_platform").addMacosSdkPaths(b, module, target);
}

fn addRootedLibraryPaths(b: *std.Build, module: *std.Build.Module, root: []const u8) void {
    module.addIncludePath(b.graph.cwdRelativePath(b.fmt("{s}/include", .{root})));
    module.addLibraryPath(b.graph.cwdRelativePath(b.fmt("{s}/lib", .{root})));
    module.addRPath(b.graph.cwdRelativePath(b.fmt("{s}/lib", .{root})));
}

fn configureSystemBlas(
    b: *std.Build,
    module: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    blas_root: ?[]const u8,
) void {
    if (target.result.os.tag == .macos) {
        addMacosSdkPaths(b, module, target);
        module.linkFramework("Accelerate", .{});
        return;
    }
    if (blas_root) |root| {
        addRootedLibraryPaths(b, module, root);
    }
    module.linkSystemLibrary("openblas", .{});
}

/// Link the Metal framework and compile the standalone Metal kernels.
fn configureMetal(
    b: *std.Build,
    module: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    enable_metal: bool,
) void {
    if (!enable_metal or target.result.os.tag != .macos) return;

    addMacosSdkPaths(b, module, target);
    module.linkFramework("Foundation", .{});
    module.linkFramework("Metal", .{});
    module.linkFramework("MetalPerformanceShaders", .{});
    module.addCSourceFile(.{ .file = b.path("src/backends/metal_kernels.m"), .flags = &.{"-fobjc-arc"} });
    module.linkFramework("MetalPerformanceShadersGraph", .{});
    module.link_libcpp = true;
    module.addCSourceFile(.{ .file = b.path("src/ops/metal/bf16_mps.mm"), .flags = &.{ "-fobjc-arc", "-std=c++17" } });
}

fn configureNativeTool(
    b: *std.Build,
    artifact: *std.Build.Step.Compile,
    target: std.Build.ResolvedTarget,
    enable_system_blas: bool,
    blas_root: ?[]const u8,
    enable_metal: bool,
) void {
    if (enable_system_blas) {
        configureSystemBlas(b, artifact.root_module, target, blas_root);
    }
    configureMetal(b, artifact.root_module, target, enable_metal);
    artifact.root_module.link_libc = true;
}

pub fn build(b: *std.Build) void {
    const support = b.lazyImport(@This(), "cache_records") orelse return;
    defer support.cache_records.add(b);
    const product_licenses = b.lazyImport(@This(), "product_licenses") orelse return;
    b.getInstallStep().dependOn(product_licenses.installApache(b, b.path("../../.."), "antfly-inference", "share/licenses/antfly-inference"));
    defer @import("antfly_platform").finalizeMacosSdk(b);
    // On Linux, an implicit native target can cause Zig 0.16.0 to discover and
    // link against the host distro's crt startup objects. Newer glibc/binutils
    // builds may include .sframe sections with relocation types that Zig's
    // linker cannot yet handle. Defaulting Linux builds to an explicit GNU
    // target keeps user-supplied -Dtarget overrides intact while making the
    // no-argument path use Zig's bundled libc startup objects.
    const default_target: std.Target.Query = if (builtin.os.tag == .linux)
        .{ .cpu_arch = builtin.cpu.arch, .os_tag = .linux, .abi = .gnu }
    else
        .{};
    const target = b.standardTargetOptions(.{ .default_target = default_target });
    const optimize = b.standardOptimizeOption(.{});
    const strip_policy = @import("antfly_platform").strip_policy;
    const strip_override = strip_policy.option(b);
    const strip = strip_policy.resolve(optimize, strip_override);
    defer strip_policy.apply(b, strip);
    const shared_lib_root = resolveSharedLibRoot(b);

    // Backend options
    const enable_wasm = b.option(bool, "wasm", "Build WASM+SIMD module for browser inference") orelse false;
    const allow_downloads = b.option(bool, "allow-downloads", "Advertise support for model acquisition") orelse true;
    const enable_webgpu = b.option(bool, "webgpu", "Enable WebGPU acceleration for WASM builds") orelse false;
    const link_libc = b.option(bool, "link-libc", "Link Antfly inference targets against libc") orelse !enable_wasm;
    const wasm_memory_model = b.option([]const u8, "wasm-memory-model", "WASM linear memory model for browser inference: wasm32 or wasm64") orelse "wasm32";
    if (!std.mem.eql(u8, wasm_memory_model, "wasm32") and !std.mem.eql(u8, wasm_memory_model, "wasm64")) {
        @panic("invalid -Dwasm-memory-model (expected wasm32 or wasm64)");
    }
    const enable_metal = if (enable_wasm or !link_libc) false else (b.option(bool, "metal", "Enable Apple Metal kernels (macOS only)") orelse (target.result.os.tag == .macos));
    const enable_cuda = if (enable_wasm or !link_libc) false else (b.option(bool, "cuda", "Enable CUDA backend through the NVIDIA Driver API") orelse false);
    const cuda_artifacts = b.option([]const u8, "cuda-artifacts", "CUDA artifact bundle: fatbin SASS+PTX, portable PTX, or sm89 cubin") orelse "fatbin";
    if (!std.mem.eql(u8, cuda_artifacts, "portable") and !std.mem.eql(u8, cuda_artifacts, "fatbin") and !std.mem.eql(u8, cuda_artifacts, "sm89")) {
        @panic("invalid -Dcuda-artifacts (expected portable, fatbin, or sm89)");
    }
    const cuda_libraries = b.option([]const u8, "cuda-libs", "CUDA library acceleration policy: auto, off, or required") orelse "auto";
    if (!std.mem.eql(u8, cuda_libraries, "auto") and !std.mem.eql(u8, cuda_libraries, "off") and !std.mem.eql(u8, cuda_libraries, "required")) {
        @panic("invalid -Dcuda-libs (expected auto, off, or required)");
    }
    const enable_pjrt = if (enable_wasm or !link_libc) false else (b.option(bool, "pjrt", "Enable PJRT backend (TPU/CPU via dlopen)") orelse false);
    const blas_root_opt = b.option([]const u8, "blas-root", "Path to system BLAS root with include/ and lib/ for non-macOS native acceleration");
    const skip_openapi = b.option(bool, "skip-openapi", "Skip OpenAPI codegen for core-only builds that do not import inference_api") orelse false;
    const enable_native = !enable_wasm;
    // The native CPU backend is always available on native builds. System BLAS
    // remains an optional acceleration layer for hot kernels.
    const blas = @import("build/blas.zig").configure(b, !enable_wasm and link_libc, target.result.os.tag == .macos, blas_root_opt != null);
    const enable_system_blas = blas.system;
    const blas_root = if (enable_wasm or !enable_system_blas or target.result.os.tag == .macos)
        null
    else
        blas_root_opt;
    const antfly_version = b.option([]const u8, "antfly-version", "Antfly version string") orelse "dev";
    const enable_native_quant_dispatch_stats = b.option(bool, "enable-native-quant-dispatch-stats", "Enable native quant dispatch counters for benchmark diagnostics") orelse false;
    const configured_platform_mod = b.dependency("antfly_platform", .{
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    }).module("antfly_platform");
    const configured_prometheus_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ shared_lib_root, "lib/prometheus/src/root.zig" })),
        .target = target,
        .optimize = optimize,
    });
    const configured_structlog_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ shared_lib_root, "lib/structlog/src/root.zig" })),
        .target = target,
        .optimize = optimize,
    });

    const tokenizer_build = b.lazyImport(@This(), "tokenizer_build") orelse return;
    const build_info_build = b.lazyImport(@This(), "build_info") orelse return;
    const tokenizer_protobuf = b.dependency("protobuf", .{ .target = target, .optimize = optimize });
    const tokenizer_proto_source = tokenizer_build.generateSentencePieceProto(b, tokenizer_protobuf.artifact("protoc-zig"), b.path(b.pathJoin(&.{ shared_lib_root, "lib/tokenizer" })));
    const tokenizer_proto = tokenizer_build.createSentencePieceProtoModule(b, tokenizer_proto_source, tokenizer_protobuf.module("protobuf"));
    const tokenizer = tokenizer_build.create(b, .{
        .platform = configured_platform_mod,
        .root = b.path(b.pathJoin(&.{ shared_lib_root, "lib/tokenizer" })),
        .target = target,
        .optimize = optimize,
        .protobuf = tokenizer_protobuf.module("protobuf"),
        .sentencepiece_proto = tokenizer_proto,
    });
    const build_info = build_info_build.create(b, .{
        .root = b.path(b.pathJoin(&.{ shared_lib_root, "lib/build_info" })),
        .target = target,
        .optimize = optimize,
        .version = antfly_version,
    });

    const openapi_build = b.lazyImport(@This(), "openapi") orelse return;
    const inference_api_source = runtime_build.addInferenceApiOverride(b, openapi_build, b.path(b.pathJoin(&.{ shared_lib_root, "../scripts" })), null);
    const runtime_config: runtime_build.Config = .{
        .shared = .{
            .build_info_mod = build_info.module,
            .build_info_object = build_info.object,
            .tokenizer_mod = tokenizer.tokenizer,
            .hf_tokenizer_mod = tokenizer.huggingface,
            .fixed_tokenizer_data_mod = tokenizer.fixed_data,
            .inference_api_source = inference_api_source,
            .protobuf = tokenizer_protobuf.module("protobuf"),
            .sentencepiece_proto = tokenizer_proto,
            .platform = configured_platform_mod,
            .prometheus = configured_prometheus_mod,
            .structlog = configured_structlog_mod,
        },
        .b = b,
        .target = target,
        .optimize = optimize,
        .paths = .{
            .inference_root = "",
            .shared_lib_root = shared_lib_root,
        },
        .register_public_modules = true,
        .backend = .{
            .allow_downloads = allow_downloads,
            .enable_metal = enable_metal,
            .enable_cuda = enable_cuda,
            .cuda_artifacts = cuda_artifacts,
            .cuda_libraries = cuda_libraries,
            .enable_pjrt = enable_pjrt,
            .enable_native = enable_native,
            .enable_system_blas = enable_system_blas,
            .enable_runtime_openblas = blas.runtime,
            .blas_root = blas_root,
            .enable_wasm = enable_wasm,
            .enable_webgpu = enable_webgpu,
            .wasm_memory_model = wasm_memory_model,
            .link_libc = link_libc,
            .skip_openapi = skip_openapi,
            .enable_native_quant_dispatch_stats = enable_native_quant_dispatch_stats,
            .dev_architectures = b.option([]const u8, "dev-architectures", "Development only: comma-separated architecture families compiled into antfly-inference-dev (default all; tests ignore it)") orelse "all",
        },
    };
    const runtime_graph = runtime_build.create(runtime_config);
    const platform_build = b.lazyImport(@This(), "antfly_platform") orelse return;
    const workflow_ctx = @import("build/context.zig").Context{
        .install_apache_licenses = product_licenses.installApache,
        .add_native_process_test = platform_build.addNativeProcessTest,
        .b = b,
        .target = target,
        .optimize = optimize,
        .strip = strip,
        .wasm_strip = strip_override orelse false,
        .paths = runtime_config.paths,
        .backend = runtime_config.backend,
        .graph = runtime_graph,
        .args = buildArguments(b),
        .runtime_test_filter = b.option(bool, "runtime-test-filter", "Build unit tests with a simple runtime-filtering test runner") orelse false,
    };
    const build_options_mod = runtime_graph.build_options_mod;
    const jinja_mod = runtime_graph.jinja_mod;
    const protobuf_mod = runtime_graph.protobuf_mod;
    const ml_mod = runtime_graph.ml_mod;
    const sentencepiece_proto_mod = runtime_graph.sentencepiece_proto_mod;
    const onnx = runtime_graph.onnx;
    const pjrt_mod = runtime_graph.pjrt_mod;
    const httpx_mod = runtime_graph.httpx_mod;
    const worker_rpc_tests_mod = b.createModule(.{
        .root_source_file = b.path("src/host/worker_rpc.zig"),
        .target = target,
        .optimize = optimize,
    });
    worker_rpc_tests_mod.addImport("httpx", httpx_mod);
    const worker_rpc_tests = b.addTest(.{ .root_module = worker_rpc_tests_mod });
    b.step("worker-rpc-test", "Run inference worker RPC framing and admission tests")
        .dependOn(&b.addRunArtifact(worker_rpc_tests).step);
    const antfly_scraping_mod = runtime_graph.scraping_mod;
    const antfly_jsonschema_mod = runtime_graph.jsonschema_mod;
    const antfly_image_mod = runtime_graph.image_mod;
    const host_work_tests_mod = b.createModule(.{
        .root_source_file = b.path("src/host/work.zig"),
        .target = target,
        .optimize = optimize,
    });
    host_work_tests_mod.addImport("antfly_scraping", antfly_scraping_mod);
    host_work_tests_mod.addImport("antfly_image", antfly_image_mod);
    const host_work_tests = b.addTest(.{ .root_module = host_work_tests_mod });
    b.step("host-work-test", "Run inference host work and resource admission tests")
        .dependOn(&b.addRunArtifact(host_work_tests).step);
    const prometheus_mod = runtime_graph.prometheus_mod;
    const structlog_mod = runtime_graph.structlog_mod;
    const inference_api_mod = runtime_graph.inference_api_mod;
    const inference_tokenizer_mod = runtime_graph.inference_tokenizer_mod;
    const inference_hf_tokenizer_mod = runtime_graph.inference_hf_tokenizer_mod;
    const inference_linalg_mod = runtime_graph.inference_linalg_mod;
    const inference_fixed_tokenizer_data_mod = runtime_graph.inference_fixed_tokenizer_data_mod;
    const inference_audio_mod = runtime_graph.inference_audio_mod;
    const inference_chunker_mod = runtime_graph.inference_chunker_mod;
    const reader_config_mod = runtime_graph.reader_config_mod;
    const client_mod = runtime_graph.inference_client_mod;
    const inference_internal_mod = runtime_graph.inference_internal_mod;

    const exe = @import("build/commands.zig").addCommands(workflow_ctx, true);
    const compile_check = b.addExecutable(.{ .name = "antfly-inference-check", .root_module = exe.root_module });
    const check_step = b.step("check", "Type-check the inference executable without emitting a binary");
    check_step.dependOn(&compile_check.step);
    check_step.dependOn(&@import("build/commands.zig").addArchConfigAudit(workflow_ctx).step);

    exe.root_module.strip = strip;
    const kernel_jit_package_exe = b.addExecutable(.{
        .name = "antfly-kernel-jit-package",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/kernel_jit_package_main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    kernel_jit_package_exe.root_module.link_libc = true;
    const install_kernel_jit_package = b.addInstallArtifact(kernel_jit_package_exe, .{});
    b.getInstallStep().dependOn(&install_kernel_jit_package.step);
    const kernel_jit_package_runner = if (targetRunsOnBuildHost(b, target))
        kernel_jit_package_exe
    else blk: {
        const host_exe = b.addExecutable(.{
            .name = "antfly-kernel-jit-package-host",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/kernel_jit_package_main.zig"),
                .target = b.graph.host,
                .optimize = optimize,
            }),
        });
        host_exe.root_module.link_libc = true;
        break :blk host_exe;
    };
    const run_kernel_jit_package = b.addRunArtifact(kernel_jit_package_runner);
    run_kernel_jit_package.addPassthruArgs();
    const kernel_jit_package_step = b.step(
        "kernel-jit-package",
        "Export, verify, or import exact-match JIT qualification packages",
    );
    kernel_jit_package_step.dependOn(&kernel_jit_package_exe.step);
    kernel_jit_package_step.dependOn(&run_kernel_jit_package.step);

    const codegen = workflows_checks.createCodegen(workflow_ctx);
    const quant_kernel_codegen_exe = codegen.quant_kernel_codegen_exe;
    const quant_kernel_codegen_check = codegen.quant_kernel_codegen_check;
    const quant_kernel_codegen_test_check = codegen.quant_kernel_codegen_test_check;

    const quant_kernel_codegen_step = b.step("quant-kernel-codegen", "Verify dev-generated quant kernel sources are fresh");
    quant_kernel_codegen_step.dependOn(&quant_kernel_codegen_check.step);

    // Shared Tile kernels (lib/tile), with inference adapters in src/tile:
    // one Zig description lowered to
    // CPU @Vector code, Metal and CUDA. Host-only; no GPU needed.
    // Modules carry their own profile, so every consumer that fixes a target or
    // optimize mode takes a Tile module built for that same profile.
    const tile_source = b.path(b.pathJoin(&.{ shared_lib_root, "lib/tile/src/mod.zig" }));
    const host_tile_mod = tileModule(b, tile_source, b.graph.host, optimize);
    const host_fast_tile_mod = tileModule(b, tile_source, b.graph.host, .ReleaseFast);
    const tile_kernel_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = workflow_ctx.path("src/tile/tests.zig"),
        .target = b.graph.host,
        .optimize = optimize,
    }) });
    const shared_tile_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ shared_lib_root, "lib/tile/src/tests.zig" })),
        .target = b.graph.host,
        .optimize = optimize,
    }) });
    const shared_tile_tests_run = b.addRunArtifact(shared_tile_tests);
    tile_kernel_tests.root_module.addImport("antfly_tile", host_tile_mod);
    const tile_tests_step = b.step("test-tile-kernels", "Check tile kernel lowerings against the scalar reference");
    tile_tests_step.dependOn(&b.addRunArtifact(tile_kernel_tests).step);
    tile_tests_step.dependOn(&shared_tile_tests_run.step);
    const tile_kernel_codegen_exe = b.addExecutable(.{
        .name = "antfly-tile-kernel-codegen",
        .root_module = b.createModule(.{
            .root_source_file = workflow_ctx.path("src/tile/codegen_main.zig"),
            .target = b.graph.host,
            .optimize = .debug,
        }),
    });
    tile_kernel_codegen_exe.root_module.addImport("antfly_tile", tileModule(b, tile_source, b.graph.host, .debug));
    const tile_kernel_codegen_run = workflow_ctx.addRunArtifact(tile_kernel_codegen_exe);
    tile_kernel_codegen_run.addPassthruArgs();
    b.step("tile-kernel-codegen", "Verify (or --write) sources rendered from tile kernels").dependOn(&tile_kernel_codegen_run.step);
    // Keep ownership reporting a consumed contract, using the same registries
    // and the source freshness checks rather than another dispatch list.
    const ownership_inventory = workflow_ctx.addRunArtifact(quant_kernel_codegen_exe);
    ownership_inventory.addArg("--inventory");
    const ownership_input = ownership_inventory.addOutputFileArg("kernel-ownership-inputs.json");
    ownership_inventory.step.dependOn(&quant_kernel_codegen_test_check.step);
    const ownership_tile_check = workflow_ctx.addRunArtifact(tile_kernel_codegen_exe);
    ownership_tile_check.addArg("--check");
    ownership_inventory.step.dependOn(&ownership_tile_check.step);
    const ownership_verify = b.addSystemCommand(&.{ "python3", "-B" });
    ownership_verify.addFileArg(workflow_ctx.path("scripts/kernel_ownership_inventory.py"));
    ownership_verify.addArgs(&.{ "--root", "../../..", "--inventory" });
    ownership_verify.setCwd(workflow_ctx.path("."));
    ownership_verify.addFileArg(ownership_input);
    ownership_verify.addArg("--output");
    _ = ownership_verify.addOutputFileArg("kernel-ownership.json");
    b.step("check-kernel-ownership", "Verify the consumed native ownership inventory and canonical source closure").dependOn(&ownership_verify.step);
    // The CPU lowering is @Vector code: without -Dcpu it targets the build
    // host's CPU rather than the baseline (no AVX/FMA) the default implies.
    const tile_whisper_target = if (target.query.cpu_model == .determined_by_arch_os and
        target.result.cpu.arch == b.graph.host.result.cpu.arch and target.result.os.tag == b.graph.host.result.os.tag)
        b.graph.host
    else
        target;
    const tile_whisper_optimize: std.builtin.Optimize = if (optimize == .debug) .fast else optimize;
    const tile_whisper_exe = b.addExecutable(.{
        .name = "antfly-tile-whisper",
        .root_module = b.createModule(.{
            .root_source_file = workflow_ctx.path("src/tile/whisper_main.zig"),
            .target = tile_whisper_target,
            .optimize = tile_whisper_optimize,
        }),
    });
    tile_whisper_exe.root_module.addImport("antfly_tile", tileModule(b, tile_source, tile_whisper_target, tile_whisper_optimize));
    // The runtime's audio module carries the product target and mode; the CLI
    // decodes with its own profile.
    const tile_whisper_audio_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ shared_lib_root, "lib/audio/src/mod.zig" })),
        .target = tile_whisper_target,
        .optimize = tile_whisper_optimize,
    });
    @import("antfly_media").support.attach(b, tile_whisper_audio_mod, b.path(b.pathJoin(&.{ shared_lib_root, "lib/media" })));
    tile_whisper_exe.root_module.addImport("inference_audio", tile_whisper_audio_mod);
    b.step("check-tile-whisper", "Compile the prototype CPU Whisper CLI without model fixtures").dependOn(&tile_whisper_exe.step);
    const tile_whisper_run = b.addRunArtifact(tile_whisper_exe);
    tile_whisper_run.addPassthruArgs();
    b.step("tile-whisper", "Transcribe with Whisper on tile kernels: -- <hf-model-dir> <audio.wav|mel.f32> [--reference <dir>]").dependOn(&tile_whisper_run.step);

    const metal_unavailable_message = "Metal quant kernel evidence targets require a macOS target with xcrun/Metal; no Metal runtime evidence was run.";
    const quant_kernel_metal_check_step = b.step("quant-kernel-metal-check", "Compile generated and promoted Metal quant kernels");
    var quant_kernel_metal_artifact_check_step: ?*std.Build.Step = null;
    var quant_kernel_metal_unavailable_step: ?*std.Build.Step = null;
    if (target.result.os.tag == .macos) {
        const quant_kernel_metal_artifact_check = b.addRunArtifact(quant_kernel_codegen_exe);
        quant_kernel_metal_artifact_check.addArg("--check-metal");
        quant_kernel_metal_artifact_check.step.dependOn(&quant_kernel_codegen_test_check.step);
        quant_kernel_metal_artifact_check_step = &quant_kernel_metal_artifact_check.step;
        quant_kernel_metal_check_step.dependOn(&quant_kernel_metal_artifact_check.step);
    } else {
        const quant_kernel_metal_unavailable = b.addFail(metal_unavailable_message);
        quant_kernel_metal_unavailable_step = &quant_kernel_metal_unavailable.step;
        quant_kernel_metal_check_step.dependOn(&quant_kernel_metal_unavailable.step);
    }

    const host_ffn_check_step = b.step("test-metal-host-ffn", "Check quantized host FFN outputs, command traces and failure ownership");
    const packed_projection_cache_check_step = b.step("test-metal-packed-projection-cache", "Check Metal Q4 projection and Q6 argmax cache ownership and failure recovery");
    if (target.result.os.tag == .macos and b.graph.host.result.os.tag == .macos) {
        const host_ffn = b.addExecutable(.{ .name = "metal-host-ffn-check", .max_rss = 2 * 1024 * 1024 * 1024, .root_module = b.createModule(.{
            .target = b.graph.host,
            .optimize = .fast,
            .link_libc = true,
        }) });
        addMacosSdkPaths(b, host_ffn.root_module, b.graph.host);
        host_ffn.root_module.linkFramework("Foundation", .{});
        host_ffn.root_module.linkFramework("Metal", .{});
        host_ffn.root_module.linkFramework("MetalPerformanceShaders", .{});
        host_ffn.root_module.linkFramework("Accelerate", .{});
        host_ffn.root_module.addCSourceFile(.{ .file = b.path("scripts/check_metal_host_ffn.m"), .flags = &.{"-fobjc-arc"} });
        const run_host_ffn = b.addRunArtifact(host_ffn);
        host_ffn_check_step.dependOn(&run_host_ffn.step);
        const run_packed_projection_cache = b.addRunArtifact(host_ffn);
        run_packed_projection_cache.addArg("--packed-projection-cache");
        packed_projection_cache_check_step.dependOn(&run_packed_projection_cache.step);
        const ternary_attention = b.addExecutable(.{ .name = "metal-ternary-attention-check", .max_rss = 2 * 1024 * 1024 * 1024, .root_module = b.createModule(.{
            .target = b.graph.host,
            .optimize = .fast,
            .link_libc = true,
        }) });
        addMacosSdkPaths(b, ternary_attention.root_module, b.graph.host);
        ternary_attention.root_module.linkFramework("Foundation", .{});
        ternary_attention.root_module.linkFramework("Metal", .{});
        ternary_attention.root_module.linkFramework("MetalPerformanceShaders", .{});
        ternary_attention.root_module.linkFramework("Accelerate", .{});
        ternary_attention.root_module.addCSourceFile(.{ .file = b.path("scripts/check_metal_ternary_attention.m"), .flags = &.{"-fobjc-arc"} });
        const run_ternary_attention = b.addRunArtifact(ternary_attention);
        run_ternary_attention.step.dependOn(&run_host_ffn.step);
        host_ffn_check_step.dependOn(&run_ternary_attention.step);
    } else {
        host_ffn_check_step.dependOn(&b.addFail("Metal host FFN checks require a macOS host and target.").step);
        packed_projection_cache_check_step.dependOn(&b.addFail("The Metal packed projection check requires a macOS host and target.").step);
    }

    const row_families_step = b.step("test-metal-row-families", "Qualify native row, audio and rotary families against independent references");
    if (target.result.os.tag == .macos and b.graph.host.result.os.tag == .macos) {
        const rows = b.addExecutable(.{ .name = "metal-row-families-check", .max_rss = 2 * 1024 * 1024 * 1024, .root_module = b.createModule(.{
            .target = b.graph.host,
            .optimize = .fast,
            .link_libc = true,
        }) });
        addMacosSdkPaths(b, rows.root_module, b.graph.host);
        rows.root_module.linkFramework("Foundation", .{});
        rows.root_module.linkFramework("Metal", .{});
        rows.root_module.linkFramework("MetalPerformanceShaders", .{});
        rows.root_module.linkFramework("Accelerate", .{});
        var flags = std.ArrayListUnmanaged([]const u8).empty;
        flags.append(b.allocator, "-fobjc-arc") catch @panic("OOM");
        if (b.option([]const u8, "metal-row-baseline", "Frozen shader factory header for native row qualification")) |path|
            flags.append(b.allocator, b.fmt("-DANTFLY_METAL_ROW_BASELINE_HEADER=\"{s}\"", .{path})) catch @panic("OOM");
        rows.root_module.addCSourceFile(.{ .file = b.path("scripts/check_metal_row_families.m"), .flags = flags.items });
        const run_rows = b.addRunArtifact(rows);
        run_rows.has_side_effects = true;
        run_rows.addPassthruArgs();
        row_families_step.dependOn(&run_rows.step);
    } else {
        row_families_step.dependOn(&b.addFail("Metal row family checks require a macOS host and target.").step);
    }

    const quant_kernel_metal_runtime_check_step = b.step("quant-kernel-metal-runtime-check", "Run dev-only generated Metal quant kernel correctness check");
    quant_kernel_metal_runtime_check_step.dependOn(host_ffn_check_step);
    if (target.result.os.tag == .macos and b.graph.host.result.os.tag == .macos) {
        const math_options = b.addExecutable(.{ .name = "metal-math-options-check", .root_module = b.createModule(.{
            .target = b.graph.host,
            .optimize = .fast,
            .link_libc = true,
        }) });
        addMacosSdkPaths(b, math_options.root_module, b.graph.host);
        math_options.root_module.linkFramework("Foundation", .{});
        math_options.root_module.linkFramework("Metal", .{});
        math_options.root_module.addCSourceFile(.{ .file = b.path("scripts/metal_math_options_check.m"), .flags = &.{ "-fobjc-arc", "-Wall", "-Wextra", "-Werror" } });
        const run_math_options = b.addRunArtifact(math_options);
        quant_kernel_metal_check_step.dependOn(&run_math_options.step);
        quant_kernel_metal_runtime_check_step.dependOn(&run_math_options.step);
    }
    const a4b_metal_id_replay_step = b.step("a4b-metal-id-replay", "Replay exact Gemma4 26B-A4B Q4_0 MUL_MV_ID decode shapes on Metal");
    const a4b_metal_common_q4_replay_step = b.step("a4b-metal-common-q4-replay", "Replay packed-layout candidates for Gemma4 26B-A4B common Q4_0 decode shapes on Metal");
    const a4b_metal_route_select_replay_step = b.step("a4b-metal-route-select-replay", "Replay exact Gemma4 26B-A4B serial and SIMD-group route selection on Metal");
    const a4b_metal_router_projection_replay_step = b.step("a4b-metal-router-projection-replay", "Replay exact Gemma4 26B-A4B scalar and SIMD-group router projection on Metal");
    const a4b_metal_lm_head_replay_step = b.step("a4b-metal-lm-head-replay", "Replay the Gemma4 26B-A4B Q6_K LM-head odd-tail candidate on Metal");
    const metal_decode_gqa_split_routes_step = b.step("test-metal-decode-gqa-split-routes", "Run only the Metal split-GQA production-route tensor oracle");
    const quant_kernel_metal_v2_conformance_step = b.step("quant-kernel-metal-v2-conformance", "Run rendered v2 Metal quant kernels against the CPU reference on device");
    const quant_kernel_metal_sweep_step = b.step("quant-kernel-metal-sweep", "Sweep rendered Metal quant kernel schedule variants and report per-route winners");
    const quant_kernel_metal_runtime_route_all_step = b.step("quant-kernel-metal-runtime-route-all", "Run dev-only generated Metal route-all evidence check");
    const quant_kernel_metal_production_regression_step = b.step("quant-kernel-metal-production-regression-check", "Run promoted Metal quant kernel production regression gate");
    const quant_kernel_metal_blocker_evidence_refresh_step = b.step("quant-kernel-metal-blocker-evidence-refresh", "Refresh local Metal promotion blocker evidence");
    const quant_kernel_metal_blocker_evidence_step = b.step("quant-kernel-metal-blocker-evidence-check", "Check saved Metal promotion blocker evidence");
    const quant_kernel_metal_blocker_strict_step = b.step("quant-kernel-metal-blocker-strict-check", "Fail if saved Metal blocker evidence clears and needs promotion review");
    var quant_kernel_metal_production_regression_run_step: ?*std.Build.Step = null;
    if (target.result.os.tag == .macos) {
        const a4b_metal_id_replay_exe = b.addExecutable(.{
            .name = "antfly-a4b-metal-id-replay",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/a4b_metal_id_replay.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        configureMetal(b, a4b_metal_id_replay_exe.root_module, target, true);
        a4b_metal_id_replay_exe.root_module.link_libc = true;
        const run_a4b_metal_id_replay = b.addRunArtifact(a4b_metal_id_replay_exe);
        run_a4b_metal_id_replay.addPassthruArgs();
        a4b_metal_id_replay_step.dependOn(&run_a4b_metal_id_replay.step);

        const a4b_metal_common_q4_replay_exe = b.addExecutable(.{
            .name = "antfly-a4b-metal-common-q4-replay",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/a4b_metal_common_q4_replay.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        configureMetal(b, a4b_metal_common_q4_replay_exe.root_module, target, true);
        a4b_metal_common_q4_replay_exe.root_module.link_libc = true;
        const run_a4b_metal_common_q4_replay = b.addRunArtifact(a4b_metal_common_q4_replay_exe);
        run_a4b_metal_common_q4_replay.addPassthruArgs();
        a4b_metal_common_q4_replay_step.dependOn(&run_a4b_metal_common_q4_replay.step);

        const a4b_metal_route_select_replay_exe = b.addExecutable(.{
            .name = "antfly-a4b-metal-route-select-replay",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/a4b_metal_route_select_replay.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        configureMetal(b, a4b_metal_route_select_replay_exe.root_module, target, true);
        a4b_metal_route_select_replay_exe.root_module.link_libc = true;
        const run_a4b_metal_route_select_replay = b.addRunArtifact(a4b_metal_route_select_replay_exe);
        run_a4b_metal_route_select_replay.addPassthruArgs();
        a4b_metal_route_select_replay_step.dependOn(&run_a4b_metal_route_select_replay.step);

        const a4b_metal_router_projection_replay_exe = b.addExecutable(.{
            .name = "antfly-a4b-metal-router-projection-replay",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/a4b_metal_router_projection_replay.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        configureMetal(b, a4b_metal_router_projection_replay_exe.root_module, target, true);
        a4b_metal_router_projection_replay_exe.root_module.link_libc = true;
        const run_a4b_metal_router_projection_replay = b.addRunArtifact(a4b_metal_router_projection_replay_exe);
        run_a4b_metal_router_projection_replay.addPassthruArgs();
        a4b_metal_router_projection_replay_step.dependOn(&run_a4b_metal_router_projection_replay.step);

        const a4b_metal_lm_head_replay_exe = b.addExecutable(.{
            .name = "antfly-a4b-metal-lm-head-replay",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/a4b_metal_lm_head_replay.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        configureMetal(b, a4b_metal_lm_head_replay_exe.root_module, target, true);
        a4b_metal_lm_head_replay_exe.root_module.link_libc = true;
        const run_a4b_metal_lm_head_replay = b.addRunArtifact(a4b_metal_lm_head_replay_exe);
        run_a4b_metal_lm_head_replay.addPassthruArgs();
        a4b_metal_lm_head_replay_step.dependOn(&run_a4b_metal_lm_head_replay.step);

        const quant_kernel_metal_runtime_check_exe = b.addExecutable(.{
            .name = "antfly-quant-kernel-metal-runtime-check",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_metal_runtime_check.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_metal_runtime_check_exe.root_module.addImport("antfly_tile", workflow_ctx.graph.tile_mod);
        configureMetal(b, quant_kernel_metal_runtime_check_exe.root_module, target, true);
        quant_kernel_metal_runtime_check_exe.root_module.link_libc = true;
        const run_quant_kernel_metal_runtime_check = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_kernel_metal_runtime_check.addPassthruArgs();
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_quant_kernel_metal_runtime_check.step.dependOn(metal_artifact_check_step);
        }
        quant_kernel_metal_runtime_check_step.dependOn(&run_quant_kernel_metal_runtime_check.step);

        const run_metal_decode_gqa_split_routes = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_metal_decode_gqa_split_routes.addArg("--split-gqa-only");
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_metal_decode_gqa_split_routes.step.dependOn(metal_artifact_check_step);
        }
        metal_decode_gqa_split_routes_step.dependOn(&run_metal_decode_gqa_split_routes.step);

        const run_quant_kernel_metal_v2_conformance = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_kernel_metal_v2_conformance.addArg("--v2-conformance");
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_quant_kernel_metal_v2_conformance.step.dependOn(metal_artifact_check_step);
        }
        quant_kernel_metal_v2_conformance_step.dependOn(&run_quant_kernel_metal_v2_conformance.step);

        // Runtime compilation is available with Command Line Tools alone.
        // Keep the offline SDK gate above for artifact qualification, while
        // exposing an independently reproducible device conformance target.
        const run_quant_recipe_runtime = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_recipe_runtime.addArg("--v2-conformance");
        run_quant_recipe_runtime.step.dependOn(&quant_kernel_codegen_test_check.step);
        b.step("quant-kernel-metal-runtime-conformance", "Run generated Metal device conformance using runtime compilation").dependOn(&run_quant_recipe_runtime.step);

        const run_quant_kernel_metal_sweep = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_kernel_metal_sweep.addArg("--sweep");
        run_quant_kernel_metal_sweep.addPassthruArgs();
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_quant_kernel_metal_sweep.step.dependOn(metal_artifact_check_step);
        }
        quant_kernel_metal_sweep_step.dependOn(&run_quant_kernel_metal_sweep.step);

        const run_quant_kernel_metal_runtime_route_all = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_kernel_metal_runtime_route_all.has_side_effects = true;
        run_quant_kernel_metal_runtime_route_all.addArg("--evidence-out");
        const route_all_evidence_name = "antfly-quant-metal-runtime-route-all-evidence.json";
        const route_all_evidence = run_quant_kernel_metal_runtime_route_all.addOutputFileArg2(route_all_evidence_name, .{ .make_absolute = true });
        run_quant_kernel_metal_runtime_route_all.addArg("--runtime-route-all");
        const check_quant_kernel_metal_runtime_route_all = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        check_quant_kernel_metal_runtime_route_all.addArg("--check-evidence");
        check_quant_kernel_metal_runtime_route_all.addFileArg2(route_all_evidence, .{ .make_absolute = true });
        check_quant_kernel_metal_runtime_route_all.addArg("--require-runtime-route-all");
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_quant_kernel_metal_runtime_route_all.step.dependOn(metal_artifact_check_step);
            check_quant_kernel_metal_runtime_route_all.step.dependOn(metal_artifact_check_step);
        }
        check_quant_kernel_metal_runtime_route_all.step.dependOn(&run_quant_kernel_metal_runtime_route_all.step);
        quant_kernel_metal_runtime_route_all_step.dependOn(&check_quant_kernel_metal_runtime_route_all.step);

        const run_quant_kernel_metal_production_regression = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        run_quant_kernel_metal_production_regression.has_side_effects = true;
        run_quant_kernel_metal_production_regression.addArg("--evidence-out");
        const production_regression_evidence_name = "antfly-quant-metal-production-regression-evidence.json";
        _ = run_quant_kernel_metal_production_regression.addOutputFileArg2(production_regression_evidence_name, .{ .make_absolute = true });
        run_quant_kernel_metal_production_regression.addArgs(&.{
            "--repeat-runs",
            "5",
            "--measure-iters",
            "500",
            "--production-regression-check",
        });
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            run_quant_kernel_metal_production_regression.step.dependOn(metal_artifact_check_step);
        }
        quant_kernel_metal_production_regression_run_step = &run_quant_kernel_metal_production_regression.step;
        quant_kernel_metal_production_regression_step.dependOn(&run_quant_kernel_metal_production_regression.step);

        const refresh_quant_kernel_metal_blocker_evidence = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        refresh_quant_kernel_metal_blocker_evidence.has_side_effects = true;
        refresh_quant_kernel_metal_blocker_evidence.addArgs(&.{
            "--refresh-blocker-evidence",
            "--blocker-evidence-dir",
        });
        const blocker_evidence_dir_name = "antfly-quant-metal-blocker-evidence";
        const blocker_evidence_dir = refresh_quant_kernel_metal_blocker_evidence.addOutputDirectoryArg2(blocker_evidence_dir_name, .{ .make_absolute = true });
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            refresh_quant_kernel_metal_blocker_evidence.step.dependOn(metal_artifact_check_step);
        }
        refresh_quant_kernel_metal_blocker_evidence.step.dependOn(&check_quant_kernel_metal_runtime_route_all.step);
        quant_kernel_metal_blocker_evidence_refresh_step.dependOn(&refresh_quant_kernel_metal_blocker_evidence.step);

        const check_quant_kernel_metal_blocker_evidence = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        check_quant_kernel_metal_blocker_evidence.addArgs(&.{
            "--check-blocker-evidence",
            "--blocker-evidence-dir",
        });
        check_quant_kernel_metal_blocker_evidence.addDirectoryArg2(blocker_evidence_dir, .{ .make_absolute = true });
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            check_quant_kernel_metal_blocker_evidence.step.dependOn(metal_artifact_check_step);
        }
        check_quant_kernel_metal_blocker_evidence.step.dependOn(&refresh_quant_kernel_metal_blocker_evidence.step);
        quant_kernel_metal_blocker_evidence_step.dependOn(&check_quant_kernel_metal_blocker_evidence.step);

        const strict_quant_kernel_metal_blocker_evidence = b.addRunArtifact(quant_kernel_metal_runtime_check_exe);
        strict_quant_kernel_metal_blocker_evidence.addArgs(&.{
            "--check-blocker-evidence",
            "--confirm-cleared-blockers",
            "--fail-on-cleared-blocker",
            "--blocker-evidence-dir",
        });
        strict_quant_kernel_metal_blocker_evidence.addDirectoryArg2(blocker_evidence_dir, .{ .make_absolute = true });
        if (quant_kernel_metal_artifact_check_step) |metal_artifact_check_step| {
            strict_quant_kernel_metal_blocker_evidence.step.dependOn(metal_artifact_check_step);
        }
        strict_quant_kernel_metal_blocker_evidence.step.dependOn(&refresh_quant_kernel_metal_blocker_evidence.step);
        quant_kernel_metal_blocker_strict_step.dependOn(&strict_quant_kernel_metal_blocker_evidence.step);
    } else {
        const metal_unavailable_step = quant_kernel_metal_unavailable_step orelse unreachable;
        a4b_metal_id_replay_step.dependOn(metal_unavailable_step);
        a4b_metal_common_q4_replay_step.dependOn(metal_unavailable_step);
        a4b_metal_route_select_replay_step.dependOn(metal_unavailable_step);
        a4b_metal_router_projection_replay_step.dependOn(metal_unavailable_step);
        a4b_metal_lm_head_replay_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_runtime_check_step.dependOn(metal_unavailable_step);
        metal_decode_gqa_split_routes_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_v2_conformance_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_sweep_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_runtime_route_all_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_production_regression_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_blocker_evidence_refresh_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_blocker_evidence_step.dependOn(metal_unavailable_step);
        quant_kernel_metal_blocker_strict_step.dependOn(metal_unavailable_step);
    }
    const metal_runtime_tests = workflows_checks.createMetalRuntimeTests(workflow_ctx);
    const run_quant_kernel_metal_runtime_check_tests = metal_runtime_tests.run_quant_kernel_metal_runtime_check_tests;

    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        if (quant_kernel_metal_production_regression_run_step) |production_regression_step| {
            production_regression_step.dependOn(&run_quant_kernel_metal_runtime_check_tests.step);
        }
        quant_kernel_metal_runtime_check_step.dependOn(&run_quant_kernel_metal_runtime_check_tests.step);
    }

    const cuda_source_check = workflows_checks.createCudaSourceCheck(workflow_ctx);
    const cuda_artifact_source_policy_check = cuda_source_check.cuda_artifact_source_policy_check;

    const cuda_artifacts_freshness_check = b.addSystemCommand(&.{
        "bash",
        "scripts/regen-cuda-artifacts.sh",
        "--check",
        "--all",
    });
    const cuda_standalone_check = b.addSystemCommand(&.{ "python3", "-B" });
    cuda_standalone_check.addFileArg(b.path("scripts/regen_cuda_standalone.py"));
    cuda_standalone_check.addPassthruArgs();
    b.step("cuda-standalone-check", "Regenerate and verify standalone CUDA programs with pinned NVCC/Triton").dependOn(&cuda_standalone_check.step);
    const cuda_artifacts_check_step = b.step("cuda-artifacts-check", "Verify checked-in CUDA artifacts with CUDA 13.2");
    cuda_artifacts_check_step.dependOn(&cuda_artifacts_freshness_check.step);

    const metal_artifacts_check = b.addSystemCommand(&.{ "bash", "scripts/regen-metal-artifacts.sh", "--check" });
    metal_artifacts_check.has_side_effects = true;
    b.step("metal-artifacts-check", "Verify precompiled Metal libraries match their runtime inputs and load on this Mac").dependOn(&metal_artifacts_check.step);
    const metal_artifacts_inputs_check = b.addSystemCommand(&.{ "bash", "scripts/regen-metal-artifacts.sh", "--check-inputs" });
    metal_artifacts_inputs_check.has_side_effects = true;
    b.step("metal-artifacts-inputs-check", "Verify precompiled Metal libraries match their runtime inputs (no GPU)").dependOn(&metal_artifacts_inputs_check.step);

    const quant_kernel_cuda_attention_diff_step = b.step(
        "quant-kernel-cuda-attention-diff",
        "Run raw handwritten-vs-generated CUDA decode-attention differential checks",
    );
    if (enable_cuda and targetRunsOnBuildHost(b, target)) {
        const quant_kernel_cuda_attention_diff_exe = b.addExecutable(.{
            .name = "antfly-quant-kernel-cuda-attention-diff",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_attention_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_attention_diff_exe.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_attention_diff_exe.root_module);
        quant_kernel_cuda_attention_diff_exe.root_module.link_libc = true;
        const run_quant_kernel_cuda_attention_diff = b.addRunArtifact(quant_kernel_cuda_attention_diff_exe);
        run_quant_kernel_cuda_attention_diff.addPassthruArgs();
        run_quant_kernel_cuda_attention_diff.step.dependOn(&cuda_artifact_source_policy_check.step);
        quant_kernel_cuda_attention_diff_step.dependOn(&run_quant_kernel_cuda_attention_diff.step);
    } else {
        const cuda_attention_diff_unavailable = b.addFail(
            "quant-kernel-cuda-attention-diff requires a host CUDA build; pass -Dcuda=true",
        );
        quant_kernel_cuda_attention_diff_step.dependOn(&cuda_attention_diff_unavailable.step);
    }

    const quant_kernel_cuda_paged_attention_diff_step = b.step(
        "quant-kernel-cuda-paged-attention-diff",
        "Run raw production-vs-generated paged CUDA decode-attention differential checks",
    );
    if (enable_cuda and targetRunsOnBuildHost(b, target)) {
        const compile_score_prework_hd256 = b.addSystemCommand(&.{
            "bash",
            "scripts/compile-generated-cuda-candidate.sh",
        });
        compile_score_prework_hd256.addFileArg2(b.path("src/ops/cuda/generated/attention_decode_score_prework_hd256.cu"), .{ .make_absolute = true });
        const score_prework_hd256_cubin = compile_score_prework_hd256.addOutputFileArg2("attention_decode_score_prework_hd256.sm89.cubin", .{ .make_absolute = true });

        const compile_score_prework_hd512 = b.addSystemCommand(&.{
            "bash",
            "scripts/compile-generated-cuda-candidate.sh",
        });
        compile_score_prework_hd512.addFileArg2(b.path("src/ops/cuda/generated/attention_decode_score_prework_hd512.cu"), .{ .make_absolute = true });
        const score_prework_hd512_cubin = compile_score_prework_hd512.addOutputFileArg2("attention_decode_score_prework_hd512.sm89.cubin", .{ .make_absolute = true });

        const quant_kernel_cuda_paged_attention_diff_exe = b.addExecutable(.{
            .name = "antfly-quant-kernel-cuda-paged-attention-diff",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_paged_attention_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_paged_attention_diff_exe.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        quant_kernel_cuda_paged_attention_diff_exe.root_module.addImport("antfly_platform", configured_platform_mod);
        quant_kernel_cuda_paged_attention_diff_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_paged_attention_diff_exe.root_module);
        quant_kernel_cuda_paged_attention_diff_exe.root_module.link_libc = true;
        // Build the diagnostic tool independently of the pinned SM89 candidate
        // compiler so other CUDA targets can supply their own explicit cubins.
        const install_paged_attention_diff = b.addInstallArtifact(quant_kernel_cuda_paged_attention_diff_exe, .{});
        b.step("quant-kernel-cuda-paged-attention-diff-tool", "Build paged attention differential tool without compiling SM89 candidates").dependOn(&install_paged_attention_diff.step);
        const quant_kernel_cuda_paged_attention_diff_tests = b.addTest(.{
            .filters = &.{ "paged attention", "CUDA production dense primitive smoke" },
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_paged_attention_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_paged_attention_diff_tests.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        quant_kernel_cuda_paged_attention_diff_tests.root_module.addImport("antfly_platform", configured_platform_mod);
        quant_kernel_cuda_paged_attention_diff_tests.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
        quant_kernel_cuda_paged_attention_diff_tests.root_module.addImport("ml", ml_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_paged_attention_diff_tests.root_module);
        quant_kernel_cuda_paged_attention_diff_tests.root_module.link_libc = true;
        const run_quant_kernel_cuda_paged_attention_diff_tests = b.addRunArtifact(quant_kernel_cuda_paged_attention_diff_tests);
        b.step("test-cuda-paged-attention-diff-tool", "Run paged attention differential harness unit tests").dependOn(&run_quant_kernel_cuda_paged_attention_diff_tests.step);
        const run_quant_kernel_cuda_paged_attention_diff = b.addRunArtifact(quant_kernel_cuda_paged_attention_diff_exe);
        run_quant_kernel_cuda_paged_attention_diff.addArg("--candidate-hd256");
        run_quant_kernel_cuda_paged_attention_diff.addFileArg2(score_prework_hd256_cubin, .{ .make_absolute = true });
        run_quant_kernel_cuda_paged_attention_diff.addArg("--candidate-hd512");
        run_quant_kernel_cuda_paged_attention_diff.addFileArg2(score_prework_hd512_cubin, .{ .make_absolute = true });
        run_quant_kernel_cuda_paged_attention_diff.addPassthruArgs();
        run_quant_kernel_cuda_paged_attention_diff.step.dependOn(&cuda_artifact_source_policy_check.step);
        run_quant_kernel_cuda_paged_attention_diff.step.dependOn(&run_quant_kernel_cuda_paged_attention_diff_tests.step);
        quant_kernel_cuda_paged_attention_diff_step.dependOn(&run_quant_kernel_cuda_paged_attention_diff.step);
    } else {
        const cuda_paged_attention_diff_unavailable = b.addFail(
            "quant-kernel-cuda-paged-attention-diff requires a host CUDA build; pass -Dcuda=true",
        );
        quant_kernel_cuda_paged_attention_diff_step.dependOn(&cuda_paged_attention_diff_unavailable.step);
    }

    const quant_kernel_cuda_paged_prefill_diff_step = b.step(
        "quant-kernel-cuda-paged-prefill-diff",
        "Run embedded CUDA paged-prefill attention differential and timing checks",
    );
    if (enable_cuda and targetRunsOnBuildHost(b, target)) {
        const quant_kernel_cuda_paged_prefill_diff_exe = b.addExecutable(.{
            .name = "antfly-quant-kernel-cuda-paged-prefill-diff",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_paged_prefill_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_paged_prefill_diff_exe.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_paged_prefill_diff_exe.root_module);
        quant_kernel_cuda_paged_prefill_diff_exe.root_module.link_libc = true;
        const quant_kernel_cuda_paged_prefill_diff_tests = b.addTest(.{
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_paged_prefill_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_paged_prefill_diff_tests.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_paged_prefill_diff_tests.root_module);
        quant_kernel_cuda_paged_prefill_diff_tests.root_module.link_libc = true;
        const run_quant_kernel_cuda_paged_prefill_diff_tests = b.addRunArtifact(quant_kernel_cuda_paged_prefill_diff_tests);
        const run_quant_kernel_cuda_paged_prefill_diff = b.addRunArtifact(quant_kernel_cuda_paged_prefill_diff_exe);
        run_quant_kernel_cuda_paged_prefill_diff.addPassthruArgs();
        run_quant_kernel_cuda_paged_prefill_diff.step.dependOn(&cuda_artifact_source_policy_check.step);
        run_quant_kernel_cuda_paged_prefill_diff.step.dependOn(&cuda_artifacts_freshness_check.step);
        run_quant_kernel_cuda_paged_prefill_diff.step.dependOn(&run_quant_kernel_cuda_paged_prefill_diff_tests.step);
        quant_kernel_cuda_paged_prefill_diff_step.dependOn(&run_quant_kernel_cuda_paged_prefill_diff.step);
    } else {
        const cuda_paged_prefill_diff_unavailable = b.addFail(
            "quant-kernel-cuda-paged-prefill-diff requires a host CUDA build; pass -Dcuda=true",
        );
        quant_kernel_cuda_paged_prefill_diff_step.dependOn(&cuda_paged_prefill_diff_unavailable.step);
    }

    const quant_kernel_cuda_ffn_diff_step = b.step(
        "quant-kernel-cuda-ffn-diff",
        "Run raw handwritten-vs-generated CUDA exact F32 E2B FFN differential checks",
    );
    if (enable_cuda and targetRunsOnBuildHost(b, target)) {
        const quant_kernel_cuda_ffn_diff_exe = b.addExecutable(.{
            .name = "antfly-quant-kernel-cuda-ffn-diff",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/quant_kernel_cuda_ffn_diff.zig"),
                .target = target,
                .optimize = optimize,
            }),
        });
        quant_kernel_cuda_ffn_diff_exe.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
        runtime_graph.identities.addImports(quant_kernel_cuda_ffn_diff_exe.root_module);
        quant_kernel_cuda_ffn_diff_exe.root_module.link_libc = true;
        const run_quant_kernel_cuda_ffn_diff = b.addRunArtifact(quant_kernel_cuda_ffn_diff_exe);
        run_quant_kernel_cuda_ffn_diff.addPassthruArgs();
        run_quant_kernel_cuda_ffn_diff.step.dependOn(&cuda_artifact_source_policy_check.step);
        quant_kernel_cuda_ffn_diff_step.dependOn(&run_quant_kernel_cuda_ffn_diff.step);
    } else {
        const cuda_ffn_diff_unavailable = b.addFail(
            "quant-kernel-cuda-ffn-diff requires a host CUDA build; pass -Dcuda=true",
        );
        quant_kernel_cuda_ffn_diff_step.dependOn(&cuda_ffn_diff_unavailable.step);
    }

    const quant_kernel_local_check_step = b.step("quant-kernel-local-check", "Run local quant kernel compiler readiness checks");
    const quant_kernel_metal_local_check_step = b.step("quant-kernel-metal-local-check", "Run local Metal quant kernel compiler readiness checks");
    quant_kernel_metal_local_check_step.dependOn(quant_kernel_metal_check_step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&run_quant_kernel_metal_runtime_check_tests.step);
    }
    quant_kernel_metal_local_check_step.dependOn(quant_kernel_metal_runtime_route_all_step);
    quant_kernel_metal_local_check_step.dependOn(quant_kernel_metal_production_regression_step);
    quant_kernel_metal_local_check_step.dependOn(quant_kernel_metal_blocker_evidence_step);
    quant_kernel_metal_local_check_step.dependOn(quant_kernel_metal_blocker_strict_step);
    quant_kernel_local_check_step.dependOn(&quant_kernel_codegen_test_check.step);
    quant_kernel_local_check_step.dependOn(&cuda_artifact_source_policy_check.step);
    if (enable_metal and target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_local_check_step.dependOn(quant_kernel_metal_local_check_step);
    }

    const metal_gemma4_prefill_frame_script_self_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--self-test",
    });
    const metal_gemma4_prefill_frame_script_self_test_step = b.step(
        "test-metal-gemma4-prefill-frame-script",
        "Run the Metal Gemma4 prefill-frame smoke script self-test",
    );
    metal_gemma4_prefill_frame_script_self_test_step.dependOn(&metal_gemma4_prefill_frame_script_self_test.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&metal_gemma4_prefill_frame_script_self_test.step);
    }

    const metal_quant_summary_check_self_test = b.addSystemCommand(&.{
        "python3",
        "scripts/check_metal_quant_summary.py",
        "--self-test",
    });
    const metal_quant_summary_check_self_test_step = b.step(
        "test-metal-quant-summary-check",
        "Run the Metal quant summary checker self-test",
    );
    metal_quant_summary_check_self_test_step.dependOn(&metal_quant_summary_check_self_test.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&metal_quant_summary_check_self_test.step);
    }

    const metal_gemma4_bench_script_self_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/bench_metal_gemma4_e2b.sh",
        "--self-test",
    });
    const metal_gemma4_bench_script_self_test_step = b.step(
        "test-metal-gemma4-bench-script",
        "Run the Metal Gemma4 bench script self-test",
    );
    metal_gemma4_bench_script_self_test_step.dependOn(&metal_gemma4_bench_script_self_test.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&metal_gemma4_bench_script_self_test.step);
    }

    const metal_gemma4_prefill_frame_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--antfly-bin",
    });
    metal_gemma4_prefill_frame_test.addFileArg2(exe.getEmittedBin(), .{ .make_absolute = true });
    const metal_gemma4_prefill_frame_test_step = b.step(
        "test-metal-gemma4-prefill-frame",
        "Run the local Metal Gemma4 handwritten/generated stage-sync parity smoke test",
    );
    metal_gemma4_prefill_frame_test_step.dependOn(&metal_gemma4_prefill_frame_test.step);

    const metal_gemma4_prefill_frame_generated_q8_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--antfly-bin",
    });
    metal_gemma4_prefill_frame_generated_q8_test.addFileArg2(exe.getEmittedBin(), .{ .make_absolute = true });
    metal_gemma4_prefill_frame_generated_q8_test.addArg(
        "--generated-q8-smoke",
    );
    const metal_gemma4_prefill_frame_generated_q8_test_step = b.step(
        "test-metal-gemma4-prefill-frame-generated-q8",
        "Run the local Metal Gemma4 generated-Q8_0 parity smoke against handwritten",
    );
    metal_gemma4_prefill_frame_generated_q8_test_step.dependOn(&metal_gemma4_prefill_frame_generated_q8_test.step);

    const metal_gemma4_prefill_frame_e4b_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--antfly-bin",
    });
    metal_gemma4_prefill_frame_e4b_test.addFileArg2(exe.getEmittedBin(), .{ .make_absolute = true });
    metal_gemma4_prefill_frame_e4b_test.addArg(
        "--e4b-smoke",
    );
    const metal_gemma4_prefill_frame_e4b_test_step = b.step(
        "test-metal-gemma4-prefill-frame-e4b",
        "Run the local Metal Gemma4 E4B handwritten/generated stage-sync parity smoke",
    );
    metal_gemma4_prefill_frame_e4b_test_step.dependOn(&metal_gemma4_prefill_frame_e4b_test.step);

    const metal_gemma4_prefill_frame_e4b_generated_q8_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--e4b-smoke",
        "--generated-q8-smoke",
        "--antfly-bin",
    });
    metal_gemma4_prefill_frame_e4b_generated_q8_test.addFileArg2(exe.getEmittedBin(), .{ .make_absolute = true });
    const metal_gemma4_prefill_frame_e4b_generated_q8_test_step = b.step(
        "test-metal-gemma4-prefill-frame-e4b-generated-q8",
        "Run the local Metal Gemma4 E4B generated-Q8_0 parity smoke against handwritten",
    );
    metal_gemma4_prefill_frame_e4b_generated_q8_test_step.dependOn(&metal_gemma4_prefill_frame_e4b_generated_q8_test.step);

    const metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test = b.addSystemCommand(&.{
        "env",
        "ANTFLY_INFERENCE_GEMMA4_MIN_GENERATED_Q4_0_SMALL_BATCH=1",
        "ANTFLY_INFERENCE_GEMMA4_MIN_GENERATED_FAMILY_COUNT=2",
        "ANTFLY_INFERENCE_GEMMA4_EXPECTED_GENERATED_TOP_FAMILY=q4_0",
        "ANTFLY_INFERENCE_GEMMA4_MIN_GENERATED_TOP_COUNT=1",
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_frame.sh",
        "--e4b-smoke",
        "--generated-q8-smoke",
        "--antfly-bin",
    });
    metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test.addFileArg2(exe.getEmittedBin(), .{ .make_absolute = true });
    const metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test_step = b.step(
        "test-metal-gemma4-prefill-frame-e4b-generated-q8-q4-0",
        "Run the local Metal Gemma4 E4B generated-Q8_0/Q4_0 parity smoke against handwritten",
    );
    metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test_step.dependOn(&metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test.step);

    const quant_kernel_metal_model_local_check_step = b.step(
        "quant-kernel-metal-model-local-check",
        "Run local model-level Metal quant kernel smoke checks",
    );
    quant_kernel_metal_model_local_check_step.dependOn(quant_kernel_metal_local_check_step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_model_local_check_step.dependOn(&metal_gemma4_prefill_frame_e4b_generated_q8_q4_0_test.step);
    }

    const quant_kernel_metal_industry_local_check_step = b.step(
        "quant-kernel-metal-industry-local-check",
        "Run local Metal quant kernel readiness checks plus model smoke checks",
    );
    quant_kernel_metal_industry_local_check_step.dependOn(quant_kernel_metal_local_check_step);
    quant_kernel_metal_industry_local_check_step.dependOn(quant_kernel_metal_model_local_check_step);

    const metal_gemma4_prefill_block_parity_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_prefill_block_parity.sh",
    });
    metal_gemma4_prefill_block_parity_test.step.dependOn(b.getInstallStep());
    const metal_gemma4_prefill_block_parity_test_step = b.step(
        "test-metal-gemma4-prefill-block-parity",
        "Run the local Metal Gemma4 staged-vs-full-prefill-block parity diagnostic",
    );
    metal_gemma4_prefill_block_parity_test_step.dependOn(&metal_gemma4_prefill_block_parity_test.step);

    const metal_gemma4_mtp_long_context_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_mtp_long_context.sh",
    });
    metal_gemma4_mtp_long_context_test.step.dependOn(b.getInstallStep());
    const metal_gemma4_mtp_long_context_test_step = b.step(
        "test-metal-gemma4-mtp-long-context",
        "Run the 2,003-token Metal Gemma4 target/MTP exact-token regression gate",
    );
    metal_gemma4_mtp_long_context_test_step.dependOn(&metal_gemma4_mtp_long_context_test.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_model_local_check_step.dependOn(&metal_gemma4_mtp_long_context_test.step);
    }

    const metal_gemma4_long_output_benchmark_contract_test = b.addSystemCommand(&.{
        "python3",
        "scripts/gemma4/test_benchmark_metal_gemma4_long_output.py",
    });
    const metal_gemma4_long_output_benchmark_contract_test_step = b.step(
        "test-metal-gemma4-long-output-benchmark",
        "Test the paired Gemma4 2K-prompt/300-output benchmark contract",
    );
    metal_gemma4_long_output_benchmark_contract_test_step.dependOn(&metal_gemma4_long_output_benchmark_contract_test.step);

    const metal_gemma4_ab_benchmark_contract_test = b.addSystemCommand(&.{
        "python3",
        "scripts/gemma4/test_benchmark_metal_gemma4_ab.py",
    });
    const metal_gemma4_ab_benchmark_contract_test_step = b.step(
        "test-metal-gemma4-ab-benchmark",
        "Test the fail-closed Gemma4 Metal baseline/candidate benchmark contract",
    );
    metal_gemma4_ab_benchmark_contract_test_step.dependOn(&metal_gemma4_ab_benchmark_contract_test.step);

    const metal_gemma4_lm_head_repack_quality_contract_test = b.addSystemCommand(&.{
        "python3",
        "scripts/gemma4/test_benchmark_metal_gemma4_lm_head_repack_quality.py",
    });
    const metal_gemma4_lm_head_repack_quality_contract_test_step = b.step(
        "test-metal-gemma4-lm-head-repack-quality",
        "Test the fail-closed Gemma4 Metal LM-head repack quality contract",
    );
    metal_gemma4_lm_head_repack_quality_contract_test_step.dependOn(
        &metal_gemma4_lm_head_repack_quality_contract_test.step,
    );

    const metal_gemma4_benchmark_contracts_test_step = b.step(
        "test-metal-gemma4-benchmark-contracts",
        "Test the Gemma4 Metal comparison, A/B, and LM-head quality contracts",
    );
    metal_gemma4_benchmark_contracts_test_step.dependOn(metal_gemma4_long_output_benchmark_contract_test_step);
    metal_gemma4_benchmark_contracts_test_step.dependOn(metal_gemma4_ab_benchmark_contract_test_step);
    metal_gemma4_benchmark_contracts_test_step.dependOn(metal_gemma4_lm_head_repack_quality_contract_test_step);

    const qwen3vl_python_contracts = b.addSystemCommand(&.{
        "python3",
        "-B",
        "-m",
        "unittest",
        "discover",
        "-s",
        "scripts/qwen3vl",
        "-p",
        "test_*.py",
    });
    const qwen3vl_python_contracts_step = b.step(
        "test-qwen3vl-python-contracts",
        "Test Qwen3-VL oracle, qualification, high-precision, MPS, and MLX benchmark contracts",
    );
    qwen3vl_python_contracts_step.dependOn(&qwen3vl_python_contracts.step);

    const qwen3_embedding_python_contracts = b.addSystemCommand(&.{
        "python3",
        "-B",
        "-m",
        "unittest",
        "discover",
        "-s",
        "scripts/qwen3_embedding",
        "-p",
        "test_*.py",
    });
    const qwen3_embedding_python_contracts_step = b.step(
        "test-qwen3-embedding-python-contracts",
        "Test Qwen3-Embedding oracle, qualification, and endpoint benchmark contracts",
    );
    qwen3_embedding_python_contracts_step.dependOn(&qwen3_embedding_python_contracts.step);

    const metal_gemma4_tool_calling_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_tool_calling.sh",
    });
    metal_gemma4_tool_calling_test.step.dependOn(b.getInstallStep());
    const metal_gemma4_tool_calling_test_step = b.step(
        "test-metal-gemma4-tool-calling",
        "Run the local Metal Gemma4 server tool-calling smoke test",
    );
    metal_gemma4_tool_calling_test_step.dependOn(&metal_gemma4_tool_calling_test.step);

    const metal_gemma4_cli_tool_calling_test = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/test_metal_gemma4_cli_tool_calling.sh",
    });
    metal_gemma4_cli_tool_calling_test.step.dependOn(b.getInstallStep());
    const metal_gemma4_cli_tool_calling_test_step = b.step(
        "diagnose-metal-gemma4-cli-tool-calling",
        "Diagnose the optional Metal Gemma4 CLI tool-calling surface; server coverage lives in test-metal-gemma4-tool-calling",
    );
    metal_gemma4_cli_tool_calling_test_step.dependOn(&metal_gemma4_cli_tool_calling_test.step);

    const metal_gemma4_e2b_bench = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/bench_metal_gemma4_e2b.sh",
    });
    metal_gemma4_e2b_bench.step.dependOn(b.getInstallStep());
    const metal_gemma4_e2b_bench_step = b.step(
        "bench-metal-gemma4-e2b",
        "Run the canonical local Metal Gemma4 E2B Q8_0 throughput benchmark",
    );
    metal_gemma4_e2b_bench_step.dependOn(&metal_gemma4_e2b_bench.step);

    const metal_gemma4_e4b_bench = b.addSystemCommand(&.{
        "bash",
        "scripts/gemma4/bench_metal_gemma4_e4b.sh",
    });
    metal_gemma4_e4b_bench.step.dependOn(b.getInstallStep());
    const metal_gemma4_e4b_bench_step = b.step(
        "bench-metal-gemma4-e4b",
        "Run the canonical local Metal Gemma4 E4B Q4_K/Q6_K throughput benchmark",
    );
    metal_gemma4_e4b_bench_step.dependOn(&metal_gemma4_e4b_bench.step);

    const metal_prefill_bucket_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-metal-prefill-buckets-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/metal_prefill_buckets.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_metal_prefill_bucket_bench = b.addRunArtifact(metal_prefill_bucket_bench_exe);
    run_metal_prefill_bucket_bench.step.dependOn(b.getInstallStep());
    run_metal_prefill_bucket_bench.addPassthruArgs();
    const metal_prefill_bucket_bench_step = b.step(
        "bench-metal-prefill-buckets",
        "Run Metal Gemma4 pp10/pp128/pp512 prefill plus tg16 decode bucket benchmarks",
    );
    metal_prefill_bucket_bench_step.dependOn(&run_metal_prefill_bucket_bench.step);

    const global_attention_bench = b.addExecutable(.{
        .name = "antfly-embeddinggemma2-global-bench",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/bench_embeddinggemma2_global.zig"), .target = target, .optimize = optimize }),
    });
    global_attention_bench.root_module.addImport("build_options", build_options_mod);
    var global_imports = inference_internal_mod.import_table.iterator();
    while (global_imports.next()) |entry| {
        if (!global_attention_bench.root_module.import_table.contains(entry.key_ptr.*)) global_attention_bench.root_module.addImport(entry.key_ptr.*, entry.value_ptr.*);
    }
    runtime_graph.identities.addImports(global_attention_bench.root_module);
    global_attention_bench.root_module.link_libc = true;
    global_attention_bench.root_module.linkSystemLibrary("pthread", .{});
    b.step("build-embeddinggemma2-global-bench", "Build isolated global MQA schedule benchmark").dependOn(&b.addInstallArtifact(global_attention_bench, .{}).step);

    const global_tests = b.addTest(.{ .root_module = b.createModule(.{ .root_source_file = b.path("src/test_embeddinggemma2_global.zig"), .target = target, .optimize = optimize }), .filters = &.{ "global MQA", "encoder replay invalidates", "embeddinggemma2 execution cache", "embeddinggemma2 graph", "arena cold chronology", "CUDA retained cache purposes", "encoder logical", "encoder retained", "encoder whole PLE", "source vision fixed", "CUDA encoder graph refresh", "retained CUDA execution", "embeddinggemma2 CUDA arithmetic", "embeddinggemma2 CUDA optimized identities" } });
    var global_test_imports = global_attention_bench.root_module.import_table.iterator();
    while (global_test_imports.next()) |entry| global_tests.root_module.addImport(entry.key_ptr.*, entry.value_ptr.*);
    global_tests.root_module.link_libc = true;
    global_tests.root_module.linkSystemLibrary("pthread", .{});
    b.step("test-embeddinggemma2-global", "Check global attention geometry, ownership, replay and identity").dependOn(&b.addRunArtifact(global_tests).step);

    const embeddinggemma2_bench = b.addExecutable(.{
        .name = "antfly-embeddinggemma2-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/embeddinggemma2.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    embeddinggemma2_bench.root_module.addImport("build_options", build_options_mod);
    embeddinggemma2_bench.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(embeddinggemma2_bench.root_module);
    embeddinggemma2_bench.root_module.link_libc = true;
    const install_embeddinggemma2_bench = b.addInstallArtifact(embeddinggemma2_bench, .{});
    b.step("build-embeddinggemma2-bench", "Build the prepared-text encoder benchmark without running it").dependOn(&install_embeddinggemma2_bench.step);
    const media_bench = b.addExecutable(.{ .name = "antfly-embeddinggemma2-media-bench", .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/embeddinggemma2_media.zig"), .target = target, .optimize = optimize }) });
    media_bench.root_module.addImport("build_options", build_options_mod);
    media_bench.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(media_bench.root_module);
    media_bench.root_module.link_libc = true;
    b.step("build-embeddinggemma2-media-bench", "Build complete raw image/audio pipeline benchmark").dependOn(&b.addInstallArtifact(media_bench, .{}).step);
    const live_bench = b.addExecutable(.{ .name = "antfly-embeddinggemma2-live", .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/embeddinggemma2_live.zig"), .target = target, .optimize = optimize }) });
    live_bench.root_module.addImport("build_options", build_options_mod);
    live_bench.root_module.addImport("inference_internal", inference_internal_mod);
    live_bench.root_module.addImport("antfly_media", inference_internal_mod.import_table.get("antfly_media").?);
    live_bench.root_module.addImport("antfly_video", inference_internal_mod.import_table.get("antfly_video").?);
    runtime_graph.identities.addImports(live_bench.root_module);
    live_bench.root_module.link_libc = true;
    b.step("build-embeddinggemma2-live", "Build pretrained live adapter/complete-clip parity qualification").dependOn(&b.addInstallArtifact(live_bench, .{}).step);
    const run_embeddinggemma2_bench = b.addRunArtifact(embeddinggemma2_bench);
    run_embeddinggemma2_bench.addPassthruArgs();
    b.step("bench-embeddinggemma2", "Run the synchronized prepared-text encoder benchmark").dependOn(&run_embeddinggemma2_bench.step);

    const gemma4_image_bench = b.addExecutable(.{
        .name = "antfly-gemma4-image-bench",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/gemma4_image.zig"), .target = target, .optimize = optimize }),
    });
    gemma4_image_bench.root_module.addImport("build_options", build_options_mod);
    gemma4_image_bench.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(gemma4_image_bench.root_module);
    gemma4_image_bench.root_module.link_libc = true;
    const install_gemma4_image_bench = b.addInstallArtifact(gemma4_image_bench, .{});
    b.step("build-gemma4-image-bench", "Build the synchronized Gemma4 image benchmark").dependOn(&install_gemma4_image_bench.step);
    const run_gemma4_image_bench = b.addRunArtifact(gemma4_image_bench);
    run_gemma4_image_bench.addPassthruArgs();
    b.step("bench-gemma4-image", "Benchmark Gemma4 vision and image embeddings").dependOn(&run_gemma4_image_bench.step);

    const audio_embedding_bench = b.addExecutable(.{
        .name = "antfly-audio-embedding-bench",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/audio_embedding.zig"), .target = target, .optimize = optimize }),
    });
    audio_embedding_bench.root_module.addImport("build_options", build_options_mod);
    audio_embedding_bench.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(audio_embedding_bench.root_module);
    audio_embedding_bench.root_module.link_libc = true;
    const install_audio_embedding_bench = b.addInstallArtifact(audio_embedding_bench, .{});
    b.step("build-audio-embedding-bench", "Build the synchronized real-model audio embedding benchmark").dependOn(&install_audio_embedding_bench.step);

    if (target.result.os.tag == .macos) {
        const pdf_ocr_bench = b.addExecutable(.{
            .name = "antfly-pdf-ocr-comparison",
            .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/pdf_ocr_comparison.zig"), .target = target, .optimize = optimize }),
        });
        pdf_ocr_bench.root_module.addImport("inference_internal", inference_internal_mod);
        pdf_ocr_bench.root_module.addCSourceFile(.{ .file = b.path(b.fmt("{s}/lib/readers/src/apple_vision.m", .{shared_lib_root})), .flags = &.{"-fobjc-arc"} });
        for ([_][]const u8{ "Vision", "Foundation", "CoreGraphics", "ImageIO" }) |framework| pdf_ocr_bench.root_module.linkFramework(framework, .{});
        runtime_graph.identities.addImports(pdf_ocr_bench.root_module);
        pdf_ocr_bench.root_module.link_libc = true;
        b.step("build-pdf-ocr-comparison", "Build Gemma4 versus Apple Vision corpus benchmark").dependOn(&b.addInstallArtifact(pdf_ocr_bench, .{}).step);
    }

    const pdf_module = inference_internal_mod.import_table.get("antfly_pdf").?;
    const gemma4_pdf_bench = b.addExecutable(.{ .name = "antfly-gemma4-pdf-bench", .root_module = b.createModule(.{ .root_source_file = b.path("src/bench/gemma4_pdf.zig"), .target = target, .optimize = optimize }) });
    gemma4_pdf_bench.root_module.addImport("build_options", build_options_mod);
    gemma4_pdf_bench.root_module.addImport("inference_internal", inference_internal_mod);
    gemma4_pdf_bench.root_module.addImport("antfly_pdf", pdf_module);
    runtime_graph.identities.addImports(gemma4_pdf_bench.root_module);
    gemma4_pdf_bench.root_module.link_libc = true;
    if (enable_metal and target.result.os.tag == .macos) {
        addMacosSdkPaths(b, gemma4_pdf_bench.root_module, target);
        gemma4_pdf_bench.root_module.linkFramework("Foundation", .{});
        gemma4_pdf_bench.root_module.linkFramework("Metal", .{});
        gemma4_pdf_bench.root_module.addCSourceFile(.{ .file = b.path("src/bench/pdf_gpu.m"), .flags = &.{"-fobjc-arc"} });
    }
    const pdf_gpu_test_module = b.createModule(.{ .root_source_file = b.path("src/bench/pdf_gpu.zig"), .target = target, .optimize = optimize });
    pdf_gpu_test_module.addImport("antfly_pdf", pdf_module);
    pdf_gpu_test_module.addImport("build_options", build_options_mod);
    pdf_gpu_test_module.link_libc = true;
    if (enable_metal and target.result.os.tag == .macos) {
        addMacosSdkPaths(b, pdf_gpu_test_module, target);
        pdf_gpu_test_module.linkFramework("Foundation", .{});
        pdf_gpu_test_module.linkFramework("Metal", .{});
        pdf_gpu_test_module.addCSourceFile(.{ .file = b.path("src/bench/pdf_gpu.m"), .flags = &.{"-fobjc-arc"} });
    }
    const pdf_gpu_tests = b.addTest(.{ .root_module = pdf_gpu_test_module });
    b.step("pdf-gpu-test", "Validate prototype eligibility and GPU/native pixel parity").dependOn(&b.addRunArtifact(pdf_gpu_tests).step);
    const install_gemma4_pdf_bench = b.addInstallArtifact(gemma4_pdf_bench, .{});
    b.step("build-gemma4-pdf-bench", "Build the real-PDF Gemma4 benchmark and Metal painter prototype").dependOn(&install_gemma4_pdf_bench.step);
    const run_gemma4_pdf_bench = b.addRunArtifact(gemma4_pdf_bench);
    run_gemma4_pdf_bench.addPassthruArgs();
    b.step("bench-gemma4-pdf", "Compare CPU/GPU page painting and resident Gemma4 embedding").dependOn(&run_gemma4_pdf_bench.step);

    const embeddinggemma2_attention_check = b.addExecutable(.{
        .name = "antfly-embeddinggemma2-attention-check",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/embeddinggemma2_attention.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    embeddinggemma2_attention_check.root_module.addImport("build_options", build_options_mod);
    embeddinggemma2_attention_check.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(embeddinggemma2_attention_check.root_module);
    embeddinggemma2_attention_check.root_module.link_libc = true;
    const install_embeddinggemma2_attention_check = b.addInstallArtifact(embeddinggemma2_attention_check, .{});
    b.step("build-embeddinggemma2-attention-check", "Build independent sampled 8K attention parity checks").dependOn(&install_embeddinggemma2_attention_check.step);
    const run_embeddinggemma2_attention_check = b.addRunArtifact(embeddinggemma2_attention_check);
    run_embeddinggemma2_attention_check.addPassthruArgs();
    b.step("check-embeddinggemma2-attention", "Check full 8K attention against independently computed F64 rows").dependOn(&run_embeddinggemma2_attention_check.step);

    const metal_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-metal-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/metal_q4_0_linear.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    metal_bench_exe.root_module.addImport("build_options", build_options_mod);
    metal_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(metal_bench_exe.root_module);
    // inference_internal already owns the native backend links. Configuring
    // Metal again here compiles metal_kernels.m twice into this executable.
    metal_bench_exe.root_module.link_libc = true;
    const run_metal_bench = b.addRunArtifact(metal_bench_exe);
    run_metal_bench.addPassthruArgs();
    const metal_bench_step = b.step(
        "inference-metal-bench",
        "Run the focused Metal kernel benchmark; pass --mode and shape filters after --",
    );
    metal_bench_step.dependOn(&run_metal_bench.step);

    const q4_mm_aligned_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mm_aligned_route_check.addArgs(&.{ "--mode", "linear", "--rows", "32", "--in", "2560", "--out", "4096", "--warmup", "1", "--iters", "1", "--expect-q4-route", "aligned", "--expect-output-hash", "cdaed85c5db03f09" });
    const q4_mm_aligned_tail_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mm_aligned_tail_route_check.addArgs(&.{ "--mode", "linear", "--rows", "31", "--in", "2560", "--out", "512", "--warmup", "1", "--iters", "1", "--expect-q4-route", "aligned-tail", "--expect-output-hash", "eb66cbc058bfed68" });
    q4_mm_aligned_tail_route_check.step.dependOn(&q4_mm_aligned_route_check.step);
    // Pin the aligned-tail oracle even on devices with Metal 4 TensorOps.
    // The packed projection check exercises the default tiled route.
    const q4_mm_ragged_tail_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mm_ragged_tail_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_TILED_PROJECTION", "1");
    q4_mm_ragged_tail_route_check.addArgs(&.{ "--mode", "linear", "--rows", "2003", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-route", "aligned-tail", "--expect-output-hash", "96347637560a304a" });
    q4_mm_ragged_tail_route_check.step.dependOn(&q4_mm_aligned_tail_route_check.step);
    const q4_mm_ragged_tail_down_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mm_ragged_tail_down_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_TILED_PROJECTION", "1");
    q4_mm_ragged_tail_down_route_check.addArgs(&.{ "--mode", "linear", "--rows", "2003", "--in", "10240", "--out", "2560", "--warmup", "1", "--iters", "1", "--expect-q4-route", "aligned-tail", "--expect-output-hash", "56067182fae278a" });
    q4_mm_ragged_tail_down_route_check.step.dependOn(&q4_mm_ragged_tail_route_check.step);
    const q4_mm_unrolled_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mm_unrolled_route_check.addArgs(&.{ "--mode", "linear", "--rows", "32", "--in", "2048", "--out", "2560", "--warmup", "1", "--iters", "1", "--expect-q4-route", "unrolled", "--expect-output-hash", "cb1571d002d961f3" });
    q4_mm_unrolled_route_check.step.dependOn(&q4_mm_ragged_tail_down_route_check.step);
    const q4_mm_route_check_step = b.step(
        "test-metal-q4-0-mm-routes",
        "Run on-device assertions for aligned, ragged-tail, and unrolled Q4_0 MM routes",
    );
    q4_mm_route_check_step.dependOn(&q4_mm_unrolled_route_check.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&q4_mm_unrolled_route_check.step);
    }

    const q4_mmv_nr4_nsg2_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_nr4_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr4-nsg2");
    q4_mmv_nr4_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_nr4_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_nr4_nsg2_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr4-nsg2", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    const q4_mmv_nr8_nsg2_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_nr8_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr8-nsg2");
    q4_mmv_nr8_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_nr8_nsg2_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_nr8_nsg2_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr8-nsg2", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    q4_mmv_nr8_nsg2_route_check.step.dependOn(&q4_mmv_nr4_nsg2_route_check.step);
    const q4_mmv_nr4_nsg4_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_nr4_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr4-nsg4");
    q4_mmv_nr4_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_nr4_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_nr4_nsg4_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr4-nsg4", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    q4_mmv_nr4_nsg4_route_check.step.dependOn(&q4_mmv_nr8_nsg2_route_check.step);
    const q4_mmv_nr8_nsg4_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_nr8_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr8-nsg4");
    q4_mmv_nr8_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_nr8_nsg4_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_nr8_nsg4_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr8-nsg4", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    q4_mmv_nr8_nsg4_route_check.step.dependOn(&q4_mmv_nr4_nsg4_route_check.step);
    const q4_mmv_auto_gate_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_auto_gate_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "auto");
    q4_mmv_auto_gate_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_auto_gate_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_auto_gate_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-auto", "--expect-output-hash", "b4826b6e363a4695" });
    q4_mmv_auto_gate_route_check.step.dependOn(&q4_mmv_nr8_nsg4_route_check.step);
    const q4_mmv_auto_down_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_auto_down_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "auto");
    q4_mmv_auto_down_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_auto_down_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_auto_down_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "10240", "--out", "2560", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-auto", "--expect-output-hash", "2b8a37cc63efcfec" });
    q4_mmv_auto_down_route_check.step.dependOn(&q4_mmv_auto_gate_route_check.step);
    const q4_mmv_kill_switch_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_kill_switch_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr8-nsg4");
    q4_mmv_kill_switch_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "1");
    q4_mmv_kill_switch_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_kill_switch_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr4-nsg2", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    q4_mmv_kill_switch_route_check.step.dependOn(&q4_mmv_auto_down_route_check.step);
    const q4_mmv_fallback_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_fallback_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "nr4-nsg4");
    q4_mmv_fallback_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_fallback_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "1");
    q4_mmv_fallback_route_check.addArgs(&.{ "--mode", "linear", "--rows", "1", "--in", "256", "--out", "256", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr8-nsg2", "--expect-q4-mmv-fallbacks", "1", "--expect-output-hash", "72bd43f1b2aa7f8e" });
    q4_mmv_fallback_route_check.step.dependOn(&q4_mmv_kill_switch_route_check.step);
    const q4_mmv_ffn_workload_route_check = b.addRunArtifact(metal_bench_exe);
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_VARIANT", "auto");
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_FFN_GATE_UP_VARIANT", "nr8-nsg4");
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_MMV_FFN_DOWN_VARIANT", "nr8-nsg4");
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_MMV_PORTFOLIO", "0");
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_SMALL_REDUCE", "0");
    q4_mmv_ffn_workload_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_PAIR_ACTIVATION_FUSION", "1");
    q4_mmv_ffn_workload_route_check.addArgs(&.{ "--mode", "ffn", "--rows", "1", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-mmv-variant", "nr8-nsg4", "--expect-output-hash", "5ec3b176f182de" });
    q4_mmv_ffn_workload_route_check.step.dependOn(&q4_mmv_fallback_route_check.step);
    const q4_mmv_route_check_step = b.step(
        "test-metal-q4-0-mmv-routes",
        "Run on-device assertions for the Q4_0 row-one MMV portfolio, workload policy, kill switch, and fallback",
    );
    q4_mmv_route_check_step.dependOn(&q4_mmv_ffn_workload_route_check.step);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(&q4_mmv_ffn_workload_route_check.step);
    }

    const q4_pair_mmv_variants = [_]struct { name: []const u8, hash: []const u8 }{
        .{ .name = "nr4-nsg2", .hash = "578c27c76c7b17d5" },
        .{ .name = "nr8-nsg2", .hash = "578c27c76c7b17d5" },
        .{ .name = "nr4-nsg4", .hash = "578c27c76c7b17d5" },
        .{ .name = "nr8-nsg4", .hash = "578c27c76c7b17d5" },
    };
    var q4_pair_route_tail: *std.Build.Step = undefined;
    for (q4_pair_mmv_variants, 0..) |variant, variant_index| {
        const check = b.addRunArtifact(metal_bench_exe);
        check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_Q4_0_PAIR_ACTIVATION_FUSION", "1");
        check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_PAIR_ACTIVATION_FUSION", "0");
        check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_PAIR_ACTIVATION_MMV_VARIANT", variant.name);
        check.addArg("--skip-unless-apple-simdgroup");
        check.addArgs(&.{ "--mode", "ffn", "--rows", "1", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-pair-mmv-variant", variant.name, "--expect-output-hash", variant.hash });
        if (variant_index != 0) check.step.dependOn(q4_pair_route_tail);
        q4_pair_route_tail = &check.step;
    }
    const q4_pair_mmv_auto_route_check = b.addRunArtifact(metal_bench_exe);
    q4_pair_mmv_auto_route_check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_Q4_0_PAIR_ACTIVATION_FUSION", "1");
    q4_pair_mmv_auto_route_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_PAIR_ACTIVATION_FUSION", "0");
    q4_pair_mmv_auto_route_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_PAIR_ACTIVATION_MMV_VARIANT", "auto");
    q4_pair_mmv_auto_route_check.addArg("--skip-unless-apple-simdgroup");
    q4_pair_mmv_auto_route_check.addArgs(&.{ "--mode", "ffn", "--rows", "1", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-pair-mmv-variant", "nr4-nsg2", "--expect-output-hash", "578c27c76c7b17d5" });
    q4_pair_mmv_auto_route_check.step.dependOn(q4_pair_route_tail);

    const q4_pair_mmv_kill_switch_check = b.addRunArtifact(metal_bench_exe);
    q4_pair_mmv_kill_switch_check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_Q4_0_PAIR_ACTIVATION_FUSION", "1");
    q4_pair_mmv_kill_switch_check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_PAIR_ACTIVATION_FUSION", "1");
    q4_pair_mmv_kill_switch_check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_PAIR_ACTIVATION_MMV_VARIANT", "nr8-nsg2");
    q4_pair_mmv_kill_switch_check.addArg("--skip-unless-apple-simdgroup");
    q4_pair_mmv_kill_switch_check.addArgs(&.{ "--mode", "ffn", "--rows", "1", "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-output-hash", "5ec3b176f182de" });
    q4_pair_mmv_kill_switch_check.step.dependOn(&q4_pair_mmv_auto_route_check.step);

    const q4_pair_mm_cases = [_]struct { variant: []const u8, rows: []const u8, route: []const u8, hash: []const u8 }{
        .{ .variant = "m32-n64", .rows = "32", .route = "m32-n64-aligned", .hash = "4adc384530e4faa3" },
        .{ .variant = "m32-n32", .rows = "32", .route = "m32-n32-aligned", .hash = "4adc384530e4faa3" },
        .{ .variant = "m32-n64", .rows = "31", .route = "m32-n64-tail", .hash = "b14573b8a0ef3073" },
        .{ .variant = "m32-n32", .rows = "31", .route = "m32-n32-tail", .hash = "b14573b8a0ef3073" },
        .{ .variant = "m32-n64", .rows = "2003", .route = "m32-n64-tail", .hash = "27483fa90beee10c" },
    };
    q4_pair_route_tail = &q4_pair_mmv_kill_switch_check.step;
    for (q4_pair_mm_cases) |case| {
        const check = b.addRunArtifact(metal_bench_exe);
        check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_Q4_0_PAIR_ACTIVATION_MM", "1");
        check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_Q4_0_PAIR_ACTIVATION_MM", "0");
        check.setEnvironmentVariable("ANTFLY_METAL_Q4_0_PAIR_ACTIVATION_MM_VARIANT", case.variant);
        check.addArg("--skip-unless-apple-simdgroup");
        check.addArgs(&.{ "--mode", "ffn", "--rows", case.rows, "--in", "2560", "--out", "10240", "--warmup", "1", "--iters", "1", "--expect-q4-pair-mm-route", case.route, "--expect-output-hash", case.hash });
        check.step.dependOn(q4_pair_route_tail);
        q4_pair_route_tail = &check.step;
    }
    const q4_pair_route_check_step = b.step(
        "test-metal-q4-0-pair-activation-routes",
        "Run exact-output Metal assertions for the Apple SIMD-group Q4_0 pair activation portfolios",
    );
    q4_pair_route_check_step.dependOn(q4_pair_route_tail);
    if (target.result.os.tag == .macos and targetRunsOnBuildHost(b, target)) {
        quant_kernel_metal_local_check_step.dependOn(q4_pair_route_tail);
    }

    // Focused E2B prefill qualification suite. It remains a separate local
    // check because it allocates production-sized Q4_0 weights. Verify the
    // qualified routes against their independently disabled baselines.
    const e2b_q4_mm_cases = [_]struct { rows: []const u8, in_dim: []const u8, out_dim: []const u8, route: []const u8 }{
        .{ .rows = "32", .in_dim = "1536", .out_dim = "6144", .route = "aligned" },
        .{ .rows = "31", .in_dim = "1536", .out_dim = "12288", .route = "aligned-tail" },
        .{ .rows = "32", .in_dim = "12288", .out_dim = "1536", .route = "aligned" },
        .{ .rows = "31", .in_dim = "6144", .out_dim = "1536", .route = "aligned-tail" },
    };
    var e2b_prefill_route_tail: ?*std.Build.Step = null;
    for (e2b_q4_mm_cases) |case| {
        const check = b.addRunArtifact(metal_bench_exe);
        check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_E2B_Q4_0_MM_SG_ALIGNED", "1");
        check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_E2B_Q4_0_MM_SG_ALIGNED", "0");
        check.addArg("--skip-unless-apple-simdgroup");
        check.addArgs(&.{ "--mode", "linear", "--rows", case.rows, "--in", case.in_dim, "--out", case.out_dim, "--warmup", "1", "--iters", "3", "--compare-q4-e2b-disabled-baseline", "--expect-q4-route", case.route });
        if (e2b_prefill_route_tail) |tail| check.step.dependOn(tail);
        e2b_prefill_route_tail = &check.step;
    }
    const e2b_q4_pair_cases = [_]struct { rows: []const u8, out_dim: []const u8, route: []const u8 }{
        .{ .rows = "32", .out_dim = "6144", .route = "m32-n64-aligned" },
        .{ .rows = "31", .out_dim = "6144", .route = "m32-n64-tail" },
        .{ .rows = "32", .out_dim = "12288", .route = "m32-n64-aligned" },
        .{ .rows = "31", .out_dim = "12288", .route = "m32-n64-tail" },
    };
    for (e2b_q4_pair_cases) |case| {
        const check = b.addRunArtifact(metal_bench_exe);
        check.setEnvironmentVariable("ANTFLY_METAL_ENABLE_E2B_Q4_0_PAIR_ACTIVATION_MM", "1");
        check.setEnvironmentVariable("ANTFLY_METAL_DISABLE_E2B_Q4_0_PAIR_ACTIVATION_MM", "0");
        check.addArg("--skip-unless-apple-simdgroup");
        check.addArgs(&.{ "--mode", "ffn", "--rows", case.rows, "--in", "1536", "--out", case.out_dim, "--warmup", "1", "--iters", "3", "--compare-q4-e2b-disabled-baseline", "--expect-q4-pair-mm-route", case.route });
        if (e2b_prefill_route_tail) |tail| check.step.dependOn(tail);
        e2b_prefill_route_tail = &check.step;
    }
    const e2b_prefill_route_check_step = b.step(
        "bench-metal-gemma4-e2b-prefill-routes",
        "Run E2B Q4_0 aligned linear and fused FFN prefill route qualification on Apple SIMD-group devices",
    );
    e2b_prefill_route_check_step.dependOn(e2b_prefill_route_tail.?);

    workflows_benches.addCudaFlashPrefill(workflow_ctx);
    workflows_benches.addPagedAttention(workflow_ctx);
    if (workflow_ctx.backend.enable_cuda) workflows_benches.addPlanInference(workflow_ctx);

    const turboquant_distortion_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-turboquant-distortion-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/turboquant_distortion_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_turboquant_distortion_bench = b.addRunArtifact(turboquant_distortion_bench_exe);
    run_turboquant_distortion_bench.addPassthruArgs();
    const turboquant_distortion_bench_step = b.step("bench-turboquant-distortion", "Run TurboQuant dot-product distortion benchmark");
    turboquant_distortion_bench_step.dependOn(&run_turboquant_distortion_bench.step);

    workflows_benches.addTrainingAndLinalg(workflow_ctx);

    const clipclap_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-clipclap-kernels-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/clipclap_kernels_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    clipclap_bench_exe.root_module.addImport("build_options", build_options_mod);
    clipclap_bench_exe.root_module.addImport("antfly_platform", configured_platform_mod);
    clipclap_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    clipclap_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    if (enable_system_blas) {
        configureSystemBlas(b, clipclap_bench_exe.root_module, target, blas_root);
    }
    clipclap_bench_exe.root_module.link_libc = true;
    const run_clipclap_bench = b.addRunArtifact(clipclap_bench_exe);
    run_clipclap_bench.addPassthruArgs();
    const clipclap_bench_step = b.step("bench-clipclap-kernels", "Run the CLIPCLAP native kernel microbenchmark (baseline vs optimized)");
    clipclap_bench_step.dependOn(&run_clipclap_bench.step);

    // GLiNER2 end-to-end native bench: random weights, real eager forward.
    workflows_benches.addGliner(workflow_ctx);
    workflows_tests.addGliner25Trained(workflow_ctx, workflows_benches.addGliner25(workflow_ctx));

    const gliner2_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-gliner2-e2e-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/gliner2_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    gliner2_e2e_bench_exe.root_module.addImport("build_options", build_options_mod);
    gliner2_e2e_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| gliner2_e2e_bench_exe.root_module.addImport("pjrt", pjrt);
    gliner2_e2e_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    gliner2_e2e_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    gliner2_e2e_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    gliner2_e2e_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    gliner2_e2e_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    gliner2_e2e_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    gliner2_e2e_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    gliner2_e2e_bench_exe.root_module.addImport("onnx_data", onnx.data);
    gliner2_e2e_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(gliner2_e2e_bench_exe.root_module);
    gliner2_e2e_bench_exe.root_module.link_libc = true;
    b.step("bench-gliner2-e2e-build", "Build the GLiNER2 end-to-end benchmark").dependOn(&b.addInstallArtifact(gliner2_e2e_bench_exe, .{}).step);
    const run_gliner2_e2e_bench = b.addRunArtifact(gliner2_e2e_bench_exe);
    run_gliner2_e2e_bench.addPassthruArgs();
    const gliner2_e2e_bench_step = b.step("bench-gliner2-e2e", "Run real-bundle GLiNER2 recognition E2E benchmarks");
    gliner2_e2e_bench_step.dependOn(&run_gliner2_e2e_bench.step);

    const clipclap_native_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-clipclap-native-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/clipclap_native.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    clipclap_native_bench_exe.root_module.addImport("build_options", build_options_mod);
    clipclap_native_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| clipclap_native_bench_exe.root_module.addImport("pjrt", pjrt);
    clipclap_native_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    clipclap_native_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    clipclap_native_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    clipclap_native_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    clipclap_native_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    clipclap_native_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    clipclap_native_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    clipclap_native_bench_exe.root_module.addImport("onnx_data", onnx.data);
    clipclap_native_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(clipclap_native_bench_exe.root_module);
    // inference_internal already owns the Metal source and frameworks.
    configureNativeTool(b, clipclap_native_bench_exe, target, enable_system_blas, blas_root, false);
    const run_clipclap_native_bench = b.addRunArtifact(clipclap_native_bench_exe);
    run_clipclap_native_bench.addPassthruArgs();
    const clipclap_native_bench_step = b.step("bench-clipclap-native", "Run end-to-end CLIP/CLAP native encoder benches with random quantized weights");
    clipclap_native_bench_step.dependOn(&run_clipclap_native_bench.step);

    const clipclap_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-clipclap-e2e-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/clipclap_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    clipclap_e2e_bench_exe.root_module.addImport("build_options", build_options_mod);
    clipclap_e2e_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| clipclap_e2e_bench_exe.root_module.addImport("pjrt", pjrt);
    clipclap_e2e_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    clipclap_e2e_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    clipclap_e2e_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    clipclap_e2e_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    clipclap_e2e_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    clipclap_e2e_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    clipclap_e2e_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    clipclap_e2e_bench_exe.root_module.addImport("onnx_data", onnx.data);
    clipclap_e2e_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(clipclap_e2e_bench_exe.root_module);
    // inference_internal already owns the Metal source and frameworks.
    configureNativeTool(b, clipclap_e2e_bench_exe, target, enable_system_blas, blas_root, false);
    const run_clipclap_e2e_bench = b.addRunArtifact(clipclap_e2e_bench_exe);
    run_clipclap_e2e_bench.addPassthruArgs();
    const clipclap_e2e_bench_step = b.step("bench-clipclap-e2e", "Run real-bundle CLIP/CLAP embedding E2E benchmarks");
    clipclap_e2e_bench_step.dependOn(&run_clipclap_e2e_bench.step);

    const bge_benchmark = workflows_benches.createBge(workflow_ctx);
    const bge_m3_e2e_bench_exe = bge_benchmark.bge_m3_e2e_bench_exe;

    const run_bge_m3_e2e_bench = b.addRunArtifact(bge_m3_e2e_bench_exe);
    run_bge_m3_e2e_bench.addPassthruArgs();
    const bge_m3_e2e_bench_step = b.step("bench-bge-m3-e2e", "Run node-request and pretokenized BGE-M3 encoder benchmarks");
    bge_m3_e2e_bench_step.dependOn(&run_bge_m3_e2e_bench.step);

    const qwen3_embedding_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-qwen3-embedding-e2e-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/qwen3_embedding_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    qwen3_embedding_e2e_bench_exe.root_module.addImport("build_options", build_options_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| qwen3_embedding_e2e_bench_exe.root_module.addImport("pjrt", pjrt);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("onnx_data", onnx.data);
    qwen3_embedding_e2e_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(qwen3_embedding_e2e_bench_exe.root_module);
    // inference_internal already owns the Metal source and frameworks.
    configureNativeTool(b, qwen3_embedding_e2e_bench_exe, target, enable_system_blas, blas_root, false);
    const run_qwen3_embedding_e2e_bench = b.addRunArtifact(qwen3_embedding_e2e_bench_exe);
    run_qwen3_embedding_e2e_bench.addPassthruArgs();
    const qwen3_embedding_e2e_bench_step = b.step("bench-qwen3-embedding-e2e", "Run pretokenized Qwen3-Embedding encoder E2E benchmarks");
    qwen3_embedding_e2e_bench_step.dependOn(&run_qwen3_embedding_e2e_bench.step);

    const glide_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-glide-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/glide_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    glide_bench_exe.root_module.addImport("build_options", build_options_mod);
    glide_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| glide_bench_exe.root_module.addImport("pjrt", pjrt);
    glide_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    glide_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    glide_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    glide_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    glide_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    glide_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    glide_bench_exe.root_module.addImport("onnx_data", onnx.data);
    glide_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(glide_bench_exe.root_module);
    configureNativeTool(b, glide_bench_exe, target, enable_system_blas, blas_root, false);
    const install_glide_bench = b.addInstallArtifact(glide_bench_exe, .{});
    glide_bench_exe.root_module.strip = strip;
    const glide_bench_install_step = b.step("glide-bench", "Build the GLiDE parity/throughput benchmark");
    glide_bench_install_step.dependOn(&install_glide_bench.step);
    const run_glide_bench = b.addRunArtifact(glide_bench_exe);
    run_glide_bench.addPassthruArgs();
    const glide_bench_step = b.step("bench-glide", "Run GLiDE decision backbone parity/throughput benchmark over a reference fixture");
    glide_bench_step.dependOn(&run_glide_bench.step);
    // The real-checkpoint parity test links the complete session loader.
    // Keep it out of the smaller operator regression test closure.
    inline for (.{
        .{ "glide-cuda", "GLiDE CUDA", 9, "Run focused GLiDE CUDA qualification and operator regressions" },
        .{ "decider-cuda", "Decider CUDA", 12, "Check Perplexity Decider CUDA against an upstream text fixture" },
        .{ "decider-metal", "Decider Metal", 12, "Check Perplexity Decider on Metal against an upstream text fixture" },
        .{ "lightonocr3", "LightOnOCR3", 12, "Check the LightOnOCR-3 tower, reader and plan paths (build with install-test-lightonocr3, run under the GPU lock)" },
    }) |suite| {
        const cuda_tests = b.addTest(.{
            .name = suite[0] ++ "-tests",
            .max_rss = suite[2] * 1024 * 1024 * 1024,
            .filters = if (std.mem.eql(u8, suite[0], "glide-cuda"))
                &.{ suite[1], "CUDA gated projection", "cuDNN dense grouped text attention" }
            else if (std.mem.eql(u8, suite[0], "decider-metal"))
                &.{ suite[1], "Metal packed depthwise gated delta" }
            else if (std.mem.eql(u8, suite[0], "lightonocr3"))
                &.{ suite[1], "Qwen3-VL", "media residency Qwen3 VL", "plan compute", "a plan segment", "PlannedBatch", "Qwen 3.5 decode RoPE" }
            else
                &.{suite[1]},
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/test_glide_cuda.zig"),
                .target = target,
                .optimize = optimize,
                .link_libc = true,
            }),
        });
        var imports = inference_internal_mod.import_table.iterator();
        cuda_tests.root_module.strip = strip;
        while (imports.next()) |entry|
            cuda_tests.root_module.addImport(entry.key_ptr.*, entry.value_ptr.*);
        configureNativeTool(b, cuda_tests, target, enable_system_blas, blas_root, false);
        b.step("test-" ++ suite[0], suite[3]).dependOn(&b.addRunArtifact(cuda_tests).step);
        // Build without running, for a run under a host's GPU lock.
        b.step("install-test-" ++ suite[0], "Install the " ++ suite[1] ++ " test binary").dependOn(&b.addInstallArtifact(cuda_tests, .{}).step);
    }
    // GLiDE config, prompt, token-wrap and public-contract tests without the
    // model runtime. ANTFLY_GLIDE_REFERENCE enables reference prompt/id parity.
    const glide_tests = b.addTest(.{
        .filters = &.{ "models.glide.test.", "finetune.glide_merge.test.", "architectures.glide_residual.test.", "pipelines.glide_prompt.test.", "pipelines.glide_parity_test.test." },
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/test_glide.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    glide_tests.root_module.addImport("inference_tokenizer", inference_tokenizer_mod);
    glide_tests.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    glide_tests.root_module.addImport("antfly_platform", configured_platform_mod);
    glide_tests.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    glide_tests.root_module.addImport("antfly_runtime_abi", runtime_graph.runtime_abi_mod);
    glide_tests.root_module.addImport("antfly_document_runs", runtime_graph.document_runs_mod);
    glide_tests.root_module.addImport("antfly_decisions", b.modules.get("antfly_decisions").?);
    b.step("test-glide", "Run GLiDE prompt/token parity and decision contract tests").dependOn(&b.addRunArtifact(glide_tests).step);

    const nomic_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-nomic-e2e-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/nomic_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    nomic_e2e_bench_exe.root_module.addImport("build_options", build_options_mod);
    nomic_e2e_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| nomic_e2e_bench_exe.root_module.addImport("pjrt", pjrt);
    nomic_e2e_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    nomic_e2e_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    nomic_e2e_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    nomic_e2e_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    nomic_e2e_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    nomic_e2e_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    nomic_e2e_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    nomic_e2e_bench_exe.root_module.addImport("onnx_data", onnx.data);
    nomic_e2e_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(nomic_e2e_bench_exe.root_module);
    // inference_internal already owns the Metal source and frameworks.
    configureNativeTool(b, nomic_e2e_bench_exe, target, enable_system_blas, blas_root, false);
    const run_nomic_e2e_bench = b.addRunArtifact(nomic_e2e_bench_exe);
    run_nomic_e2e_bench.addPassthruArgs();
    const nomic_e2e_bench_step = b.step("bench-nomic-e2e", "Run pretokenized Nomic v1.5 encoder E2E benchmarks");
    nomic_e2e_bench_step.dependOn(&run_nomic_e2e_bench.step);

    const reranker_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-reranker-e2e-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/reranker_bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    reranker_e2e_bench_exe.root_module.addImport("build_options", build_options_mod);
    reranker_e2e_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| reranker_e2e_bench_exe.root_module.addImport("pjrt", pjrt);
    reranker_e2e_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    reranker_e2e_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    reranker_e2e_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    reranker_e2e_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    reranker_e2e_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    reranker_e2e_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    reranker_e2e_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    reranker_e2e_bench_exe.root_module.addImport("onnx_data", onnx.data);
    reranker_e2e_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(reranker_e2e_bench_exe.root_module);
    reranker_e2e_bench_exe.root_module.link_libc = true;
    const run_reranker_e2e_bench = b.addRunArtifact(reranker_e2e_bench_exe);
    run_reranker_e2e_bench.addPassthruArgs();
    const reranker_e2e_bench_step = b.step("bench-reranker-e2e", "Run real-bundle text reranker E2E benchmarks");
    reranker_e2e_bench_step.dependOn(&run_reranker_e2e_bench.step);

    const unified_execution_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-unified-execution-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/unified_execution.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    unified_execution_bench_exe.root_module.addImport("build_options", build_options_mod);
    unified_execution_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| unified_execution_bench_exe.root_module.addImport("pjrt", pjrt);
    unified_execution_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    unified_execution_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    unified_execution_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    unified_execution_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    unified_execution_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    unified_execution_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    unified_execution_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    unified_execution_bench_exe.root_module.addImport("onnx_data", onnx.data);
    unified_execution_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(unified_execution_bench_exe.root_module);
    unified_execution_bench_exe.root_module.link_libc = true;
    b.step("build-unified-execution-bench", "Install the reproducible inference acceptance benchmark").dependOn(&b.addInstallArtifact(unified_execution_bench_exe, .{}).step);
    const run_unified_execution_bench = b.addRunArtifact(unified_execution_bench_exe);
    run_unified_execution_bench.addPassthruArgs();
    const unified_execution_bench_step = b.step("bench-unified-execution", "Run pretokenized encoder correctness and performance acceptance workloads");
    unified_execution_bench_step.dependOn(&run_unified_execution_bench.step);

    const quant_recipe_bench = b.addExecutable(.{
        .name = "antfly-quant-recipe-bench",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/bench_quant_recipe.zig"), .target = target, .optimize = .ReleaseFast }),
    });
    b.step("bench-quant-recipes", "Compare shared SIMD decoding with the frozen scalar decoder").dependOn(&b.addRunArtifact(quant_recipe_bench).step);
    const quant_recipe_fixtures = b.addExecutable(.{
        .name = "antfly-quant-recipe-fixtures",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/quant_recipe_conformance.zig"), .target = b.graph.host, .optimize = .ReleaseFast }),
    });
    quant_recipe_fixtures.root_module.addImport("antfly_tile", host_fast_tile_mod);
    const emit_quant_recipe_fixtures = b.addRunArtifact(quant_recipe_fixtures);
    const quant_recipe_cpp = emit_quant_recipe_fixtures.addOutputFileArg("quant_recipes.cpp");
    const quant_recipe_host_check = b.addExecutable(.{
        .name = "antfly-quant-recipe-host-check",
        .root_module = b.createModule(.{ .target = b.graph.host, .optimize = .ReleaseFast, .link_libc = true }),
    });
    quant_recipe_host_check.root_module.addCSourceFile(.{ .file = quant_recipe_cpp, .flags = &.{ "-std=c++17", "-ffp-contract=off" } });
    b.step("quant-recipe-cuda-host-conformance", "Compile CUDA recipe syntax and compare all formats with the independent GGUF oracle on the host").dependOn(&b.addRunArtifact(quant_recipe_host_check).step);

    const recipe_cuda_fixtures = b.addExecutable(.{
        .name = "antfly-kernel-recipe-cuda-fixtures",
        .root_module = b.createModule(.{ .root_source_file = b.path("src/kernel_recipe_cuda_conformance.zig"), .target = b.graph.host, .optimize = .ReleaseFast }),
    });
    recipe_cuda_fixtures.root_module.addImport("antfly_tile", host_fast_tile_mod);
    const emit_recipe_cuda = b.addRunArtifact(recipe_cuda_fixtures);
    const recipe_cuda_source = emit_recipe_cuda.addOutputFileArg("kernel_recipes.cu");
    const recipe_cuda_source_step = b.step("kernel-recipe-cuda-source", "Generate model-free NVIDIA device conformance source");
    recipe_cuda_source_step.dependOn(&emit_recipe_cuda.step);
    const recipe_cuda_device_step = b.step("kernel-recipe-cuda-conformance", "Compile with nvcc and validate recipes and warp reductions on an NVIDIA device");
    // Resolve nvcc only when this developer target runs, preserving configure
    // caching and allowing source generation on machines without the toolkit.
    const compile_recipe_cuda = std.Build.Step.Run.create(b, "compile CUDA recipe conformance");
    compile_recipe_cuda.has_side_effects = true; // -arch=native observes the installed GPU.
    compile_recipe_cuda.addFileArg(b.findProgramLazy(.{ .names = &.{"nvcc"} }));
    // Scalar operation-tree conformance deliberately disables contraction;
    // production kernel timing retains its normal flags.
    compile_recipe_cuda.addArgs(&.{ "-x", "cu", "-std=c++17", "-arch=native", "--fmad=false", "-ftz=false" });
    compile_recipe_cuda.addFileArg(recipe_cuda_source);
    compile_recipe_cuda.addArg("-o");
    const recipe_cuda_binary = compile_recipe_cuda.addOutputFileArg("kernel-recipe-cuda-conformance");
    const run_recipe_cuda = std.Build.Step.Run.create(b, "run CUDA recipe conformance");
    run_recipe_cuda.addFileArg(recipe_cuda_binary);
    run_recipe_cuda.has_side_effects = true;
    recipe_cuda_device_step.dependOn(&run_recipe_cuda.step);

    const unified_fixtures_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-unified-fixtures-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/unified_fixtures.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    unified_fixtures_bench_exe.root_module.addImport("build_options", build_options_mod);
    unified_fixtures_bench_exe.root_module.addImport("ml", ml_mod);
    if (pjrt_mod) |pjrt| unified_fixtures_bench_exe.root_module.addImport("pjrt", pjrt);
    unified_fixtures_bench_exe.root_module.addImport("inference_linalg", inference_linalg_mod);
    unified_fixtures_bench_exe.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    unified_fixtures_bench_exe.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    unified_fixtures_bench_exe.root_module.addImport("antfly_image", antfly_image_mod);
    unified_fixtures_bench_exe.root_module.addImport("inference_audio", inference_audio_mod);
    unified_fixtures_bench_exe.root_module.addImport("protobuf", protobuf_mod);
    unified_fixtures_bench_exe.root_module.addImport("onnx_graph", onnx.graph);
    unified_fixtures_bench_exe.root_module.addImport("onnx_data", onnx.data);
    unified_fixtures_bench_exe.root_module.addImport("inference_internal", inference_internal_mod);
    runtime_graph.identities.addImports(unified_fixtures_bench_exe.root_module);
    unified_fixtures_bench_exe.root_module.link_libc = true;
    const run_unified_fixtures_bench = b.addRunArtifact(unified_fixtures_bench_exe);
    run_unified_fixtures_bench.addPassthruArgs();
    const unified_fixtures_bench_step = b.step("bench-unified-fixtures", "Export equivalent BERT ONNX and GGUF acceptance fixtures");
    unified_fixtures_bench_step.dependOn(&run_unified_fixtures_bench.step);

    workflows_benches.addAudio(workflow_ctx);

    // Tests
    const suite = workflows_tests.create(workflow_ctx);
    const tests = suite.tests;
    const memory_admission_root = b.createModule(.{
        .root_source_file = b.path("src/test_memory_admission.zig"),
        .target = target,
        .optimize = optimize,
    });
    var memory_admission_imports = tests.root_module.import_table.iterator();
    while (memory_admission_imports.next()) |entry| memory_admission_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    memory_admission_root.link_libc = true;
    const memory_admission_tests = b.addTest(.{
        .root_module = memory_admission_root,
        .filters = &.{"admission"},
        .test_runner = .{ .path = b.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    b.step("test-memory-admission", "Run memory-policy, contention and recovery contracts without server discovery").dependOn(&b.addRunArtifact(memory_admission_tests).step);
    b.step("test-embeddinggemma2", "Run the filtered inference suite for EmbeddingGemma 2 qualification").dependOn(&suite.run_tests.step);
    b.step("install-embeddinggemma2-tests", "Install the filtered EmbeddingGemma2 suite for execution on another host").dependOn(&b.addInstallArtifact(tests, .{ .dest_sub_path = "embeddinggemma2-tests" }).step);
    const video_model_root = b.createModule(.{ .root_source_file = b.path("src/inference_internal.zig"), .target = target, .optimize = optimize });
    var video_imports = inference_internal_mod.import_table.iterator();
    while (video_imports.next()) |entry| video_model_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    video_model_root.addImport("inference_internal", video_model_root);
    runtime_build.configureRuntimeLinks(b, video_model_root, target, runtime_config.backend, runtime_config.paths);
    video_model_root.link_libc = runtime_config.backend.link_libc;
    const video_model_tests = b.addTest(.{ .root_module = video_model_root, .filters = &.{ "embeddinggemma2 video", "embeddinggemma2 Metal video", "embeddinggemma2 model VFR", "metal native embeddinggemma2 BF16 and F32 shared" } });
    b.step("check-video-model", "Compile video model qualification for cross-platform checks").dependOn(&video_model_tests.step);
    b.step("install-video-model-tests", "Install native video model policy/lifetime tests for another host").dependOn(&b.addInstallArtifact(video_model_tests, .{ .dest_sub_path = "video-model-tests" }).step);
    const media_chunk_tests = b.addTest(.{ .root_module = video_model_root, .filters = &.{"model aware media"} });
    const media_chunk_step = b.step("test-media-chunking", "Qualify model-aware chunk coverage, source coordinates and cancellation");
    media_chunk_step.dependOn(&b.addRunArtifact(media_chunk_tests).step);
    const chunk_audio_root = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_module_test_root.zig", .{shared_lib_root})), .target = target, .optimize = optimize });
    @import("antfly_media").support.attach(b, chunk_audio_root, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    chunk_audio_root.link_libc = link_libc;
    const chunk_audio_tests = b.addTest(.{ .root_module = chunk_audio_root, .filters = &.{ "bounded audio cancellation", "streaming audio" } });
    const run_chunk_audio_tests = b.addRunArtifact(chunk_audio_tests);
    media_chunk_step.dependOn(&run_chunk_audio_tests.step);
    b.step("test-audio-streaming", "Qualify bounded audio block visitors, clocks and cancellation").dependOn(&run_chunk_audio_tests.step);
    const chunk_planning_tests = b.addTest(.{ .root_module = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/chunker/src/planning.zig", .{shared_lib_root})), .target = target, .optimize = optimize }) });
    media_chunk_step.dependOn(&b.addRunArtifact(chunk_planning_tests).step);
    const chunk_sampling_root = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/video/src/sampling.zig", .{shared_lib_root})), .target = target, .optimize = optimize });
    chunk_sampling_root.addImport("antfly_media", inference_audio_mod.import_table.get("antfly_media").?);
    const chunk_sampling_tests = b.addTest(.{ .root_module = chunk_sampling_root });
    media_chunk_step.dependOn(&b.addRunArtifact(chunk_sampling_tests).step);
    b.step("check-media-chunking", "Compile model-aware media qualification").dependOn(&media_chunk_tests.step);
    const install_media_chunks = b.step("install-media-chunking-tests", "Install portable model-aware media qualification");
    install_media_chunks.dependOn(&b.addInstallArtifact(media_chunk_tests, .{ .dest_sub_path = "media-chunking-tests" }).step);
    install_media_chunks.dependOn(&b.addInstallArtifact(chunk_audio_tests, .{ .dest_sub_path = "media-chunk-audio-tests" }).step);
    install_media_chunks.dependOn(&b.addInstallArtifact(chunk_planning_tests, .{ .dest_sub_path = "media-chunk-planning-tests" }).step);
    install_media_chunks.dependOn(&b.addInstallArtifact(chunk_sampling_tests, .{ .dest_sub_path = "media-chunk-sampling-tests" }).step);
    const qat_tests = b.addTest(.{ .root_module = video_model_root, .filters = &.{ "QAT ", " integration: loss decreases over training steps" } });
    const run_qat = b.addRunArtifact(qat_tests);
    // CUDA availability and ANTFLY_REQUIRE_CUDA_TESTS can change between runs.
    run_qat.has_side_effects = true;
    b.step("test-qat", "Check native graph Q8_0 and Q4_K training, resume and projection exports").dependOn(&run_qat.step);
    // Shot-boundary detection and plan execution: geometry, windowing,
    // timeline and plan tests always run; ONNX parity, plan conformance and
    // accelerated-backend checks run when ANTFLY_TRANSNETV2_MODEL (or the
    // default model path) names the weights.
    const shot_tests = b.addTest(.{ .root_module = video_model_root, .filters = &.{ "transnetv2", "shot detector", "shot timeline", "model aware media video windows close at shot", "plan compute", "diarization plan", "log-mel graph", "parakeet plan", "arena placement", "layout planner", "nemotron3 diarization accelerated", "diarization plan speed", "streamed segments", "streamed diarization", "incremental analysis", "ranged resampling", "row argmax", "whisper decode steps through a plan", "parakeet device TDT decoder", "a write op that still answers bool defers like a void write", "hashOperand recurses into a nested plain struct", "elementView" } });
    const run_shot_tests = b.addRunArtifact(shot_tests);
    run_shot_tests.has_side_effects = true;
    b.step("test-shot-boundaries", "Qualify native shot-boundary detection, windowing and shot-cut chunk placement").dependOn(&run_shot_tests.step);
    b.step("test-plan", "Qualify plan execution: deferred segments, rewrites, guides and memory planning").dependOn(&run_shot_tests.step);
    // Build without running, for a run under a host's GPU lock.
    b.step("install-test-plan", "Install the plan execution test binary as zig-out/bin/plan-tests").dependOn(&b.addInstallArtifact(shot_tests, .{ .dest_sub_path = "plan-tests" }).step);
    const run_video_model_tests = b.addRunArtifact(video_model_tests);
    // Device availability and producer/consumer lifetimes must be checked on
    // each qualification run, even when the executable itself is cached.
    run_video_model_tests.has_side_effects = true;
    b.step("test-video-model", "Qualify video processor, token layout and native/Metal buffer lifetime without checkpoint weights").dependOn(&run_video_model_tests.step);
    const run_cli_tests = suite.run_cli_tests;

    const bge_m3_e2e_bench_tests = bge_benchmark.tests;
    const run_bge_m3_e2e_bench_tests = b.addRunArtifact(bge_m3_e2e_bench_tests);
    const bge_m3_e2e_bench_test_step = b.step(
        "test-bge-m3-e2e-benchmark",
        "Run BGE-M3 benchmark contract tests",
    );
    bge_m3_e2e_bench_test_step.dependOn(&run_bge_m3_e2e_bench_tests.step);

    const cli_test_step = b.step("test-cli", "Run standalone inference CLI and configuration tests");
    cli_test_step.dependOn(&run_cli_tests.step);

    const finetune_ctx = finetune_common.fromWorkflow(workflow_ctx);
    const training_commands = finetune_tools.register(finetune_ctx);
    // Both spellings run the same checkpoint-aware tools. Share compilation
    // and the run node, including passthrough arguments.
    const decision_aliases = .{
        .{ "train-glide", "train-decider", "Train Decider readouts, decoder adapters and vision LoRA on CUDA" },
        .{ "merge-glide", "merge-decider", "Merge a Decider adapter into its base checkpoint on CPU" },
    };
    for (training_commands) |command| {
        inline for (decision_aliases) |alias| {
            if (std.mem.eql(u8, command.executable.name, alias[0]))
                b.step(alias[1], alias[2]).dependOn(&command.run.step);
        }
    }
    if (enable_cuda) {
        const install = b.step("install-cuda-trainers", "Install resident CUDA training commands for distributed launches");
        if (target.result.os.tag == .linux) {
            const launcher = b.addExecutable(.{
                .name = "cuda-train-launch",
                .root_module = b.createModule(.{
                    .root_source_file = b.path("src/cuda_train_launch.zig"),
                    .target = target,
                    .optimize = optimize,
                    .link_libc = true,
                }),
            });
            const install_launcher = b.addInstallArtifact(launcher, .{});
            b.step("cuda-train-launch", "Build the native Linux NCCL training launcher").dependOn(&install_launcher.step);
            install.dependOn(&install_launcher.step);
        }
        for (training_commands) |command| {
            const name = command.executable.name;
            inline for (decision_aliases) |alias| {
                if (std.mem.eql(u8, name, alias[0])) {
                    install.dependOn(&b.addInstallArtifact(command.executable, .{}).step);
                    install.dependOn(&b.addInstallArtifact(command.executable, .{ .dest_sub_path = alias[1] }).step);
                }
            }
            if (std.mem.eql(u8, name, "train-embeddinggemma2") or std.mem.eql(u8, name, "train-gliner25"))
                install.dependOn(&b.addInstallArtifact(command.executable, .{}).step);
        }
    }
    _ = finetune_workflows.register(finetune_ctx);
    const finetune_test_step = finetune_tests.addTests(finetune_ctx, "test-finetune");
    finetune_test_step.dependOn(finetune_common.addCommandChecks(finetune_ctx, &(finetune_tools.specs ++ finetune_workflows.specs)));

    const run_quant_kernel_compiler_tests = b.addRunArtifact(tests);
    run_quant_kernel_compiler_tests.addArg("--test-filter");
    run_quant_kernel_compiler_tests.addArg("quant kernel compiler");
    if (targetRunsOnBuildHost(b, target)) {
        quant_kernel_local_check_step.dependOn(&run_quant_kernel_compiler_tests.step);
        quant_kernel_metal_local_check_step.dependOn(&run_quant_kernel_compiler_tests.step);
    }
    const run_quant_kernel_metal_renderer_tests = b.addRunArtifact(tests);
    run_quant_kernel_metal_renderer_tests.addArg("--test-filter");
    run_quant_kernel_metal_renderer_tests.addArg("metal renderer");
    if (targetRunsOnBuildHost(b, target)) {
        quant_kernel_local_check_step.dependOn(&run_quant_kernel_metal_renderer_tests.step);
        quant_kernel_metal_local_check_step.dependOn(&run_quant_kernel_metal_renderer_tests.step);
    }
    if (enable_cuda and targetRunsOnBuildHost(b, target)) {
        const run_quant_kernel_cuda_microbench_tests = b.addRunArtifact(tests);
        run_quant_kernel_cuda_microbench_tests.addArg("--test-filter");
        run_quant_kernel_cuda_microbench_tests.addArg("cuda microbench");
        quant_kernel_local_check_step.dependOn(&run_quant_kernel_cuda_microbench_tests.step);
    }
    const default_test_step = workflows_tests.addDefault(workflow_ctx, suite, .{
        .codegen = quant_kernel_codegen_test_check,
        .cuda_source = cuda_artifact_source_policy_check,
        .metal_runtime = run_quant_kernel_metal_runtime_check_tests,
        .bge_benchmark = run_bge_m3_e2e_bench_tests,
    });
    // The standalone default includes both owners. Requesting test-finetune
    // alongside test still reaches the same run node and executes it once.
    if (suite.selected_test_filters.len == 0)
        default_test_step.dependOn(&b.top_level_steps.get("test-finetune-unit").?.step);
    const install_tests = b.addInstallArtifact(tests, .{
        .dest_sub_path = "antfly-inference-tests",
    });
    const test_bin_step = b.step("test-bin", "Build unit test binary without running");
    test_bin_step.dependOn(&install_tests.step);

    const wasm_compute_tests = b.addTest(.{
        .name = "wasm-compute-tests",
        .root_module = tests.root_module,
        .filters = &.{"wasm_compute:"},
    });
    const run_wasm_compute_tests = b.addRunArtifact(wasm_compute_tests);
    const test_wasm_compute_step = b.step("test-wasm-compute", "Run focused WasmCompute backend tests");
    test_wasm_compute_step.dependOn(&run_wasm_compute_tests.step);

    // Tiny helper binary that exposes gguf.quant_codec.dequantizeToFloat32 to
    // out-of-process test harnesses (web/test-quant-kernels-webgpu.cjs).
    const dequant_cli = b.addExecutable(.{
        .name = "dequant_cli",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/dequant_cli.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const install_dequant_cli = b.addInstallArtifact(dequant_cli, .{});
    const dequant_cli_step = b.step("dequant-cli", "Build the GGUF dequant helper used by the WebGPU shader tests");
    dequant_cli_step.dependOn(&install_dequant_cli.step);

    const web_projector_tests = b.addTest(.{
        .name = "web-projector-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/inference.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{"projector"},
    });
    web_projector_tests.root_module.addImport("build_options", runtime_graph.qualification_build_options_mod);
    web_projector_tests.root_module.addImport("httpx", httpx_mod);
    web_projector_tests.root_module.addImport("inference_api", inference_api_mod);
    web_projector_tests.root_module.addImport("inference_audio", inference_audio_mod);
    web_projector_tests.root_module.addImport("inference_chunker", inference_chunker_mod);
    web_projector_tests.root_module.addImport("jinja", jinja_mod);
    web_projector_tests.root_module.addImport("inference_tokenizer", inference_tokenizer_mod);
    web_projector_tests.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    web_projector_tests.root_module.addImport("inference_linalg", inference_linalg_mod);
    web_projector_tests.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    web_projector_tests.root_module.addImport("inference_fixed_tokenizer_data", inference_fixed_tokenizer_data_mod);
    web_projector_tests.root_module.addImport("antfly_jsonschema", antfly_jsonschema_mod);
    web_projector_tests.root_module.addImport("antfly_scraping", antfly_scraping_mod);
    web_projector_tests.root_module.addImport("antfly_image", antfly_image_mod);
    web_projector_tests.root_module.addImport("ml", ml_mod);
    web_projector_tests.root_module.addImport("onnx_graph", onnx.graph);
    web_projector_tests.root_module.addImport("onnx_data", onnx.data);
    web_projector_tests.root_module.addImport("pjrt", runtime_graph.qualification_pjrt_mod);
    web_projector_tests.root_module.addImport("prometheus", prometheus_mod);
    web_projector_tests.root_module.addImport("structlog", structlog_mod);
    web_projector_tests.root_module.addImport("antfly_reader_config", reader_config_mod);
    if (client_mod) |mod| {
        web_projector_tests.root_module.addImport("inference_client", mod);
    }
    if (enable_system_blas) {
        configureSystemBlas(b, web_projector_tests.root_module, target, blas_root);
    }
    configureMetal(b, web_projector_tests.root_module, target, enable_metal);
    web_projector_tests.root_module.link_libc = true;
    const run_web_projector_tests = b.addRunArtifact(web_projector_tests);
    const test_web_projector_step = b.step("test-web-projector", "Run focused web projector/runtime tests");
    test_web_projector_step.dependOn(&run_web_projector_tests.step);

    const run_webgpu_browser_smoke = b.addSystemCommand(&.{ "node", "web/test-webgpu-shader-smoke.mjs" });
    const test_webgpu_browser_step = b.step("test-webgpu-browser", "Run Chromium WebGPU shader-family browser smoke");
    test_webgpu_browser_step.dependOn(&run_webgpu_browser_smoke.step);

    // The inference client wrapper is a package of its own; without a test
    // target Zig never analyses its method bodies, which is how a helper
    // reading a field the generated response does not have went unnoticed.
    if (client_mod) |mod| {
        const inference_client_tests = b.addTest(.{ .root_module = mod });
        const run_inference_client_tests = b.addRunArtifact(inference_client_tests);
        const inference_client_test_step = b.step("test-inference-client", "Run the inference client wrapper tests");
        inference_client_test_step.dependOn(&run_inference_client_tests.step);
        if (b.top_level_steps.get("test")) |top| top.step.dependOn(&run_inference_client_tests.step);
    }

    const linalg_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/linalg/src/mod.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
        }),
    });
    linalg_tests.root_module.addImport("antfly_tile", runtime_graph.tile_mod);
    runtime_build.addX86Kernels(
        b,
        linalg_tests.root_module,
        b.path(b.pathJoin(&.{ shared_lib_root, "lib/linalg" })),
        target,
        optimize,
    );
    const run_linalg_tests = b.addRunArtifact(linalg_tests);
    const linalg_test_step = b.step("test-linalg", "Run linalg tests");
    linalg_test_step.dependOn(&run_linalg_tests.step);
    b.step("install-linalg-tests", "Install portable linalg qualification for another host").dependOn(&b.addInstallArtifact(linalg_tests, .{ .dest_sub_path = "linalg-tests" }).step);
    inline for (.{ .{ "attention", "attention_benchmark.zig" }, .{ "transb", "transb_benchmark.zig" }, .{ "prepared", "prepared_benchmark.zig" } }) |entry| {
        const benchmark = b.addExecutable(.{ .name = "antfly-linalg-" ++ entry[0], .root_module = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/linalg/{s}", .{ shared_lib_root, entry[1] })), .target = target, .optimize = optimize }) });
        runtime_build.addX86Kernels(b, benchmark.root_module, b.path(b.pathJoin(&.{ shared_lib_root, "lib/linalg" })), target, optimize);
        b.step("build-linalg-" ++ entry[0], "Build portable linalg " ++ entry[0] ++ " qualification").dependOn(&b.addInstallArtifact(benchmark, .{}).step);
        const run = b.addRunArtifact(benchmark);
        run.has_side_effects = true;
        b.step("bench-linalg-" ++ entry[0], "Measure portable linalg " ++ entry[0] ++ " kernels").dependOn(&run.step);
    }
    {
        const linalg_mod = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/linalg/src/mod.zig", .{shared_lib_root})), .target = target, .optimize = optimize });
        linalg_mod.addImport("antfly_tile", runtime_graph.tile_mod);
        const benchmark = b.addExecutable(.{ .name = "antfly-linalg-blas", .root_module = b.createModule(.{ .root_source_file = b.path(b.fmt("{s}/lib/linalg/blas_benchmark.zig", .{shared_lib_root})), .target = target, .optimize = optimize, .link_libc = true }) });
        benchmark.root_module.addImport("inference_linalg", linalg_mod);
        runtime_build.addX86Kernels(b, benchmark.root_module, b.path(b.pathJoin(&.{ shared_lib_root, "lib/linalg" })), target, optimize);
        b.step("build-linalg-blas", "Build the f32 GEMM comparison against a run-time loaded BLAS").dependOn(&b.addInstallArtifact(benchmark, .{}).step);
    }

    // Tokenizer-only tests
    const tok_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/tokenizer/src/sentencepiece.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
        }),
    });
    tok_tests.root_module.addImport("sentencepiece_proto", sentencepiece_proto_mod);
    const run_tok_tests = b.addRunArtifact(tok_tests);

    const hf_tok_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/tokenizer/src/hf_tokenizer.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    hf_tok_tests.root_module.addImport("sentencepiece_proto", sentencepiece_proto_mod);
    hf_tok_tests.root_module.addImport("antfly_platform", configured_platform_mod);
    hf_tok_tests.root_module.addImport("antfly_grapheme", inference_tokenizer_mod.import_table.get("antfly_grapheme").?);
    const run_hf_tok_tests = b.addRunArtifact(hf_tok_tests);

    const tok_test_step = b.step("test-tokenizer", "Run tokenizer tests");
    tok_test_step.dependOn(&run_tok_tests.step);
    tok_test_step.dependOn(&run_hf_tok_tests.step);

    @import("antfly_media").support.addTests(b, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})), target, optimize);
    @import("antfly_video").support.addTests(b, b.path(b.fmt("{s}/lib/video", .{shared_lib_root})), target, optimize);
    default_test_step.dependOn(&b.top_level_steps.get("test-media").?.step);
    default_test_step.dependOn(&b.top_level_steps.get("test-video").?.step);

    const audio_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_test_root.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
        }),
    });
    audio_tests.root_module.addImport("inference_audio", inference_audio_mod);
    audio_tests.root_module.link_libc = true;
    const run_audio_tests = b.addRunArtifact(audio_tests);
    const audio_test_step = b.step("test-audio", "Run shared audio tests");
    audio_test_step.dependOn(&run_audio_tests.step);

    // Qualify model frontends without compiling the complete model registry.
    // The main inference owner already runs the pipeline tests; explicitly
    // include the independent generic FFT reference in the default gate too.
    const frontend_step = b.step("test-whisper-frontend", "Check FFT and BLAS Whisper reference features and CLAP isolation");
    const frontend_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/pipelines/audio.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .filters = &.{ "Whisper", "whisper", "blas log-mel", "clap" },
    });
    frontend_tests.root_module.addImport("build_options", build_options_mod);
    frontend_tests.root_module.addImport("inference_audio", inference_audio_mod);
    frontend_tests.root_module.addImport("antfly_platform", configured_platform_mod);
    configureNativeTool(b, frontend_tests, target, enable_system_blas, blas_root, false);
    frontend_step.dependOn(&b.addRunArtifact(frontend_tests).step);
    const frontend_fft_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_module_test_root.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
            .link_libc = link_libc,
        }),
        .filters = &.{ "Whisper", "tabled forward transform" },
    });
    @import("antfly_media").support.attach(b, frontend_fft_tests.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    const run_frontend_fft = b.addRunArtifact(frontend_fft_tests);
    frontend_step.dependOn(&run_frontend_fft.step);
    if (suite.selected_test_filters.len == 0) default_test_step.dependOn(&run_frontend_fft.step);

    // The TNS regression is optimization-sensitive: run it in ReleaseFast even
    // when the surrounding suite uses Debug or ReleaseSafe.
    const audio_tns_tests = b.addTest(.{
        .name = "audio-tns-optimized-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/src/aacplus/tns_test.zig", .{shared_lib_root})),
            .target = target,
            .optimize = .fast,
        }),
    });
    const run_audio_tns_tests = b.addRunArtifact(audio_tns_tests);
    b.step("test-audio-tns", "Run optimized AAC TNS arithmetic regressions").dependOn(&run_audio_tns_tests.step);
    audio_test_step.dependOn(&run_audio_tns_tests.step);
    default_test_step.dependOn(&run_audio_tns_tests.step);

    const audio_open_corpus = b.addExecutable(.{
        .name = "audio_open_corpus",
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/open_corpus_root.zig", .{shared_lib_root})),
            .target = target,
            .optimize = .safe,
        }),
    });
    @import("antfly_media").support.attach(b, audio_open_corpus.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    audio_open_corpus.root_module.link_libc = true;
    const run_audio_open_corpus = b.addRunArtifact(audio_open_corpus);
    run_audio_open_corpus.addPassthruArgs();
    const audio_open_corpus_step = b.step("audio-open-corpus", "Run the non-MP3 audio open corpus runner");
    audio_open_corpus_step.dependOn(&run_audio_open_corpus.step);

    const audio_xiph_corpora_e2e = b.addExecutable(.{
        .name = "audio_xiph_corpora_e2e",
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_xiph_corpora_runner.zig", .{shared_lib_root})),
            .target = target,
            .optimize = .fast,
        }),
    });
    @import("antfly_media").support.attach(b, audio_xiph_corpora_e2e.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    audio_xiph_corpora_e2e.root_module.link_libc = true;
    const audio_xiph_corpora_e2e_step = b.step("audio-xiph-corpora-e2e", "Build the lib/audio upstream Xiph corpora e2e runner");
    audio_xiph_corpora_e2e_step.dependOn(&audio_xiph_corpora_e2e.step);

    const fetch_audio_xiph_corpora_e2e = b.addRunArtifact(audio_xiph_corpora_e2e);
    fetch_audio_xiph_corpora_e2e.addArg("fetch");
    fetch_audio_xiph_corpora_e2e.addArg("/tmp/antfly-inference-audio-xiph-corpora");
    const audio_xiph_corpora_e2e_fetch_step = b.step("audio-xiph-corpora-e2e-fetch", "Fetch or refresh the upstream lib/audio Xiph-family corpora checkouts");
    audio_xiph_corpora_e2e_fetch_step.dependOn(&fetch_audio_xiph_corpora_e2e.step);

    const run_audio_xiph_corpora_e2e = b.addRunArtifact(audio_xiph_corpora_e2e);
    run_audio_xiph_corpora_e2e.addArg("run");
    run_audio_xiph_corpora_e2e.addArg("/tmp/antfly-inference-audio-xiph-corpora");
    run_audio_xiph_corpora_e2e.addArg("--no-fetch");
    const audio_xiph_corpora_e2e_run_step = b.step("audio-xiph-corpora-e2e-run", "Run the lib/audio upstream Xiph-family corpora e2e runner");
    audio_xiph_corpora_e2e_run_step.dependOn(&run_audio_xiph_corpora_e2e.step);

    const audio_misc_corpora_e2e = b.addExecutable(.{
        .name = "audio_misc_corpora_e2e",
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_misc_corpora_runner.zig", .{shared_lib_root})),
            .target = target,
            .optimize = .fast,
        }),
    });
    @import("antfly_media").support.attach(b, audio_misc_corpora_e2e.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    audio_misc_corpora_e2e.root_module.link_libc = true;
    const audio_misc_corpora_e2e_step = b.step("audio-misc-corpora-e2e", "Build the lib/audio external MP3/AAC/MP4 corpora e2e runner");
    audio_misc_corpora_e2e_step.dependOn(&audio_misc_corpora_e2e.step);

    const fetch_audio_misc_corpora_e2e = b.addRunArtifact(audio_misc_corpora_e2e);
    fetch_audio_misc_corpora_e2e.addArg("fetch");
    fetch_audio_misc_corpora_e2e.addArg("/tmp/antfly-inference-audio-misc-corpora");
    const audio_misc_corpora_e2e_fetch_step = b.step("audio-misc-corpora-e2e-fetch", "Fetch or refresh the external lib/audio MP3/AAC/MP4 corpora");
    audio_misc_corpora_e2e_fetch_step.dependOn(&fetch_audio_misc_corpora_e2e.step);

    const run_audio_misc_corpora_e2e = b.addRunArtifact(audio_misc_corpora_e2e);
    run_audio_misc_corpora_e2e.addArg("run");
    run_audio_misc_corpora_e2e.addArg("/tmp/antfly-inference-audio-misc-corpora");
    run_audio_misc_corpora_e2e.addArg("--no-fetch");
    const audio_misc_corpora_e2e_run_step = b.step("audio-misc-corpora-e2e-run", "Run the lib/audio external MP3/AAC/MP4 corpora e2e runner");
    audio_misc_corpora_e2e_run_step.dependOn(&run_audio_misc_corpora_e2e.step);

    const audio_module_test_step = b.step("test-audio-internals", "Run selected stable internal audio module tests");
    // Until this change the curated audio suite could not reach tests that
    // live in the codec modules (see lib/audio/audio_module_test_root.zig),
    // so the list carried names that had been failing unnoticed. The
    // synthetic AAC SBR/PS enhancement lanes, the fill-element detail-hint
    // parser, and AAC Main prediction state are still failing and are
    // deliberately left out here; lib/audio/AUDIO.md tracks them as gaps.
    const audio_module_test_filters = [_][]const u8{
        "decode synthetic channel-pair parses tns data before gain-control flag",
        "parse adts header rejects nonzero layer bits",
        "parse synthetic long-window ics info rejects predictor data",
        "decode synthetic mono block skips leading pce element",
        "decode synthetic mono block skips leading dse element",
        "decode synthetic mono block skips leading fil element",
        "decode synthetic mono block skips leading fil element with zero escape count",
        "decode mono pcm sequence skips supported trailing metadata elements",
        "decode mono pcm sequence rejects trailing unexpected channel element",
        "decode mono pcm sequence rejects leading channel-pair element",
        "decode synthetic channel-pair skips supported trailing metadata elements",
        "decode synthetic channel-pair rejects trailing unexpected channel element",
        "aac lc mp4 access unit config accepts lc extension flag",
        "aac lc mp4 access unit config decodes the core when sbr is signalled",
        "aac real low-bitrate m4a fixture exposes sbr sync extension",
        "aac real low-bitrate m4a fixture lc core decodes at the packet layer",
        "aac lc mp4 access unit config ignores sbr sync pattern inside pce comment",
        "aac main mp4 access unit config decodes mono access unit",
        "aac main mp4 access unit config decodes stereo access unit",
        "aac lc mp4 access unit config infers mono from explicit pce",
        "aac lc mp4 access unit config skips metadata-only mono access unit",
        "aac lc mp4 access unit config rejects metadata-only mono access units",
        "aac lc adts explicit pce channel config decodes mono access unit",
        "aac lc adts explicit pce channel config reuses first-frame mono layout",
        "aac lc adts explicit pce channel config skips metadata-only leading mono frame",
        "aac lc adts explicit pce channel config skips metadata-only pre-layout mono frame",
        "aac lc adts explicit pce channel config rejects metadata-only mono stream",
        "aac lc adts explicit pce channel config rejects missing initial layout",
        "aac lc adts explicit pce channel config rejects later mono tag mismatch",
        "aac lc adts explicit pce channel config rejects mixed sample rate frames",
        "aac lc mp4 explicit pce mono lfe decodes access unit",
        "aac lc adts explicit pce channel config decodes mono lfe access unit",
        "aac lc mp4 explicit pce mono side sce tag must match access unit",
        "aac lc mp4 explicit pce rejects mismatched metadata-only mono access unit",
        "aac lc mp4 explicit pce rejects mismatched in-band mono pce before matching audio",
        "aac lc mp4 explicit pce rejects conflicting repeated in-band mono pce",
        "aac lc adts explicit pce channel config decodes mono back sce access unit",
        "aac lc mp4 access unit config infers stereo from explicit pce",
        "aac lc mp4 explicit pce skips metadata-only stereo access unit",
        "aac lc mp4 explicit pce rejects mismatched metadata-only stereo access unit",
        "aac lc mp4 explicit pce rejects metadata-only stereo access units",
        "aac lc mp4 explicit pce rejects mismatched in-band stereo pce before matching audio",
        "aac lc mp4 explicit pce rejects conflicting repeated in-band stereo pce",
        "aac lc adts explicit pce channel config decodes stereo access unit",
        "aac lc adts explicit pce channel config reuses first-frame stereo cpe layout",
        "aac lc adts explicit pce channel config reuses first-frame stereo sce layout",
        "aac lc adts explicit pce channel config reuses first raw-data-block stereo layout",
        "aac lc adts explicit pce channel config skips metadata-only first raw-data-block",
        "aac lc adts explicit pce channel config skips metadata-only pre-layout raw-data-block",
        "aac lc adts explicit pce channel config rejects later raw-data-block stereo tag mismatch",
        "aac lc adts explicit pce channel config rejects conflicting repeated layout in same raw-data-block",
        "aac lc adts explicit pce channel config rejects conflicting repeated mono layout in same raw-data-block",
        "aac lc adts explicit pce channel config rejects conflicting repeated layout in later raw-data-block",
        "aac lc adts explicit pce channel config rejects conflicting repeated mono layout in later raw-data-block",
        "aac lc adts explicit pce channel config reuses crc-protected raw-data-block stereo layout",
        "aac lc adts explicit pce channel config skips crc-protected metadata-only pre-layout raw-data-block",
        "aac lc adts explicit pce channel config rejects crc-protected audio before layout raw-data-block",
        "aac lc adts explicit pce channel config rejects conflicting repeated layout in crc-protected raw-data-block",
        "aac lc adts explicit pce channel config rejects conflicting repeated mono layout in crc-protected raw-data-block",
        "aac lc adts explicit pce channel config rejects later stereo tag mismatch",
        "aac lc adts explicit pce channel config rejects conflicting repeated stereo layout",
        "aac lc mp4 explicit pce stereo cpe tag must match access unit",
        "aac lc adts explicit pce stereo cpe tag must match access unit",
        "aac lc mp4 explicit pce stereo side cpe tag must match access unit",
        "aac lc adts explicit pce channel config decodes stereo back cpe access unit",
        "aac lc mp4 explicit pce stereo sce pair decodes access unit",
        "aac lc adts explicit pce channel config decodes stereo sce pair access unit",
        "aac lc mp4 explicit pce stereo sce pair tags must match access unit",
        "aac lc mp4 explicit pce stereo front back sce tags must match access unit",
        "aac lc mp4 explicit pce rejects sce plus lfe as stereo",
        "aac lc adts explicit pce rejects sce plus lfe as stereo",
        "scan adts frames skips leading id3v2 tag",
        "scan adts frames skips sized leading id3v2 tag with footer",
        "scan adts frames skips interstitial id3v2 tag",
        "scan adts frames skips trailing id3v1 tag",
        "decode adts crc-protected frame skips crc bytes",
        "decode adts frame with two crc-absent raw data blocks",
        "decode adts crc-protected frame with two raw data blocks skips block crcs",
        "aac main adts fixed channel config decodes mono access unit",
        "aac main adts fixed channel config decodes stereo access unit",
        "aac main mp4 access unit config decodes mono predictor data",
        "aac lc mp4 access unit config decodes mono 960-sample access unit",
        "aac lc mp4 access unit config decodes stereo 960-sample access unit",
        "aac he-aac mp4 access unit config decodes explicit sbr object type",
        "aac ps mp4 access unit config decodes explicit ps object type",
        "aac sync-extension ps mono-core stereo output rejects sbr-only fill payload",
        "aac lc mp4 sync-extension sbr fill payload upsamples stereo access unit",
        "aac stereo cpe with gain control and sbr fill payload decodes",
        "aac lc adts fixed channel config skips metadata-only leading mono frame",
        "aac lc adts fixed channel config rejects metadata-only mono stream",
        "aac lc adts fixed channel config skips metadata-only first stereo raw-data-block",
        "aac lc adts fixed channel config skips metadata-only crc-protected first stereo raw-data-block",
        "aac gain control parser consumes ffmpeg-compatible payload shape",
        "aac intensity stereo reconstructs right channel band",
        "aac sbr enhancement synthesis adds detail beyond linear upsample",
        "aac sbr enhancement synthesis responds to tail detail hints",
        "aac fill element parser captures payload stats",
        "aac fill element parser distinguishes ps payload marker",
        "aac trailing info scans stereo sce pair with trailing sbr fill",
        "parse synthetic long-window ics info decodes predictor data when sample rate is known",
        "extract checked-in caf alac magic cookie",
        "extract checked-in 24bit caf alac magic cookie",
        "parse checked-in mp4 alac decoder config",
        "parse checked-in 24bit mp4 alac decoder config",
        "parse checked-in generic mp4 alac decoder config",
        "parse checked-in 24bit generic mp4 alac decoder config",
        "decode checked-in caf alac fixture to interleaved pcm",
        "decode checked-in 24bit caf alac fixture to interleaved pcm",
        "decode checked-in m4a alac fixture to interleaved pcm",
        "decode checked-in 24bit m4a alac fixture to interleaved pcm",
        "decode checked-in generic mp4 alac fixture to interleaved pcm",
        "decode checked-in 24bit generic mp4 alac fixture to interleaved pcm",
        "extract synthetic caf alac magic cookie from eof-sized kuki chunk",
        "parse checked-in flac streaminfo",
        "decode checked-in flac fixture to interleaved pcm",
        "decode checked-in 24bit flac fixture to interleaved pcm",
        "sniff checked-in ogg codecs",
        "parse checked-in ogg packet metadata",
        "reconstruct checked-in ogg flac stream",
        "decode checked-in ogg flac fixture to interleaved pcm",
        "parse checked-in opus head",
        "parse checked-in opus toc and frame packing",
        "demux checked-in opus fixtures exposes trim and packet counts",
        "classify checked-in opus frame shapes",
        "opus output gain scale follows q8 db units",
        "opus range decoder reads raw tail bits from end of frame",
        "opus range decoder decodes binary symbol with logp shortcut",
        "classify real mono celt 5ms packet shape",
        "classify real mono celt 120ms packet shape",
        "classify real stereo celt 2.5ms packet shape",
        "classify real stereo celt 60ms packet shape",
        "classify real stereo celt 40ms packet shape",
        "decode checked-in mono opus to interleaved pcm on narrow pure-zig lane",
        "decode real mono celt 5ms opus fixture to interleaved pcm",
        "decode real mono celt 120ms opus fixture to interleaved pcm",
        "decode real stereo celt 2.5ms opus fixture to interleaved pcm",
        "decode real stereo celt 60ms opus fixture to interleaved pcm",
        "decode real stereo celt 40ms opus fixture to interleaved pcm",
        "decode checked-in stereo opus aliases to interleaved pcm on widened pure-zig lane",
        "parse checked-in vorbis identification header",
        "parse checked-in vorbis headers",
        "parse checked-in vorbis setup exposes codebook floor residue metadata",
        "parse checked-in vorbis audio packet headers",
        "demux checked-in vorbis fixtures exposes packet schedule and trim",
        "decode checked-in vorbis fixtures to interleaved pcm",
        "decodeInterleaved handles checked-in aiff pcm16 fixture",
        "decodeInterleaved handles checked-in flac fixtures",
        "decodeInterleaved handles checked-in ogg flac fixture",
        "decode synthetic aiff pcm8 and pcm24 fixtures",
        "decode synthetic aifc none twos and sowt pcm fixtures",
        "decode synthetic aifc raw unsigned pcm8 fixture",
        "decode synthetic aifc in24 and in32 pcm aliases",
        "decode synthetic aifc twos signed pcm64 fixture",
        "decode synthetic aifc fl32 and fl64 fixtures",
        "decode synthetic aifc ulaw and alaw fixtures",
        "decode synthetic au pcm and float fixtures",
        "decode synthetic au wide pcm and float fixtures",
        "decode synthetic au g711 fixtures",
        "decodeInterleaved handles synthetic au pcm16 fixture",
        "decode synthetic caf lpcm pcm16 and float32 fixtures",
        "decode synthetic caf wide lpcm fixtures",
        "decode synthetic caf g711 fixtures",
        "demux caf alac fixture accepts data chunk sized to end of file",
        "decodeInterleaved handles synthetic caf lpcm pcm16 fixture",
        "decodeInterleaved normalizes finite PCM range at public boundary",
        "mp4 edit-list trim helper removes priming and remainder frames",
        "parse edit list accepts leading empty edit before media edit",
        "parse edit list accepts contiguous media edits",
        "parse edit list rejects discontiguous media edits",
        "parse audio sample entry accepts version 1 child boxes",
        "parse audio sample entry accepts version 2 quicktime extension",
        "parse audio sample entry finds esds in wave wrapper",
        "parse media accepts minf before audio handler",
        "parse movie accepts movie header after audio track",
        "parse movie skips unsupported audio track before supported track",
        "parse sample-to-chunk table accepts monotonic first-description entries",
        "parse sample description table uses selected entry",
        "parse sample-to-chunk table rejects sample-description switch",
        "parse sample-to-chunk table rejects nonmonotonic chunks",
        "parse compact sample size table handles 4-bit entries",
        "parse compact sample size table handles 16-bit entries",
        "parse compact sample size table rejects unsupported field size",
        "decodeInterleaved handles wav common pcm formats",
        "decode wav rejects partial sample frame data",
        "decode interleaved wav handles g711 alaw and mulaw formats",
        "decode interleaved wav handles extensible g711 formats",
        "decode rf64 and bw64 wav use ds64 data size",
        "decode mono wav fast path handles pcm32 mono and stereo",
        "decode mono wav fast path handles pcm64 mono and stereo",
        "decode mono wav fast path handles pcm8 and g711 stereo",
        "webm demux extracts opus packets from a synthetic single-cluster file",
        "webm demux extracts vorbis packets from a synthetic single-cluster file",
        "webm demux extracts flac frames from a synthetic single-cluster file",
        "webm demux skips a video track that precedes the audio track",
        "webm demux decodes real opus packets laced with Xiph and EBML lacing",
        "webm demux reconstructs frames for all three lacing modes",
        "webm demux resolves unknown-size Segment and Cluster elements",
        "webm demux honors CodecDelay when OpusHead reports no pre-skip",
        "webm demux rejects a truncated file instead of crashing",
        "webm demux rejects non-EBML input",
        "synthetic webm opus fixture decodes through the public dispatch and the pure-zig no-fallback lane",
        "opus range decoder initialization follows RFC 6716",
        "opus range decoder decodes simple binary symbols from zero stream",
        "decode raw opus packet stream matches ogg alias output",
        "decode real silk and hybrid opus fixtures to interleaved pcm",
        "mdct backward produces a bounded sinusoid for a single coefficient",
        "fixed point helpers match the reference definitions",
        // MP3 low sampling frequencies: the checked-in corpus is what keeps a
        // 24 kHz or 22.05 kHz file from reaching a band table that has no
        // entry for it, which used to abort the whole process.
        "checked-in mp3 conformance corpus passes through zig backend",
        "checked-in mp3 conformance corpus passes through facade backend selection",
        "a silent frame keeps its place in the timeline",
        "a truncated final frame decodes from the reservoir",
        "a leading vbr tag frame is metadata, not a frame of silence",
        "low sampling frequency mp3 fixtures decode instead of aborting",
        "low sampling frequency short scalefactor band tables cover mpeg2 and mpeg2.5",
        "8 kHz long scalefactor bands are its own table, not the 48 kHz fallback",
        "every sample rate a frame header can carry has well formed band tables",
        "side info parsing rejects a sample rate the band tables do not cover",
        "mpeg2.5 8 kHz decodes with its own long bands, not the 48 kHz fallback",
    };
    // The curated filters below keep individual tests addressable, but a
    // filtered run analyzes only what the filter names, which is how whole
    // codec suites went years without running. This one runs the lot.
    const audio_module_tests_all = b.addTest(.{
        .name = "audio-internals-all",
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_module_test_root.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
        }),
    });
    @import("antfly_media").support.attach(b, audio_module_tests_all.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
    audio_module_tests_all.root_module.link_libc = true;
    const run_audio_codecs = b.addRunArtifact(audio_module_tests_all);
    audio_module_test_step.dependOn(&run_audio_codecs.step);
    audio_module_test_step.dependOn(&run_audio_tns_tests.step);
    const audio_codec_test_step = b.step("test-audio-codecs", "Run the complete shared audio codec suite");
    audio_codec_test_step.dependOn(&run_audio_codecs.step);
    audio_codec_test_step.dependOn(&run_audio_tns_tests.step);

    for (audio_module_test_filters, 0..) |filter, filter_index| {
        const audio_module_tests = b.addTest(.{
            .name = b.fmt("audio-internal-{d}", .{filter_index}),
            .root_module = b.createModule(.{
                .root_source_file = b.path(b.fmt("{s}/lib/audio/audio_module_test_root.zig", .{shared_lib_root})),
                .target = target,
                .optimize = optimize,
            }),
            .filters = &.{filter},
        });
        @import("antfly_media").support.attach(b, audio_module_tests.root_module, b.path(b.fmt("{s}/lib/media", .{shared_lib_root})));
        audio_module_tests.root_module.link_libc = true;
        const run_audio_module_tests = b.addRunArtifact(audio_module_tests);
        audio_module_test_step.dependOn(&run_audio_module_tests.step);
    }

    const chunker_tests = b.addTest(.{
        .filters = selectTestFilters(b, &.{}),
        .root_module = b.createModule(.{
            .root_source_file = b.path(b.fmt("{s}/lib/chunker/src/mod.zig", .{shared_lib_root})),
            .target = target,
            .optimize = optimize,
        }),
    });
    chunker_tests.root_module.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    chunker_tests.root_module.addImport("inference_audio", inference_audio_mod);
    chunker_tests.root_module.addImport("inference_fixed_tokenizer_data", inference_fixed_tokenizer_data_mod);
    chunker_tests.root_module.addImport("antfly_image", antfly_image_mod);
    chunker_tests.root_module.addImport("antfly_hash", inference_chunker_mod.import_table.get("antfly_hash").?);
    chunker_tests.root_module.link_libc = true;
    const run_chunker_tests = b.addRunArtifact(chunker_tests);
    const chunker_test_step = b.step("test-chunker", "Run chunker tests");
    chunker_test_step.dependOn(&run_chunker_tests.step);

    // ONNX graph converter tests
    const onnx_tests = @import("onnx_graph").support.createTests(b, onnx, null);
    const onnx_graph_test_step = b.step("test-onnx-graph", "Run ONNX data and graph converter tests");
    onnx_graph_test_step.dependOn(&onnx_tests.data.step);
    onnx_graph_test_step.dependOn(&onnx_tests.graph.step);

    // Grouped serving is reached through lazy pipeline imports. Give its
    // admission and packing regressions an explicit owner so filtered and
    // default test runs cannot silently omit them.
    const grouped_embedding_tests = b.addTest(.{
        // CUDA ReleaseSafe measured 10.24 GiB on native AArch64. Keep 25%
        // compiler headroom; the portable owner retains its existing claim.
        .max_rss = @as(usize, if (enable_cuda) 13 else 7) * 1024 * 1024 * 1024,
        // Match the runtime owner instead of compiling unrelated test bodies.
        .filters = if (suite.selected_test_filters.len == 0) &.{"embeddinggemma2"} else suite.selected_test_filters,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/test_embedding_gemma2_groups.zig"),
            .target = target,
            .optimize = optimize,
        }),
        .test_runner = .{ .path = b.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    var grouped_imports = tests.root_module.import_table.iterator();
    while (grouped_imports.next()) |entry| {
        grouped_embedding_tests.root_module.addImport(entry.key_ptr.*, if (std.mem.eql(u8, entry.key_ptr.*, "inference_internal")) grouped_embedding_tests.root_module else entry.value_ptr.*);
    }
    grouped_embedding_tests.root_module.link_libc = true;
    grouped_embedding_tests.root_module.strip = strip;
    if (enable_cuda and target.result.os.tag == .linux) grouped_embedding_tests.root_module.addCSourceFile(.{ .file = b.path("src/ops/cuda/video_decode.c"), .flags = &.{"-std=c11"} });
    if (enable_system_blas) configureSystemBlas(b, grouped_embedding_tests.root_module, target, blas_root);
    configureMetal(b, grouped_embedding_tests.root_module, target, enable_metal);
    const run_grouped_embedding_tests = b.addRunArtifact(grouped_embedding_tests);
    run_grouped_embedding_tests.addArgs(&.{ "--test-filter", "embeddinggemma2" });
    b.step("test-embeddinggemma2-groups", "Run grouped EmbeddingGemma 2 admission and packing regressions").dependOn(&run_grouped_embedding_tests.step);
    if (suite.selected_test_filters.len == 0) default_test_step.dependOn(&run_grouped_embedding_tests.step);

    if (enable_wasm) {
        const wasm_target = workflows_wasm.resolveTarget(workflow_ctx);
        const wasm_jinja = b.dependency("jinja", .{ .target = wasm_target, .optimize = .safe }).module("jinja");
        const wasm_platform = b.dependency("antfly_platform", .{ .target = wasm_target, .optimize = .safe, .link_libc = false }).module("antfly_platform");
        _ = workflows_wasm.addWasm(workflow_ctx, wasm_jinja, wasm_platform);
    }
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
