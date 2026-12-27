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

// Keep default execution disjoint from the focused ownership roots.
const execution_batch_filters = [_][]const u8{ "ops.execution_scope.test.", "ops.execution_batch.test.execution batch", "pipelines.generation.test.cooperative decode publication", "pipelines.generation.test.execution batch", "ops.cuda.cuda_compute.test.cooperative decode batches", "runtime.scheduler.native_generate.test.", "ops.cuda.gemma_decode_head.test.cooperative decode batches", "server.server.test.generation cooperative execution", "runtime.scheduler.generation_admission.test.generation admission work", "runtime.kv.prompt_cache.test.prompt cache", "pipelines.generation.test.execution scope", "pipelines.generation.test.prompt cache" };
const cuda_lifecycle_filters = [_][]const u8{ "ops.cuda.buffer.test.CUDA physical OOM", "ops.cuda.buffer.test.CUDA quarantine", "ops.cuda.allocation_ledger.test.CUDA ", "ops.cuda.allocation_budget.test.CUDA boundary physical allocation budget", "test_cuda_allocation_lifecycle.test.CUDA quarantine" };
const executor_microbatch_filters = [_][]const u8{ "gliner microbatch", "executor microbatch", "executor_microbatch.test.", "embedding text batch", "gliner span v2 batch admission", "tensor microbatch" };
const Context = @import("context.zig").Context;
const runtime_build = @import("runtime.zig");
const build_test_filters = @import("test_filters.zig");

pub const Suite = struct {
    tests: *std.Build.Step.Compile,
    selected_test_filters: []const []const u8,
    run_tests: *std.Build.Step.Run,
    run_cli_tests: *std.Build.Step.Run,
    run_gliner25_fuzz_tests: *std.Build.Step.Run,
};

pub fn create(ctx: Context) Suite {
    const b = ctx.b;
    const selected_test_filters = build_test_filters.select(b.allocator, ctx.args orelse &.{}, &.{});
    const main_test_filters = if (ctx.runtime_test_filter) &.{} else selected_test_filters;
    const runtime_filter_test_runner: std.Build.Step.Compile.TestRunner = .{
        .path = ctx.path("src/test_runner_filter.zig"),
        .mode = .simple,
    };
    // Native CPU Debug peaked at 12,070,764,544 bytes with cold compiler
    // caches. 12,672 MiB retains 10% headroom rounded up to 128 MiB.
    // Accelerator and other-host reservations retain their existing profiles.
    const native_cpu_macos = b.graph.host.result.os.tag == .macos and b.graph.host.result.cpu.arch == .aarch64 and
        ctx.target.result.os.tag == .macos and ctx.target.result.cpu.arch == .aarch64 and
        !ctx.backend.enable_metal and !ctx.backend.enable_cuda and !ctx.backend.enable_pjrt;
    // The optimized native CPU closeout scope peaked at 11,435,048,960
    // bytes. 12,032 MiB retains 10% headroom rounded up to 128 MiB.
    // The broad ARM Linux CUDA suite peaked at 26,424,184,832 bytes.
    // 28 GiB covers that measurement with at least 10% headroom. Other CUDA
    // hosts retain 24 GiB. The native Metal configurations are refined below.
    // These bounds schedule compiler memory, not model/runtime admission.
    // Incoming native aarch64 Linux document orchestration peaked at14.26 GB;
    // retain its16 GiB reservation alongside the larger measured GPU bounds.
    // Main's native ARM Linux ReleaseSafe boundary test measured 20,025,544,704
    // bytes; preserve its 24 GiB compiler reservation for that mode.
    const cuda_arm_linux = ctx.backend.enable_cuda and b.graph.host.result.os.tag == .linux and
        b.graph.host.result.cpu.arch == .aarch64;
    // Exact unfiltered native ARM Linux CUDA+PJRT ReleaseFast, unstripped
    // A suite peaked at 58,795,728,896 bytes. The outer build returned zero
    // despite a declaration failure at 28 GiB; keep that diagnostic as a
    // failure. Reserve 25% headroom rounded up to 64 MiB (70,144 MiB).
    // Do not extrapolate to filtered/runtime-filtered, stripped, CPU-only,
    // cross-target, other backend combinations or other optimization modes.
    const measured_cuda_pjrt_arm_linux = runtime_build.measuredCudaPjrtCompileMemory(b.graph.host, ctx.target, ctx.optimize, .{
        .strip = ctx.strip,
        .enable_cuda = ctx.backend.enable_cuda,
        .enable_pjrt = ctx.backend.enable_pjrt,
        .enable_metal = ctx.backend.enable_metal,
    });
    const existing_test_compile_max_rss: usize = if (b.graph.host.result.os.tag == .linux and b.graph.host.result.cpu.arch == .aarch64 and ctx.target.result.os.tag == .linux and ctx.target.result.cpu.arch == .aarch64 and !ctx.backend.enable_cuda and !ctx.backend.enable_pjrt) @as(usize, if (ctx.optimize == .safe) 24 else 16) * 1024 * 1024 * 1024 else if (native_cpu_macos) @as(usize, if (ctx.optimize == .debug) 12_672 else 12_032) * 1024 * 1024 else @as(usize, if (cuda_arm_linux) 28 else if (ctx.backend.enable_cuda) 24 else if (ctx.target.result.os.tag == .macos and ctx.backend.enable_metal) 20 else 9) * 1024 * 1024 * 1024;
    // Native Apple Silicon Metal ReleaseFast with runtime filtering compiles
    // the full suite. Its unstripped compiler peaked at 30,041,653,248 bytes.
    const native_fast_metal = !ctx.strip and ctx.optimize == .fast and
        b.graph.host.result.os.tag == .macos and b.graph.host.result.cpu.arch == .aarch64 and
        ctx.target.result.os.tag == .macos and ctx.target.result.cpu.arch == .aarch64 and
        ctx.backend.enable_metal and !ctx.backend.enable_cuda and !ctx.backend.enable_pjrt;
    const existing_test_compile_memory_mb = existing_test_compile_max_rss / (1024 * 1024);
    const default_test_compile_memory_mb: usize = if (native_fast_metal and ctx.runtime_test_filter)
        32 * 1024
    else if (native_fast_metal and main_test_filters.len != 0)
        // The compiled-filter GPU ownership suite peaked at 22,337,601,536 bytes.
        24 * 1024
    else if (measured_cuda_pjrt_arm_linux) |profile|
        profile.testMiB(selected_test_filters.len, ctx.runtime_test_filter) orelse existing_test_compile_memory_mb
    else
        existing_test_compile_memory_mb;
    const test_compile_memory_mb = b.option(usize, "inference-test-compile-memory-mb", "Declared inference test compiler memory bound in MiB") orelse default_test_compile_memory_mb;
    if (test_compile_memory_mb == 0) @panic("inference test compiler memory bound must be positive");
    const tests = b.addTest(.{
        .max_rss = std.math.mul(usize, test_compile_memory_mb, 1024 * 1024) catch @panic("inference test compiler memory bound overflows"),

        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/inference.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
        .filters = main_test_filters,
        .test_runner = runtime_filter_test_runner,
    });
    // Large AArch64 ELF Debug suites exceed the call range within one text
    // section. Separate functions let the linker insert range-extension thunks.
    tests.link_function_sections = ctx.optimize == .debug and
        ctx.target.result.cpu.arch == .aarch64 and ctx.target.result.ofmt == .elf;
    if (ctx.backend.enable_pjrt) {
        const fixture = b.addLibrary(.{
            .name = "pjrt-admission-fixture",
            .linkage = .dynamic,
            .root_module = b.createModule(.{
                .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/pjrt/src/test_plugin.zig" })),
                .target = ctx.target,
                .optimize = ctx.optimize,
                .link_libc = true,
            }),
        });
        // Embed the provider so tests remain runnable from any working
        // directory (including zig build --build-file from the repo root).
        const fixture_files = b.addWriteFiles();
        _ = fixture_files.addCopyFile(fixture.getEmittedBin(), "plugin");
        const fixture_module = fixture_files.add("fixture.zig", "pub const bytes = @embedFile(\"plugin\");\n");
        tests.root_module.addAnonymousImport("pjrt_admission_fixture", .{ .root_source_file = fixture_module });
    }
    tests.root_module.strip = ctx.strip;
    tests.root_module.addImport("build_info", ctx.graph.build_info_mod);
    tests.root_module.addImport("antfly_cloudflare", ctx.graph.inference_mod.import_table.get("antfly_cloudflare").?);
    tests.root_module.addImport("antfly_decisions", ctx.graph.inference_mod.import_table.get("antfly_decisions").?);
    tests.root_module.addImport("antfly_structured", ctx.graph.inference_mod.import_table.get("antfly_structured").?);
    ctx.graph.identities.addImports(tests.root_module);
    tests.root_module.addImport("build_options", ctx.graph.qualification_build_options_mod);
    tests.root_module.addImport("antfly-json", ctx.graph.json_mod);
    tests.root_module.addImport("httpx", ctx.graph.httpx_mod);
    tests.root_module.addImport("protobuf", ctx.graph.protobuf_mod);
    tests.root_module.addImport("inference_api", ctx.graph.inference_api_mod);
    tests.root_module.addImport("antfly_generating", ctx.graph.inference_mod.import_table.get("antfly_generating").?);
    tests.root_module.addImport("antfly_generating_openapi", ctx.graph.generating_openapi_mod);
    tests.root_module.addImport("antfly_extraction_openapi", ctx.graph.extraction_openapi_mod);
    tests.root_module.addImport("antfly_extracting", ctx.graph.extracting_mod);
    // Direct reader API tests share the runtime's request and result types.
    // Reuse the root owner so native reader options, imports, and framework
    // linkage stay consistent with the runtime under test.
    const readers_mod = ctx.graph.inference_mod.import_table.get("antfly_readers").?;
    tests.root_module.addImport("antfly_readers", readers_mod);
    tests.root_module.addImport("antfly_document_runs", ctx.graph.document_runs_mod);
    tests.root_module.addImport("antfly_transcribing", ctx.graph.transcribing_mod);
    tests.root_module.addImport("inference_audio", ctx.graph.inference_audio_mod);
    tests.root_module.addImport("antfly_media", ctx.graph.inference_mod.import_table.get("antfly_media").?);
    tests.root_module.addImport("antfly_pdf", ctx.graph.pdf_source_mod);
    tests.root_module.addImport("antfly_documents", runtime_build.sourceDocumentsModule(b, ctx.graph.inference_mod.import_table.get("antfly_documents").?, ctx.graph.pdf_source_mod));
    tests.root_module.addImport("antfly_video", ctx.graph.inference_mod.import_table.get("antfly_video").?);
    tests.root_module.addImport("antfly_pdf", ctx.graph.pdf_source_mod);
    tests.root_module.addImport("inference_chunker", ctx.graph.inference_chunker_mod);
    tests.root_module.addImport("antfly_pdf", ctx.graph.pdf_source_mod);
    tests.root_module.addImport("jinja", ctx.graph.jinja_mod);
    tests.root_module.addImport("inference_tokenizer", ctx.graph.inference_tokenizer_mod);
    tests.root_module.addImport("inference_hf_tokenizer", ctx.graph.inference_hf_tokenizer_mod);
    tests.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    tests.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    tests.root_module.addImport("inference_fixed_tokenizer_data", ctx.graph.inference_fixed_tokenizer_data_mod);
    tests.root_module.addImport("antfly_jsonschema", ctx.graph.jsonschema_mod);
    tests.root_module.addImport("antfly_scraping", ctx.graph.scraping_mod);
    tests.root_module.addImport("antfly_image", ctx.graph.image_mod);
    tests.root_module.addImport("ml", ctx.graph.ml_mod);
    tests.root_module.addImport("ml_tabular", ctx.graph.ml_tabular_mod);
    tests.root_module.addImport("onnx_graph", ctx.graph.onnx.graph);
    tests.root_module.addImport("onnx_data", ctx.graph.onnx.data);
    tests.root_module.addImport("pjrt", ctx.graph.qualification_pjrt_mod);
    tests.root_module.addImport("prometheus", ctx.graph.prometheus_mod);
    tests.root_module.addImport("structlog", ctx.graph.structlog_mod);
    tests.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
    tests.root_module.addImport("antfly_runtime_abi", ctx.graph.runtime_abi_mod);
    tests.root_module.addImport("antfly_reader_config", ctx.graph.reader_config_mod);
    tests.root_module.addImport("inference_internal", tests.root_module);
    if (ctx.backend.enable_cuda) {
        const fast_root = b.createModule(.{ .root_source_file = ctx.path("src/test_gliner25_fast_f32.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var fast_imports = tests.root_module.import_table.iterator();
        while (fast_imports.next()) |entry| fast_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        fast_root.link_libc = true;
        const fast_tests = b.addTest(.{ .root_module = fast_root, .filters = &.{"GLiNER fast FP32"} });
        const fast_run = ctx.addRunArtifact(fast_tests);
        fast_run.setEnvironmentVariable("ANTFLY_REQUIRE_CUDA_TESTS", "1");
        ctx.step("test-gliner25-fast-f32", "Require CUDA and validate accurate Tensor Core projections").dependOn(&fast_run.step);
        const attention_root = b.createModule(.{ .root_source_file = ctx.path("src/test_gliner25_fp32_attention.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var imports = tests.root_module.import_table.iterator();
        while (imports.next()) |entry| attention_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        attention_root.link_libc = true;
        const attention_tests = b.addTest(.{ .root_module = attention_root, .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple }, .filters = &.{ "GLiNER FP32 attention", "GLiNER fast FP32", "GLiNER BF16 attention", "GLiNER BF16 projections", "GLiNER BF16 relative cache", "GLiNER BF16 bias", "GLiNER BF16 norm", "GLiNER CUDA long document", "gliner boundary shared pool stable ties", "GLiNER experimental banded", "GLiNER experimental parallel", "GLiNER shared pool", "GLiNER BF16 FFN", "GLiNER BF16 encoder upload", "GLiNER BF16 optional", "CUDA vendor cache descriptor destruction", "CUDA vendor captured GEMM", "BF16 deferred", "DeBERTa native bucketed relative", "GPU boundary request groups distinct ragged inputs within physical limits", "gliner boundary optimized required outputs preserve only requested record work", "embeddinggemma2 CUDA tuned BF16 GEMM caches and replays fresh inputs", "LightOnOCR3 CUDA bounded GEMM" } });
        ctx.step("gliner25-fp32-attention-test-build", "Build focused GLiNER CUDA tests for a serialized GPU run").dependOn(&b.addInstallArtifact(attention_tests, .{}).step);
        const attention_run = ctx.addRunArtifact(attention_tests);
        attention_run.setEnvironmentVariable("ANTFLY_REQUIRE_CUDA_TESTS", "1");
        ctx.step("test-gliner25-fp32-attention", "Require CUDA and validate bounded FP32 attention against CPU").dependOn(&attention_run.step);
    }
    if (ctx.graph.inference_client_mod) |mod| {
        tests.root_module.addImport("inference_client", mod);
    }
    if (ctx.backend.enable_system_blas) {
        runtime_build.configureSystemBlas(b, tests.root_module, ctx.target, ctx.backend.blas_root);
    }
    // No-copy host buffer wrapping can succeed even for misaligned pointers
    // on some devices. Exercise the copied-output fallback deterministically.
    if (ctx.backend.enable_metal) tests.root_module.addCMacro("ANTFLY_METAL_TEST_FORCE_HOST_OUTPUT_COPY", "1");
    runtime_build.configureMetal(b, tests.root_module, ctx.target, ctx.backend.enable_metal, ctx.paths);
    runtime_build.configureCudaVideo(b, tests.root_module, ctx.target, ctx.backend.enable_cuda, ctx.paths);
    tests.root_module.link_libc = ctx.backend.link_libc;

    // Reuse the exact configured test module and runner without requesting an
    // emitted binary. This performs semantic checking without LLVM or linking.
    const test_check = b.addTest(.{
        .name = "inference-test-check",
        .root_module = tests.root_module,
        .filters = main_test_filters,
        .test_runner = runtime_filter_test_runner,
        .max_rss = tests.step.max_rss,
    });
    ctx.step("check-inference-tests", "Type-check the inference tests without emitting a binary").dependOn(&test_check.step);

    // Keep the standalone server's CLI and configuration parsing covered too.
    // `src/inference.zig` does not import `src/main.zig`, so tests declared by
    // the executable root otherwise compile only when invoked manually.
    // The CLI test root measured about 5 GiB; retain accelerator headroom.
    const cli_tests = b.addTest(.{
        .max_rss = @as(usize, if (ctx.hasAccelerator()) 7 else 6) * 1024 * 1024 * 1024,
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/main.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
        .filters = main_test_filters,
        .test_runner = runtime_filter_test_runner,
    });
    cli_tests.root_module.strip = ctx.strip;
    cli_tests.root_module.addImport("build_info", ctx.graph.build_info_mod);
    cli_tests.root_module.addImport("inference", ctx.graph.inference_mod);
    cli_tests.root_module.addImport("build_options", ctx.graph.build_options_mod);
    cli_tests.root_module.addImport("structlog", ctx.graph.structlog_mod);
    cli_tests.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
    cli_tests.root_module.link_libc = ctx.backend.link_libc;

    const run_cli_tests = ctx.addRunArtifact(cli_tests);
    // Runtime passthrough arguments arrive after Zig 0.17's configure phase.
    // The library runner remains strict; its default-only CLI companion may
    // be empty only when an explicit include selector matches no CLI test.
    run_cli_tests.addArg("--allow-empty-filtered-suite");
    for (selected_test_filters) |filter| {
        run_cli_tests.addArgs(&.{ "--test-filter", filter });
    }
    build_test_filters.addRuntimeControls(run_cli_tests, ctx.args orelse &.{});
    // Keep the Gemma CUDA upload/dispatch regression loop independent of
    // unrelated library suites, while retaining the normal runtime imports.
    const gemma_cuda_tests = b.addTest(.{
        .name = "gemma4-cuda-tests",
        .root_module = tests.root_module,
        .filters = &.{ "Gemma4 CUDA", "embeddinggemma2 CUDA model constants", "embeddinggemma2 CUDA constant snapshots", "generated CUDA tiled64", "generated CUDA score prework", "generated CUDA paged score prework", "E4B shared KV prefill", "detect clip gemma4", "warm generator admission metadata", "explicit load policy placement", "model selection resident sessions and load flights", "compatibility signature", "compatibility backend candidates", "CUDA greedy graph output", "CUDA suppressed argmax", "CUDA graph", "clearing CUDA graph capture", "CUDA persistent buffer reallocation", "split-K replay rejection", "uncompressed CUDA KV capacity", "CUDA capture defaults", "CUDA temp arena" },
        .test_runner = runtime_filter_test_runner,
        .max_rss = 7 * 1024 * 1024 * 1024,
    });
    ctx.step("test-gemma4-cuda", "Verify Gemma CUDA raw weights, compact projector and attention dispatch")
        .dependOn(&ctx.addRunArtifact(gemma_cuda_tests).step);

    const gemma_ple_host_tests = b.addTest(.{
        .name = "gemma4-ple-host-tests",
        .root_module = tests.root_module,
        .filters = &.{ "Gemma4 CUDA host PLE", "admission lease releases transient", "admission resource budget mirrors", "embeddinggemma2 stage supplements", "embeddinggemma2 stage admission reduces", "reader admitted owner caches domain" },
        .test_runner = runtime_filter_test_runner,
        .max_rss = @as(usize, if (ctx.backend.enable_cuda and ctx.target.result.cpu.arch == .aarch64) 16 else 7) * 1024 * 1024 * 1024,
    });
    const run_gemma_ple_host_tests = ctx.addRunArtifact(gemma_ple_host_tests);
    build_test_filters.addRuntimeControls(run_gemma_ple_host_tests, ctx.args orelse &.{});
    ctx.step("test-gemma4-ple-host", "Verify mapped PLE ownership, admission, gathers and CUDA graph replay")
        .dependOn(&run_gemma_ple_host_tests.step);

    const run_tests = ctx.addRunArtifact(tests);
    const evidence_module = b.createModule(.{
        .root_source_file = ctx.path("src/pipelines/grammar.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
        .strip = ctx.strip,
    });
    evidence_module.addImport("inference_tokenizer", ctx.graph.inference_tokenizer_mod);
    const evidence_tests = b.addTest(.{ .root_module = evidence_module, .filters = &.{ "canonical evidence", "gbnf", "json schema grammar" } });
    const run_evidence_tests = ctx.addRunArtifact(evidence_tests);
    run_tests.step.dependOn(&run_evidence_tests.step);
    ctx.step("test-structured-token-evidence", "Check canonical finite-value token admission and masking").dependOn(&run_evidence_tests.step);
    const structured_module = ctx.graph.inference_mod.import_table.get("antfly_structured").?;
    const attribution_module = b.createModule(.{ .root_source_file = structured_module.root_source_file, .target = ctx.target, .optimize = ctx.optimize });
    for (structured_module.import_table.keys(), structured_module.import_table.values()) |name, module| attribution_module.addImport(name, module);
    const attribution_tests = b.addTest(.{ .root_module = attribution_module, .filters = &.{"gemma native"} });
    const run_attribution_tests = ctx.addRunArtifact(attribution_tests);
    ctx.step("test-structured-attribution", "Check real native finite-value evidence attribution").dependOn(&run_attribution_tests.step);
    const token_bytes_step = ctx.step("test-token-bytes", "Check additive tokenizer bytes without sequence cleanup");
    for ([_]*std.Build.Module{ ctx.graph.inference_tokenizer_mod, ctx.graph.inference_hf_tokenizer_mod }, 0..) |source, i| {
        const root = if (i == 0) b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tokenizer/src/sentencepiece.zig" })) else source.root_source_file;
        const module = b.createModule(.{ .root_source_file = root, .target = ctx.target, .optimize = ctx.optimize, .strip = ctx.strip });
        for (source.import_table.keys(), source.import_table.values()) |name, dependency| module.addImport(name, dependency);
        const token_tests = b.addTest(.{ .root_module = module, .filters = &.{"raw token bytes"} });
        const run = ctx.addRunArtifact(token_tests);
        token_bytes_step.dependOn(&run.step);
        run_tests.step.dependOn(&run.step);
    }
    // Keep backend packaging covered even when CUDA implementation tests are
    // excluded. A CPU/Metal test product must not retain a device image.
    const context_tests = b.addTest(.{
        .name = "inference-context-tests",
        .root_module = tests.root_module,
        .filters = &.{"server.context_management."},
        .test_runner = runtime_filter_test_runner,
        .max_rss = 6 * 1024 * 1024 * 1024,
    });
    ctx.step("test-context-management", "Verify native context adapter and checkpoint contracts").dependOn(&ctx.addRunArtifact(context_tests).step);
    const artifact_module = b.createModule(.{
        .root_source_file = ctx.path("src/ops/cuda/artifact.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
        .strip = ctx.strip,
    });
    artifact_module.addImport("build_options", ctx.graph.qualification_build_options_mod);
    const artifact_tests = b.addTest(.{ .root_module = artifact_module });
    const run_artifact_tests = ctx.addRunArtifact(artifact_tests);
    run_tests.step.dependOn(&run_artifact_tests.step);
    ctx.step("test-cuda-artifact", "Check that CUDA device images match the enabled backend").dependOn(&run_artifact_tests.step);
    for (selected_test_filters) |filter| {
        run_tests.addArgs(&.{ "--test-filter", filter });
    }
    build_test_filters.addRuntimeControls(run_tests, ctx.args orelse &.{});
    // Focused inference invocations retain their historical reachability;
    // the default gates assign these tests to the shared finetuning owner.
    if (selected_test_filters.len == 0) {
        for (@import("finetune/tests.zig").inference_overlap_filters) |filter|
            run_tests.addArgs(&.{ "--skip-test-filter", filter });
        for (execution_batch_filters ++ cuda_lifecycle_filters ++ executor_microbatch_filters) |filter|
            run_tests.addArgs(&.{ "--skip-test-filter", filter });
    }
    return .{
        .tests = tests,
        .selected_test_filters = selected_test_filters,
        .run_tests = run_tests,
        .run_cli_tests = run_cli_tests,
        .run_gliner25_fuzz_tests = addGliner25Fuzz(ctx),
    };
}

pub const Checks = struct {
    codegen: *std.Build.Step.Run,
    cuda_source: *std.Build.Step.Run,
    metal_runtime: *std.Build.Step.Run,
    bge_benchmark: *std.Build.Step.Run,
};

pub fn addDefault(ctx: Context, suite: Suite, checks: Checks) *std.Build.Step {
    const b = ctx.b;
    const selected_test_filters = suite.selected_test_filters;
    const run_tests = suite.run_tests;
    const run_cli_tests = suite.run_cli_tests;
    const quant_kernel_codegen_test_check = checks.codegen;
    const cuda_artifact_source_policy_check = checks.cuda_source;
    const run_quant_kernel_metal_runtime_check_tests = checks.metal_runtime;
    const run_bge_m3_e2e_bench_tests = checks.bge_benchmark;
    const test_step = ctx.step("test", "Run unit tests");
    const media_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/media/inference_test_root.zig" })),
        .target = ctx.target,
        .optimize = ctx.optimize,
    }) });
    const media_step = ctx.step("test-video-media", "Run bounded media and NVDEC callback tests without a GPU");
    media_step.dependOn(&ctx.addRunArtifact(media_tests).step);
    if (ctx.target.result.os.tag == .linux) {
        const callbacks = b.addExecutable(.{ .name = "video-decode-callback-tests", .root_module = b.createModule(.{
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = true,
        }) });
        callbacks.root_module.addCSourceFile(.{ .file = ctx.path("tests/video_decode_test.c"), .flags = &.{ "-std=c11", "-Wall", "-Wextra", "-Werror", "-UNDEBUG" } });
        const run_callbacks = ctx.addRunArtifact(callbacks);
        media_step.dependOn(&run_callbacks.step);
        test_step.dependOn(&run_callbacks.step);
    }
    // Shared container/source tests run once through lib-test's test-media.
    // test-video-media retains the complete focused suite, including callbacks.
    const cooperative_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cooperative_admission.zig"), .target = ctx.target, .optimize = ctx.optimize });
    var cooperative_imports = suite.tests.root_module.import_table.iterator();
    while (cooperative_imports.next()) |entry| cooperative_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    cooperative_root.link_libc = true;
    const cooperative_tests = b.addTest(.{ .root_module = cooperative_root, .filters = &.{"cooperative sustained"} });
    const run_cooperative_tests = ctx.addRunArtifact(cooperative_tests);
    test_step.dependOn(&run_cooperative_tests.step);
    ctx.step("test-cooperative-admission", "Verify sustained cooperative/exclusive turnover and queued deadlines").dependOn(&run_cooperative_tests.step);
    const batch_root = b.createModule(.{ .root_source_file = ctx.path("src/test_execution_batch.zig"), .target = ctx.target, .optimize = ctx.optimize });
    var batch_imports = suite.tests.root_module.import_table.iterator();
    while (batch_imports.next()) |entry| batch_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    batch_root.link_libc = true;
    // The expanded aarch64 Debug suite peaks at 3.7 GB; reserve 6 GiB for cold CI.
    const native_arm_cuda_fast = b.graph.host.result.os.tag == .linux and b.graph.host.result.cpu.arch == .aarch64 and
        ctx.target.result.os.tag == .linux and ctx.target.result.cpu.arch == .aarch64 and
        ctx.backend.enable_cuda and !ctx.backend.enable_metal and !ctx.backend.enable_pjrt and ctx.optimize == .fast;
    // The unstripped GB10 ReleaseFast execution-batch compile peaked at
    // 7,697,432,576 bytes. Reserve 25% headroom for this configuration.
    const batch_compile_gib: usize = if (native_arm_cuda_fast and !ctx.strip) 9 else 6;
    const batch_tests = b.addTest(.{ .max_rss = batch_compile_gib * 1024 * 1024 * 1024, .root_module = batch_root, .filters = &(execution_batch_filters ++ [_][]const u8{"test_0"}) });
    const run_batch_tests = ctx.addRunArtifact(batch_tests);
    test_step.dependOn(&run_batch_tests.step);
    ctx.step("test-execution-batch", "Verify cohort budgets, scope retirement and decode arithmetic without a GPU").dependOn(&run_batch_tests.step);
    const placement_tests = b.addTest(.{ .max_rss = 6 * 1024 * 1024 * 1024, .root_module = batch_root, .filters = &.{"generation placement"} });
    ctx.step("test-generation-placement", "Verify worker placement metadata without loading models").dependOn(&ctx.addRunArtifact(placement_tests).step);
    const head_tests = b.addTest(.{ .max_rss = 6 * 1024 * 1024 * 1024, .root_module = batch_root, .filters = &.{"CUDA E4B paired head hardware arithmetic"} });
    const run_head = ctx.addRunArtifact(head_tests);
    run_head.setEnvironmentVariable("ANTFLY_TEST_CUDA_GEMMA_PAIRED_HEAD", "1");
    ctx.step("test-gemma-paired-head", "Verify paired Gemma output-head arithmetic on CUDA hardware").dependOn(&run_head.step);
    const training_graph_root = b.createModule(.{ .root_source_file = ctx.path("src/test_training_graph.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true });
    var training_graph_imports = suite.tests.root_module.import_table.iterator();
    while (training_graph_imports.next()) |entry| training_graph_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    const training_graph_tests = b.addTest(.{
        .root_module = training_graph_root,
        .filters = &.{ "plan compute", "primitive elementwise", "GLiDE CUDA vision", "GLiDE CUDA hybrid adjoints", "CUDA generic paged attention reads authoritative", "CUDA eager paged attention splits", "stateful: paged attention", "stateful: causal attention", "CompiledTrainSession", "seeded training", "recomputed training", "buildForwardGraph:", "qwen3_5", "decoder graph cache", "cached decoder graph preparation", "model program capture", "TracingCompute", "arena placement", "buffer plan", "EmbeddingGemma2 CUDA tape", "EmbeddingGemma2 projection", "EmbeddingGemma2 objective", "EmbeddingGemma2 checkpoint", "EmbeddingGemma2 SplitMix", "EmbeddingGemma2 optimizer", "EmbeddingGemma2 resident adapter", "packed Adam", "EG2 checkpoint", "owned staging", "CUDA command workspace", "layout planner" },
    });
    ctx.step("test-training-graph", "Check semantic plan capture, autodiff, buffer reuse and checkpoint layouts").dependOn(&ctx.addRunArtifact(training_graph_tests).step);
    const lifecycle_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_allocation_lifecycle.zig"), .target = ctx.target, .optimize = ctx.optimize });
    var lifecycle_imports = suite.tests.root_module.import_table.iterator();
    while (lifecycle_imports.next()) |entry| lifecycle_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    lifecycle_root.link_libc = true;
    const lifecycle_tests = b.addTest(.{ .root_module = lifecycle_root, .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple }, .filters = &(cuda_lifecycle_filters ++ [_][]const u8{"test_0"}) });
    const run_lifecycle_tests = ctx.addRunArtifact(lifecycle_tests);
    test_step.dependOn(&run_lifecycle_tests.step);
    ctx.step("test-cuda-allocation-lifecycle", "Verify failed-free quarantine across primary-context lifetimes without a GPU").dependOn(&run_lifecycle_tests.step);
    const hybrid_kv_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_hybrid_kv.zig"), .target = ctx.target, .optimize = ctx.optimize });
    var hybrid_kv_imports = suite.tests.root_module.import_table.iterator();
    while (hybrid_kv_imports.next()) |entry| hybrid_kv_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    hybrid_kv_root.link_libc = true;
    const hybrid_kv_host_tests = b.addTest(.{
        .root_module = hybrid_kv_root,
        .filters = &.{ "test_0", "resident pair fitting", "runtime.kv.hybrid_paged.test.hybrid paged KV", "runtime.kv.storage_runtime.test.checked sequence release", "runtime.kv.writable_blocks.test.prepared KV" },
    });
    ctx.step("test-hybrid-kv", "Verify bounded hybrid page tables and prepared KV transactions").dependOn(&ctx.addRunArtifact(hybrid_kv_host_tests).step);
    const inkling2_root = b.createModule(.{ .root_source_file = ctx.path("src/test_inkling2_checkpoint.zig"), .target = ctx.target, .optimize = ctx.optimize });
    inkling2_root.addImport("antfly_platform", ctx.graph.platform_mod);
    inkling2_root.addImport("antfly_tile", ctx.graph.tile_mod);
    inkling2_root.link_libc = true;
    const inkling2_tests = b.addTest(.{ .root_module = inkling2_root, .filters = &.{"Inkling 2 Mini validates"} });
    const run_inkling2 = ctx.addRunArtifact(inkling2_tests);
    run_inkling2.has_side_effects = true;
    ctx.step("test-inkling2-checkpoint", "Validate the Inkling 2 Mini decoder geometry against the released header").dependOn(&run_inkling2.step);
    if (ctx.backend.enable_cuda or ctx.backend.enable_metal) {
        const inkling_ops_root = b.createModule(.{ .root_source_file = ctx.path("src/test_inkling2_ops_release.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var inkling_ops_imports = suite.tests.root_module.import_table.iterator();
        while (inkling_ops_imports.next()) |entry| inkling_ops_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        inkling_ops_root.link_libc = true;
        const inkling_ops_test = b.addTest(.{
            .root_module = inkling_ops_root,
            .filters = &.{"Inkling 2 ops"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_inkling_ops = ctx.addRunArtifact(inkling_ops_test);
        run_inkling_ops.has_side_effects = true;
        ctx.step("test-inkling2-ops-release", "Run the Inkling 2 ops forward with the released weights on the GPU backend").dependOn(&run_inkling_ops.step);
        const install_inkling_ops = b.addInstallArtifact(inkling_ops_test, .{ .dest_sub_path = "test-inkling2-ops-release" });
        ctx.step("install-test-inkling2-ops-release", "Install the Inkling 2 ops released-weight test binary").dependOn(&install_inkling_ops.step);
    }
    if (ctx.backend.enable_cuda) {
        const inkling_attention_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_inkling2_attention.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var inkling_attention_imports = suite.tests.root_module.import_table.iterator();
        while (inkling_attention_imports.next()) |entry| inkling_attention_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        inkling_attention_root.link_libc = true;
        const inkling_attention_test = b.addTest(.{
            .root_module = inkling_attention_root,
            .filters = &.{"CUDA Inkling 2 runs resident"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_inkling_attention = ctx.addRunArtifact(inkling_attention_test);
        run_inkling_attention.has_side_effects = true;
        ctx.step("test-cuda-inkling2-attention", "Run Inkling local and global checkpoint attention with staged CUDA KV").dependOn(&run_inkling_attention.step);
        const inkling_decoder_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_inkling2_decoder.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var inkling_decoder_imports = suite.tests.root_module.import_table.iterator();
        while (inkling_decoder_imports.next()) |entry| inkling_decoder_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        inkling_decoder_root.link_libc = true;
        const inkling_decoder_test = b.addTest(.{
            .root_module = inkling_decoder_root,
            .filters = &.{ "CUDA Inkling 2 runs the fixed loop", "CUDA BF16 patch norm reads", "CUDA BF16 bidirectional attention", "CUDA Q8 block attention projections", "CUDA Inkling 2 Q8 block attention", "paged relative decode shares" },
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_inkling_decoder = ctx.addRunArtifact(inkling_decoder_test);
        run_inkling_decoder.has_side_effects = true;
        ctx.step("test-cuda-inkling2-decoder", "Run Inkling 2 text and vision with the released CUDA weights").dependOn(&run_inkling_decoder.step);
        const paged_relative_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_paged_relative_attention.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var paged_relative_imports = suite.tests.root_module.import_table.iterator();
        while (paged_relative_imports.next()) |entry| paged_relative_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        paged_relative_root.link_libc = true;
        const paged_relative_test = b.addTest(.{
            .root_module = paged_relative_root,
            .filters = &.{ "CUDA paged relative attention", "CUDA four-tap convolution", "CUDA reference L2 clipping" },
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_paged_relative = ctx.addRunArtifact(paged_relative_test);
        run_paged_relative.has_side_effects = true;
        ctx.step("test-cuda-paged-relative-attention", "Verify BF16 paged relative GQA and its staged short convolution").dependOn(&run_paged_relative.step);
        const relative_training_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_causal_relative_gqa_training.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true });
        var relative_training_imports = suite.tests.root_module.import_table.iterator();
        while (relative_training_imports.next()) |entry| relative_training_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const relative_training_test = b.addTest(.{
            .root_module = relative_training_root,
            .filters = &.{"CUDA causal relative GQA training"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_relative_training = ctx.addRunArtifact(relative_training_test);
        run_relative_training.has_side_effects = true;
        ctx.step("test-cuda-causal-relative-gqa-training", "Compare the resident GQA forward and adjoints with the offline oracle").dependOn(&run_relative_training.step);
        const readout_training_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_inkling2_backward_readout.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true });
        var readout_training_imports = suite.tests.root_module.import_table.iterator();
        while (readout_training_imports.next()) |entry| readout_training_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const readout_training_test = b.addTest(.{
            .root_module = readout_training_root,
            .filters = &.{"CUDA Inkling 2 vocabulary loss"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_readout_training = ctx.addRunArtifact(readout_training_test);
        run_readout_training.has_side_effects = true;
        ctx.step("test-cuda-inkling2-backward-readout", "Run native Inkling 2 vocabulary loss, decoder adjoints, and all-adapter updates").dependOn(&run_readout_training.step);
        const inkling_moe_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_inkling2_moe.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var inkling_moe_imports = suite.tests.root_module.import_table.iterator();
        while (inkling_moe_imports.next()) |entry| inkling_moe_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        inkling_moe_root.link_libc = true;
        const inkling_moe_test = b.addTest(.{
            .root_module = inkling_moe_root,
            .filters = &.{ "CUDA Inkling 2 loads and executes", "CUDA Inkling 2 replays a captured expert backward pass" },
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_inkling_moe = ctx.addRunArtifact(inkling_moe_test);
        run_inkling_moe.has_side_effects = true;
        ctx.step("test-cuda-inkling2-moe", "Load and execute both Inkling 2 expert formats from the full checkpoint").dependOn(&run_inkling_moe.step);
        const vocab_training_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_frozen_head_training.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true });
        var vocab_training_imports = suite.tests.root_module.import_table.iterator();
        while (vocab_training_imports.next()) |entry| vocab_training_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const vocab_training_test = b.addTest(.{
            .root_module = vocab_training_root,
            .filters = &.{"CUDA frozen vocabulary LoRA"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_vocab_training = ctx.addRunArtifact(vocab_training_test);
        run_vocab_training.has_side_effects = true;
        ctx.step("test-cuda-frozen-head-training", "Check native CUDA vocabulary-head LoRA loss and gradients").dependOn(&run_vocab_training.step);
        const routed_projection_root = b.createModule(.{ .root_source_file = ctx.path("src/test_cuda_routed_projection.zig"), .target = ctx.target, .optimize = ctx.optimize });
        var projection_imports = suite.tests.root_module.import_table.iterator();
        while (projection_imports.next()) |entry| routed_projection_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        routed_projection_root.link_libc = true;
        const routed_projection_test = b.addTest(.{
            .root_module = routed_projection_root,
            .filters = &.{"CUDA routed block scaled projection"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_routed_projection = ctx.addRunArtifact(routed_projection_test);
        run_routed_projection.has_side_effects = true;
        ctx.step("test-cuda-routed-projection", "Verify CUDA expert projection against released packed checkpoint rows").dependOn(&run_routed_projection.step);
        const hybrid_kv_cuda_tests = b.addTest(.{
            .root_module = hybrid_kv_root,
            .filters = &.{"CUDA hybrid paged KV"},
            .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
        });
        const run_hybrid_kv_cuda = ctx.addRunArtifact(hybrid_kv_cuda_tests);
        run_hybrid_kv_cuda.has_side_effects = true;
        ctx.step("test-cuda-hybrid-kv", "Require CUDA and verify BF16 hybrid KV payloads at 32K").dependOn(&run_hybrid_kv_cuda.step);
    }
    const microbatch_root = b.createModule(.{ .root_source_file = ctx.path("src/test_executor_microbatch.zig"), .target = ctx.target, .optimize = ctx.optimize });
    var microbatch_imports = suite.tests.root_module.import_table.iterator();
    while (microbatch_imports.next()) |entry| microbatch_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    microbatch_root.link_libc = true;
    // Native ARM macOS peaks: Debug Metal 5,827,739,648 bytes,
    // ReleaseSafe CPU 5,713,297,408 bytes and Metal
    // 7,442,055,168 bytes, ReleaseFast CPU 5,376,081,920 bytes and Metal
    // 6,102,368,256 bytes.
    // Native ARM Linux ReleaseFast CUDA peaked at 10,340,761,600 bytes.
    // Reserve 10% headroom rounded to 128 MiB for measured configurations.
    const measured_microbatch_macos = b.graph.host.result.os.tag == .macos and b.graph.host.result.cpu.arch == .aarch64 and
        ctx.target.result.os.tag == .macos and ctx.target.result.cpu.arch == .aarch64 and
        ctx.backend.enable_native and !ctx.backend.enable_cuda and !ctx.backend.enable_pjrt;
    const microbatch_compile_mib: usize = if (measured_microbatch_macos and ctx.optimize == .debug and ctx.backend.enable_metal)
        6144
    else if (measured_microbatch_macos and ctx.optimize == .safe)
        if (ctx.backend.enable_metal) 7808 else 6016
    else if (measured_microbatch_macos and ctx.optimize == .fast)
        if (ctx.backend.enable_metal) 6528 else 5760
    else if (native_arm_cuda_fast)
        10_880
    else
        4096;
    const microbatch_tests = b.addTest(.{ .max_rss = microbatch_compile_mib * 1024 * 1024, .root_module = microbatch_root, .filters = &(executor_microbatch_filters ++ [_][]const u8{"test_0"}) });
    const run_microbatch_tests = ctx.addRunArtifact(microbatch_tests);
    // This cohort includes actual provider/device discovery and retirement.
    // A cached skip must not stand in for the current execution environment.
    run_microbatch_tests.has_side_effects = true;
    test_step.dependOn(&run_microbatch_tests.step);
    ctx.step("test-executor-microbatch", "Verify executor batching, GLiNER adapters, row ownership, capacity and cancellation").dependOn(&run_microbatch_tests.step);
    if (ctx.backend.enable_metal) {
        const routed_metal = b.addTest(.{ .root_module = suite.tests.root_module, .filters = &.{ "Metal routed block-scaled projection", "Inkling chat frontend", "Inkling directory metadata", "Metal paged relative attention", "Metal causal depthwise stencil", "Metal dense BF16 projection", "Inkling Metal checkpoint adapter", "Inkling attention weights", "Inkling Metal attention weights", "Metal BF16 residual mixing", "Metal gated residual", "Inkling Metal controller checkpoint", "Metal BF16 residual sum", "Metal full-width BF16 RMS", "Inkling Metal decoder endpoints", "Inkling Metal residual stack", "Inkling Metal resident decoder" } });
        const run_routed_metal = ctx.addRunArtifact(routed_metal);
        run_routed_metal.has_side_effects = true;
        ctx.step("test-metal-routed-projection", "Verify packed routed projections in a physical Metal frame").dependOn(&run_routed_metal.step);
    }
    const inference_unit = ctx.step("test-inference-unit", "Run inference unit tests with optional filters, without independent library suites");
    inference_unit.dependOn(&run_tests.step);
    ctx.step("test-inference-focused", "Run the inference test executable with -Dtest-filter, without standalone executor suites").dependOn(&run_tests.step);
    inference_unit.dependOn(&run_microbatch_tests.step);
    inference_unit.dependOn(&run_lifecycle_tests.step);
    inference_unit.dependOn(&run_batch_tests.step);
    inference_unit.dependOn(&run_cooperative_tests.step);
    const cancellation_e2e_step = ctx.step("test-cancellation-e2e", "Run HTTP inference cancellation and worker recovery E2E tests");
    if (ctx.target.result.os.tag == .linux or ctx.target.result.os.tag == .macos) {
        const fixture = b.addExecutable(.{
            .name = "inference-cancellation-fixture",
            // The CPU fixture reached 4.74 GB after the runtime I/O migration,
            // and the Debug Metal fixture 9,414,246,400 bytes. Keep headroom
            // so parallel builds reserve its observed footprint.
            .max_rss = @as(usize, if (ctx.hasAccelerator()) 10 else 6) * 1024 * 1024 * 1024,
            .root_module = b.createModule(.{
                .root_source_file = ctx.path("tests/cancellation_fixture.zig"),
                .target = ctx.target,
                .optimize = ctx.optimize,
            }),
        });
        ctx.graph.linkBuildInfo(fixture.root_module);
        fixture.root_module.addImport("inference", ctx.graph.inference_mod);
        fixture.root_module.addImport("httpx", ctx.graph.httpx_mod);
        fixture.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
        fixture.root_module.link_libc = true;
        const integration = ctx.add_native_process_test(b, fixture, ctx.path("tests/test_cancellation_e2e.py"));
        cancellation_e2e_step.dependOn(integration);
        if (selected_test_filters.len == 0) test_step.dependOn(cancellation_e2e_step);
    }
    test_step.dependOn(&quant_kernel_codegen_test_check.step);
    test_step.dependOn(&cuda_artifact_source_policy_check.step);
    test_step.dependOn(&run_quant_kernel_metal_runtime_check_tests.step);
    test_step.dependOn(&run_tests.step);
    const laya_cuda_tests = b.addTest(.{
        .name = "laya-cuda-tests",
        .max_rss = 9 * 1024 * 1024 * 1024,
        .root_module = suite.tests.root_module,
        .filters = &.{ "laya ", "cuda support gate", "readiness inventory" },
        .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    const install_laya_cuda_tests = b.addInstallArtifact(laya_cuda_tests, .{});
    ctx.step("laya-cuda-test-build", "Build Laya CUDA qualification executable without running it").dependOn(&install_laya_cuda_tests.step);
    const run_laya_cuda_tests = ctx.addRunArtifact(laya_cuda_tests);
    run_laya_cuda_tests.setEnvironmentVariable("ANTFLY_LAYA_REQUIRE_TESTS", "1");
    run_laya_cuda_tests.setEnvironmentVariable("ANTFLY_LAYA_BACKEND", "cuda");
    ctx.step("laya-cuda-test", "Require CUDA and pinned Laya fixtures").dependOn(&run_laya_cuda_tests.step);
    // Dedicated hardware gate: reuse the inference test module and frozen
    // CPU/Metal exercises, but missing CUDA must never become a successful skip.
    const gliner25_cuda_tests = b.addTest(.{
        .name = "gliner25-cuda-tests",
        .max_rss = 7 * 1024 * 1024 * 1024,
        .root_module = suite.tests.root_module,
        .filters = &.{ "CUDA boundary", "deberta training CUDA", "trainer CUDA", "adapter CUDA" },
        .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    const run_gliner25_cuda_tests = ctx.addRunArtifact(gliner25_cuda_tests);
    run_gliner25_cuda_tests.setEnvironmentVariable("ANTFLY_REQUIRE_CUDA_TESTS", "1");
    const cuda_step = ctx.step("test-gliner25-cuda", "Run required-hardware GLiNER2.5 CUDA parity, optimizer and lifecycle tests");
    cuda_step.dependOn(&run_gliner25_cuda_tests.step);
    cuda_step.dependOn(&quant_kernel_codegen_test_check.step);
    cuda_step.dependOn(&cuda_artifact_source_policy_check.step);
    // Serving qualification is separate from the optimizer/kernel gate above.
    // A passing run requires real pinned artifacts and the production policy;
    // opt-in fixtures must not silently turn a release gate into skips.
    const production_cuda_filters = [_][]const u8{
        "production CUDA required artifacts",
        "CUDA pinned base full inference",
        "CUDA pinned multi full inference",
        "GLiNER bounded window composition pinned CUDA",
        "frozen CUDA family profiles",
        "CUDA boundary multi profiles",
        "CUDA boundary batch rows",
        "GLiNER production CUDA distinct input batches",
        "Decide published checkpoint",
        "Decide Q8 published bundle",
        "Decide Q8 CUDA classification oracle",
        "GLiNER2.5-Decide native parity",
        "Decide Q8 CUDA qualification binds",
        "Decide CUDA legacy geometry",
        "exact DeBERTa CUDA qualification",
        "GLiNER2.5-Decide CUDA classification oracle parity",
        "GLiNER production CUDA typed decisions",
        "GLiNER production CUDA extraction through concurrent HTTP",
        "pinned CUDA extraction direct and HTTP",
    };
    // Keep the original Decide batch/cancellation gate runnable on smaller
    // hosts without admitting the complete 24 GiB family compiler closure.
    const decide_serving_tests = b.addTest(.{
        .name = "gliner25-decide-cuda-serving-tests",
        .max_rss = 11 * 1024 * 1024 * 1024,
        .root_module = suite.tests.root_module,
        .filters = &.{ "Decide CUDA serving required artifact", "Decide CUDA execution batches", "model listing reports an unreadable model", "executor contract failures preserve", "gliner span configuration diagnostics", "span GLiNER native config", "always-download files pull the GLiNER2.5 boundary encoder", "GLiNER production CUDA distinct input batches Decide", "GLiNER2.5-Decide CUDA classification oracle parity", "qualified FP32 attention policy", "Decide Q8 CUDA qualification binds", "Decide CUDA legacy geometry", "Decide Q8 projection mirrors", "Decide Q8 mirror admission", "GLiNER Decide CUDA Q8 half staging", "GLiNER Decide CUDA Q8 execution mirror" },
        .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    ctx.step("gliner25-decide-cuda-serving-test-build", "Build focused original Decide CUDA batch and cancellation tests").dependOn(&b.addInstallArtifact(decide_serving_tests, .{}).step);
    const run_decide_serving_tests = ctx.addRunArtifact(decide_serving_tests);
    run_decide_serving_tests.setEnvironmentVariable("ANTFLY_GLINER_DECIDE_REQUIRE_SERVING_TESTS", "1");
    const decide_serving_step = ctx.step("test-gliner25-decide-cuda-serving", "Require original Decide CUDA batch-32 ordering, admission and queued cancellation");
    if (ctx.backend.enable_cuda) {
        decide_serving_step.dependOn(&run_decide_serving_tests.step);
    } else {
        decide_serving_step.dependOn(&b.addFail("Decide CUDA serving tests require -Dcuda=true").step);
    }
    const gliner25_production_cuda_tests = b.addTest(.{
        .name = "gliner25-production-cuda-tests",
        .max_rss = 24 * 1024 * 1024 * 1024,
        .root_module = suite.tests.root_module,
        .filters = &production_cuda_filters,
        .test_runner = .{ .path = ctx.path("src/test_runner_filter.zig"), .mode = .simple },
    });
    ctx.step("gliner25-production-cuda-test-build", "Build pinned GLiNER2.5 production CUDA serving qualification").dependOn(&b.addInstallArtifact(gliner25_production_cuda_tests, .{}).step);
    const run_gliner25_production_cuda_tests = ctx.addRunArtifact(gliner25_production_cuda_tests);
    for (production_cuda_filters) |filter| run_gliner25_production_cuda_tests.addArgs(&.{ "--test-filter", filter });
    run_gliner25_production_cuda_tests.setEnvironmentVariable("ANTFLY_REQUIRE_CUDA_TESTS", "1");
    run_gliner25_production_cuda_tests.setEnvironmentVariable("ANTFLY_GLINER25_REQUIRE_PRODUCTION_MODELS", "1");
    run_gliner25_production_cuda_tests.setEnvironmentVariable("ANTFLY_GLINER_DECIDE_BACKEND", "cuda");
    const production_cuda_step = ctx.step("test-gliner25-production-cuda", "Require pinned GLiNER2.5 CUDA parity and production serving checks");
    if (ctx.backend.enable_cuda) {
        production_cuda_step.dependOn(&run_gliner25_production_cuda_tests.step);
    } else {
        production_cuda_step.dependOn(&b.addFail("GLiNER2.5 production CUDA qualification requires -Dcuda=true; skipped GPU tests cannot qualify serving").step);
    }
    // A focused server/library filter need not match an executable-root test.
    // The default aggregate still owns the complete executable-root suites.
    if (selected_test_filters.len == 0) {
        test_step.dependOn(&run_cli_tests.step);
        test_step.dependOn(&run_bge_m3_e2e_bench_tests.step);
        test_step.dependOn(&suite.run_gliner25_fuzz_tests.step);
    }
    return test_step;
}

pub fn addGliner25Trained(ctx: Context, gliner25_trained_check_module: *std.Build.Module) void {
    const b = ctx.b;
    const gliner25_trained_tests = b.addTest(.{
        .root_module = gliner25_trained_check_module,
        .filters = build_test_filters.select(b.allocator, ctx.args orelse &.{}, &.{"trained execution"}),
    });
    const run_gliner25_trained_tests = ctx.addRunArtifact(gliner25_trained_tests);
    ctx.step("gliner25-trained-check-test", "Test trained GLiNER2.5 execution envelopes, identity, admission and lifetimes without a model").dependOn(&run_gliner25_trained_tests.step);
}

fn addGliner25Fuzz(ctx: Context) *std.Build.Step.Run {
    const b = ctx.b;
    const no_error_tracing = b.option(bool, "gliner25-fuzz-no-error-tracing", "Work around Zig 0.16.0 fuzz runner error-trace mismatch for GLiNER25 only (use with --fuzz)") orelse false;
    // Keep the standard test runner for deterministic corpus and --fuzz runs.
    // Reuse the runtime graph's platform module so tokenizer sources have one
    // module owner even when this test imports them through multiple paths.
    const platform = ctx.graph.platform_mod;
    const ml = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/ml/src/root.zig" })),
        .target = ctx.target,
        .optimize = ctx.optimize,
    });
    ml.addImport("antfly_platform", platform);
    const tests = b.addTest(.{
        .name = "gliner25-parser-properties",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/gliner25_fuzz.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = ctx.backend.link_libc,
            .error_tracing = if (no_error_tracing) false else null,
        }),
        .filters = &.{"GLiNER25 fuzz"},
    });
    tests.root_module.addImport("antfly_runtime_abi", ctx.graph.runtime_abi_mod);
    tests.root_module.addImport("antfly_document_runs", ctx.graph.document_runs_mod);
    tests.root_module.addImport("build_options", ctx.graph.build_options_mod);
    tests.root_module.addImport("antfly_platform", platform);
    tests.root_module.addImport("antfly_runtime_abi", ctx.graph.runtime_abi_mod);
    tests.root_module.addImport("antfly_image", ctx.graph.image_mod);
    tests.root_module.addImport("antfly_extracting", ctx.graph.extracting_mod);
    tests.root_module.addImport("inference_tokenizer", ctx.graph.inference_tokenizer_mod);
    tests.root_module.addImport("inference_hf_tokenizer", ctx.graph.inference_hf_tokenizer_mod);
    tests.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    tests.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    tests.root_module.addImport("ml", ml);
    const run = ctx.addRunArtifact(tests);
    ctx.step("test-gliner25-fuzz", "Run bounded GLiNER2.5 parser, schema and document property tests").dependOn(&run.step);
    return run;
}
