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
const Context = @import("context.zig").Context;
const runtime_build = @import("runtime.zig");

/// These workloads execute NativeCompute with a CPU profile. Product accelerator
/// and server settings do not configure their options, imports, or native links.
fn createCpuComputeModule(ctx: Context, source: []const u8) *std.Build.Module {
    const module = ctx.b.createModule(.{
        .root_source_file = ctx.path(source),
        .target = ctx.target,
        .optimize = ctx.optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "antfly_runtime_abi", .module = ctx.graph.runtime_abi_mod },
            .{ .name = "antfly_document_runs", .module = ctx.graph.document_runs_mod },
            .{ .name = "antfly_decisions", .module = ctx.graph.inference_mod.import_table.get("antfly_decisions").? },
            .{ .name = "ml", .module = ctx.graph.ml_mod },
            .{ .name = "antfly_platform", .module = ctx.graph.platform_mod },
            .{ .name = "inference_linalg", .module = ctx.graph.inference_linalg_mod },
            .{ .name = "antfly_tile", .module = ctx.graph.tile_mod },
        },
    });
    module.addOptions("build_options", runtime_build.addBuildOptions(ctx.b, .{
        .enable_system_blas = ctx.backend.enable_system_blas,
        .enable_runtime_openblas = ctx.backend.enable_runtime_openblas,
        .enable_native_quant_dispatch_stats = ctx.backend.enable_native_quant_dispatch_stats,
    }));
    if (ctx.backend.enable_system_blas)
        runtime_build.configureSystemBlas(ctx.b, module, ctx.target, ctx.backend.blas_root);
    return module;
}

/// Standalone device-image qualification uses the same driver contract options
/// as other native tools, without requiring a statically linked CUDA toolkit.
pub fn addCudaFlashPrefill(ctx: Context) void {
    const module = ctx.b.createModule(.{
        .root_source_file = ctx.path("src/quant_kernel_cuda_flash_prefill_prototype.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "build_options", .module = ctx.graph.build_options_mod },
            .{ .name = "antfly_platform", .module = ctx.graph.platform_mod },
        },
    });
    const executable = ctx.b.addExecutable(.{ .name = "antfly-cuda-flash-prefill-prototype", .root_module = module });
    ctx.step("build-cuda-flash-prefill-prototype", "Build the shared CUDA Flash-prefill qualification harness").dependOn(&ctx.b.addInstallArtifact(executable, .{}).step);
    const tests = ctx.b.addTest(.{ .root_module = module });
    ctx.step("test-cuda-flash-prefill-prototype", "Test the CUDA Flash-prefill qualification contracts without a GPU").dependOn(&ctx.addRunArtifact(tests).step);
}

pub fn addPagedAttention(ctx: Context) void {
    const b = ctx.b;
    const bench_exe = b.addExecutable(.{
        .name = "antfly-inference-paged-attention-bench",
        .root_module = createCpuComputeModule(ctx, "src/paged_attention_bench.zig"),
    });

    const run_bench = ctx.addRunArtifact(bench_exe);
    run_bench.addPassthruArgs();
    const bench_step = ctx.step("bench-paged-attention", "Run the native paged-attention benchmark");
    bench_step.dependOn(&run_bench.step);
}

pub fn addTrainingAndLinalg(ctx: Context) void {
    const b = ctx.b;
    const training_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-training-bench",
        .root_module = createCpuComputeModule(ctx, "src/training_bench.zig"),
    });
    const linalg_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-linalg-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/linalg_bench.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    const run_training_bench = ctx.addRunArtifact(training_bench_exe);
    run_training_bench.addPassthruArgs();
    const training_bench_step = ctx.step("bench-training", "Run the native training benchmark");
    training_bench_step.dependOn(&run_training_bench.step);
    linalg_bench_exe.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    linalg_bench_exe.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    const run_linalg_bench = ctx.addRunArtifact(linalg_bench_exe);
    run_linalg_bench.addPassthruArgs();
    const linalg_bench_step = ctx.step("bench-linalg", "Run the shared linalg benchmark");
    linalg_bench_step.dependOn(&run_linalg_bench.step);
}

pub fn addGliner(ctx: Context) void {
    const b = ctx.b;
    const gliner2_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-gliner2-native-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner2_native.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner2_bench_exe.root_module.addImport("build_options", ctx.graph.build_options_mod);
    gliner2_bench_exe.root_module.addImport("ml", ctx.graph.ml_mod);
    if (ctx.graph.pjrt_mod) |pjrt| gliner2_bench_exe.root_module.addImport("pjrt", pjrt);
    gliner2_bench_exe.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    gliner2_bench_exe.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    gliner2_bench_exe.root_module.addImport("inference_hf_tokenizer", ctx.graph.inference_hf_tokenizer_mod);
    gliner2_bench_exe.root_module.addImport("antfly_image", ctx.graph.image_mod);
    gliner2_bench_exe.root_module.addImport("inference_audio", ctx.graph.inference_audio_mod);
    gliner2_bench_exe.root_module.addImport("protobuf", ctx.graph.protobuf_mod);
    gliner2_bench_exe.root_module.addImport("onnx_graph", ctx.graph.onnx.graph);
    gliner2_bench_exe.root_module.addImport("onnx_data", ctx.graph.onnx.data);
    gliner2_bench_exe.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
    ctx.graph.identities.addImports(gliner2_bench_exe.root_module);
    gliner2_bench_exe.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    // inference_internal already owns the native backend linkage, including
    // metal_kernels.m. Linking it again at the executable root produces
    // duplicate Metal symbols in these standalone benchmark tools.
    gliner2_bench_exe.root_module.link_libc = true;
    const run_gliner2_bench = ctx.addRunArtifact(gliner2_bench_exe);
    run_gliner2_bench.addPassthruArgs();
    const gliner2_bench_step = ctx.step("bench-gliner2-native", "Run an end-to-end GLiNER2 bench against the native backend with random weights");
    gliner2_bench_step.dependOn(&run_gliner2_bench.step);
}

pub fn addAudio(ctx: Context) void {
    const b = ctx.b;
    const audio_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-audio-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/audio_bench.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    audio_bench_exe.root_module.addImport("inference_audio", ctx.graph.inference_audio_mod);
    audio_bench_exe.root_module.link_libc = true;
    const run_audio_bench = ctx.addRunArtifact(audio_bench_exe);
    run_audio_bench.addPassthruArgs();
    const audio_bench_step = ctx.step("bench-audio", "Run the checked-in audio decode and synthesis benchmark");
    audio_bench_step.dependOn(&run_audio_bench.step);
}

pub const CreateBgeResult = struct {
    bge_m3_e2e_bench_exe: *std.Build.Step.Compile,
    tests: *std.Build.Step.Compile,
};

pub fn createBge(ctx: Context) CreateBgeResult {
    const b = ctx.b;
    const module_options: std.Build.Module.CreateOptions = .{
        .root_source_file = ctx.path("src/bench/bge_m3_bench.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
    };
    const bge_m3_e2e_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-bge-m3-e2e-bench",
        .root_module = b.createModule(module_options),
    });
    const tests = b.addTest(.{ .root_module = b.createModule(module_options) });
    const bge_m3_runtime_mod = b.createModule(.{
        .root_source_file = ctx.path("src/bge_m3_runtime.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
    });
    bge_m3_runtime_mod.addImport("antfly_runtime_abi", ctx.graph.runtime_abi_mod);
    runtime_build.addInferenceRootImports(bge_m3_runtime_mod, .{
        .build_info_mod = ctx.graph.build_info_mod,
        .identities = ctx.graph.identities,
        .build_options_mod = ctx.graph.build_options_mod,
        .json_mod = ctx.graph.json_mod,
        .httpx_mod = ctx.graph.httpx_mod,
        .inference_api_mod = ctx.graph.inference_api_mod,
        .inference_audio_mod = ctx.graph.inference_audio_mod,
        .inference_chunker_mod = ctx.graph.inference_chunker_mod,
        .jinja_mod = ctx.graph.jinja_mod,
        .inference_tokenizer_mod = ctx.graph.inference_tokenizer_mod,
        .inference_hf_tokenizer_mod = ctx.graph.inference_hf_tokenizer_mod,
        .inference_linalg_mod = ctx.graph.inference_linalg_mod,
        .tile_mod = ctx.graph.tile_mod,
        .inference_fixed_tokenizer_data_mod = ctx.graph.inference_fixed_tokenizer_data_mod,
        .jsonschema_mod = ctx.graph.jsonschema_mod,
        .scraping_mod = ctx.graph.scraping_mod,
        .image_mod = ctx.graph.image_mod,
        .ml_mod = ctx.graph.ml_mod,
        .ml_tabular_mod = ctx.graph.ml_tabular_mod,
        .prometheus_mod = ctx.graph.prometheus_mod,
        .structlog_mod = ctx.graph.structlog_mod,
        .onnx = ctx.graph.onnx,
        .pjrt_mod = ctx.graph.pjrt_mod,
        .platform_mod = ctx.graph.platform_mod,
        .protobuf_mod = ctx.graph.protobuf_mod,
        .reader_config_mod = ctx.graph.reader_config_mod,
        .inference_client_mod = ctx.graph.inference_client_mod,
    });
    bge_m3_runtime_mod.addImport("antfly_generating_openapi", ctx.graph.generating_openapi_mod);
    bge_m3_runtime_mod.addImport("antfly_extraction_openapi", ctx.graph.extraction_openapi_mod);
    bge_m3_runtime_mod.addImport("antfly_extracting", ctx.graph.extracting_mod);
    for ([_]*std.Build.Step.Compile{ bge_m3_e2e_bench_exe, tests }) |artifact| {
        artifact.root_module.addImport("build_options", ctx.graph.build_options_mod);
        artifact.root_module.addImport("ml", ctx.graph.ml_mod);
        const pjrt = if (artifact.kind.isTest()) ctx.graph.qualification_pjrt_mod else ctx.graph.pjrt_mod;
        if (pjrt) |module| artifact.root_module.addImport("pjrt", module);
        artifact.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
        artifact.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
        artifact.root_module.addImport("inference_hf_tokenizer", ctx.graph.inference_hf_tokenizer_mod);
        artifact.root_module.addImport("antfly_image", ctx.graph.image_mod);
        artifact.root_module.addImport("inference_audio", ctx.graph.inference_audio_mod);
        artifact.root_module.addImport("protobuf", ctx.graph.protobuf_mod);
        artifact.root_module.addImport("onnx_graph", ctx.graph.onnx.graph);
        artifact.root_module.addImport("onnx_data", ctx.graph.onnx.data);
        artifact.root_module.addImport("bge_m3_runtime", bge_m3_runtime_mod);
        ctx.configureNativeTool(artifact, ctx.backend.enable_metal);
    }
    return .{
        .bge_m3_e2e_bench_exe = bge_m3_e2e_bench_exe,
        .tests = tests,
    };
}

/// The root and standalone package share identical GLiNER2.5 worker modules.
/// Return the trained worker module so its protocol tests use the same imports.
pub fn addGliner25(ctx: Context) *std.Build.Module {
    const b = ctx.b;
    const core_bench = b.addExecutable(.{ .name = "antfly-gliner25-core", .root_module = b.createModule(.{
        .root_source_file = ctx.path("src/bench/gliner25_core.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
    }) });
    core_bench.root_module.strip = ctx.strip;
    core_bench.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    core_bench.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    core_bench.root_module.link_libc = true;
    ctx.step("bench-gliner25-core-build", "Build prepared GLiNER2.5 encoder/classifier comparison").dependOn(&b.addInstallArtifact(core_bench, .{}).step);
    if (ctx.backend.enable_cuda) {
        const head = b.addExecutable(.{ .name = "train-gemma4-head", .root_module = b.createModule(.{ .root_source_file = ctx.path("src/bench/gemma4_head.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true }) });
        head.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
        ctx.step("train-gemma4-head", "Build Gemma 4 frozen decoder CUDA qualification").dependOn(&b.addInstallArtifact(head, .{}).step);
    }
    const gemma4_core = b.addExecutable(.{ .name = "antfly-gemma4-core", .root_module = b.createModule(.{ .root_source_file = ctx.path("src/bench/gemma4_core.zig"), .target = ctx.target, .optimize = ctx.optimize }) });
    gemma4_core.root_module.strip = ctx.strip;
    gemma4_core.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gemma4_core.root_module.link_libc = true;
    const gemma4_check = b.addExecutable(.{ .name = "antfly-gemma4-core-check", .root_module = gemma4_core.root_module });
    ctx.step("check-gemma4-core", "Type-check the native Gemma 4 full-generation worker").dependOn(&gemma4_check.step);
    ctx.step("bench-gemma4-core-build", "Build full native Gemma 4 text/media generation benchmark").dependOn(&b.addInstallArtifact(gemma4_core, .{}).step);

    const decide_bench = b.addExecutable(.{
        .name = "antfly-inference-gliner25-decide-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_decide.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    decide_bench.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    decide_bench.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    decide_bench.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    decide_bench.root_module.link_libc = true;
    ctx.step("bench-gliner25-decide-build", "Build the loaded-model GLiNER2.5-Decide request benchmark").dependOn(&b.addInstallArtifact(decide_bench, .{}).step);
    const decide_quant_bench = b.addExecutable(.{
        .name = "antfly-inference-gliner-decide-quant-bench",
        .max_rss = 8 * 1024 * 1024 * 1024,
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner_decide_quant.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    decide_quant_bench.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    decide_quant_bench.root_module.link_libc = true;
    ctx.step("bench-gliner-decide-quant-build", "Build the offline ModernBERT GLiNER precision comparison").dependOn(&b.addInstallArtifact(decide_quant_bench, .{}).step);
    const decide_quant_tests = b.addTest(.{
        .max_rss = 6 * 1024 * 1024 * 1024,
        .root_module = ctx.graph.inference_internal_mod,
        .filters = &.{ "GLiNER Decide", "open split gliner gguf" },
    });
    ctx.step("test-gliner-decide-quant", "Test exact GLiNER Decide artifact identity and split GGUF snapshots").dependOn(&ctx.addRunArtifact(decide_quant_tests).step);
    // Use the shared optimize value for the entire dependency graph. The
    // worker refuses to compile unless that graph is ReleaseFast; forcing
    // only this executable root would leave imported kernels unoptimized.
    const gliner25_cpu_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-gliner25-cpu-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_cpu.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner25_cpu_bench_exe.root_module.addImport("build_options", ctx.graph.build_options_mod);
    gliner25_cpu_bench_exe.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_cpu_bench_exe.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    gliner25_cpu_bench_exe.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    // The imported native runtime owns backend and BLAS linkage.
    gliner25_cpu_bench_exe.root_module.link_libc = true;
    const install_gliner25_cpu_bench = b.addInstallArtifact(gliner25_cpu_bench_exe, .{});
    const gliner25_cpu_bench_step = ctx.step("bench-gliner25-cpu-build", "Build the supervised GLiNER2.5 direct-core CPU benchmark worker (requires ReleaseFast)");
    gliner25_cpu_bench_step.dependOn(&install_gliner25_cpu_bench.step);

    const gliner25_cuda_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-gliner25-cuda-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_cpu.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner25_cuda_bench_exe.root_module.addImport("build_options", ctx.graph.build_options_mod);
    gliner25_cuda_bench_exe.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_cuda_bench_exe.root_module.addImport("inference_linalg", ctx.graph.inference_linalg_mod);
    gliner25_cuda_bench_exe.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    gliner25_cuda_bench_exe.root_module.link_libc = true;
    const install_gliner25_cuda_bench = b.addInstallArtifact(gliner25_cuda_bench_exe, .{});
    ctx.step("bench-gliner25-cuda-build", "Build the GLiNER2.5 CUDA direct-core worker (requires CUDA and ReleaseFast)").dependOn(&install_gliner25_cuda_bench.step);

    const training_bench = b.addExecutable(.{
        .name = "antfly-inference-gliner25-cuda-training-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_training.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    training_bench.root_module.addImport("build_options", ctx.graph.build_options_mod);
    training_bench.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    training_bench.root_module.link_libc = true;
    ctx.step("bench-gliner25-cuda-training-build", "Build the supervised CUDA training parity/throughput worker").dependOn(&b.addInstallArtifact(training_bench, .{}).step);

    const gliner25_metal_bench_exe = b.addExecutable(.{
        .name = "antfly-inference-gliner25-metal-bench",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_metal.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner25_metal_bench_exe.root_module.addImport("build_options", ctx.graph.build_options_mod);
    gliner25_metal_bench_exe.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_metal_bench_exe.root_module.link_libc = true;
    const install_gliner25_metal_bench = b.addInstallArtifact(gliner25_metal_bench_exe, .{});
    ctx.step("bench-gliner25-metal-build", "Build the supervised GLiNER2.5 production-lifetime Metal comparison worker (requires ReleaseFast)").dependOn(&install_gliner25_metal_bench.step);

    const gliner25_convert = b.addExecutable(.{
        .name = "antfly-inference-gliner25-convert",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_convert.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner25_convert.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_convert.root_module.link_libc = true;
    const install_gliner25_convert = b.addInstallArtifact(gliner25_convert, .{});
    ctx.step("gliner25-convert-build", "Build the atomic GLiNER2.5 converter and bundle verifier").dependOn(&install_gliner25_convert.step);
    const gliner25_bundle_check = b.addExecutable(.{
        .name = "antfly-inference-gliner25-bundle-check",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/bench/gliner25_bundle_check.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    gliner25_bundle_check.root_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_bundle_check.root_module.link_libc = true;
    const install_gliner25_bundle_check = b.addInstallArtifact(gliner25_bundle_check, .{});
    ctx.step("gliner25-bundle-check-build", "Build the converted GLiNER2.5 CPU diagnostic runner").dependOn(&install_gliner25_bundle_check.step);

    const gliner25_trained_check_module = b.createModule(.{
        .root_source_file = ctx.path("src/bench/gliner25_trained_check.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
    });
    gliner25_trained_check_module.addImport("inference_internal", ctx.graph.inference_internal_mod);
    gliner25_trained_check_module.link_libc = true;
    const gliner25_trained_check = b.addExecutable(.{
        .name = "antfly-inference-gliner25-trained-check",
        .root_module = gliner25_trained_check_module,
    });
    const install_gliner25_trained_check = b.addInstallArtifact(gliner25_trained_check, .{});
    ctx.step("gliner25-trained-check-build", "Build the bounded trained GLiNER2.5 CPU/Metal artifact execution worker").dependOn(&install_gliner25_trained_check.step);
    return gliner25_trained_check_module;
}

pub fn addPlanInference(ctx: Context) void {
    const root = ctx.b.createModule(.{
        .root_source_file = ctx.path("src/plan_inference_bench.zig"),
        .target = ctx.target,
        .optimize = ctx.optimize,
        .link_libc = true,
    });
    var imports = ctx.graph.inference_internal_mod.import_table.iterator();
    while (imports.next()) |entry| root.addImport(entry.key_ptr.*, entry.value_ptr.*);
    const exe = ctx.b.addExecutable(.{ .name = "bench-plan-inference", .root_module = root });
    ctx.step("build-plan-inference-bench", "Build an eager and planned CUDA encoder and decoder comparison").dependOn(&ctx.b.addInstallArtifact(exe, .{}).step);
}
