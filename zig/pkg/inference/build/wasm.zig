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

pub fn resolveTarget(ctx: Context) std.Build.ResolvedTarget {
    const model = ctx.backend.wasm_memory_model;
    if (!std.mem.eql(u8, model, "wasm32") and !std.mem.eql(u8, model, "wasm64")) @panic("invalid -Dwasm-memory-model (expected wasm32 or wasm64)");
    return ctx.b.resolveTargetQuery(.{
        .cpu_arch = if (std.mem.eql(u8, model, "wasm64")) .wasm64 else .wasm32,
        .os_tag = .freestanding,
        .cpu_features_add = std.Target.wasm.featureSet(&.{ .atomics, .bulk_memory, .simd128 }),
    });
}

// Only browser settings belong to this artifact. An explicit profile keeps new
// native/server options out of its cache key by default.
fn wasmBackend(browser: runtime_build.BackendOptions) runtime_build.BackendOptions {
    return .{
        .enable_wasm = true,
        .enable_native = false,
        .link_libc = false,
        .enable_webgpu = browser.enable_webgpu,
        .wasm_memory_model = browser.wasm_memory_model,
    };
}

pub fn addWasm(ctx: Context, wasm_jinja_mod: *std.Build.Module, wasm_platform_mod: *std.Build.Module) *std.Build.Step {
    const b = ctx.b;
    const is_wasm64 = std.mem.eql(u8, ctx.backend.wasm_memory_model, "wasm64");
    const wasm_target = resolveTarget(ctx);
    const wasm_tile_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tile/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
    });
    const wasm_root = if (is_wasm64)
        "src/wasm_entry_wasm64.zig"
    else
        "src/wasm_entry_wasm32.zig";
    const wasm_install_name = if (is_wasm64) "antfly-inference-wasm64.wasm" else "antfly-inference-wasm32.wasm";
    const wasm_lib = b.addExecutable(.{
        .name = if (is_wasm64) "antfly-inference-wasm64" else "antfly-inference-wasm32",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path(wasm_root),
            .target = wasm_target,
            .optimize = .safe,
            .single_threaded = true,
        }),
    });
    // Zig 0.17.0's wasm64 compiler_rt uses a pointer-sized comparison result,
    // while the bundled LLVM backend emits i32 calls. Correct the runtime in
    // an owned cache overlay, including its internal calls, without modifying
    // an installed toolchain or changing other targets' ABIs.
    if (is_wasm64 and @import("builtin").zig_version.order(.{ .major = 0, .minor = 17, .patch = 0 }) == .eq) {
        const prepare = b.addSystemCommand(&.{"python3"});
        prepare.addFileArg(ctx.path("build/prepare_wasm64_zig_lib.py"));
        prepare.addArg("--zig");
        prepare.addFileArg(.zig_exe);
        prepare.addArg("--comparison-source");
        prepare.addFileArg(std.Build.LazyPath.zig_lib.path(b, "compiler_rt/comparef.zig"));
        prepare.addArg("--output");
        wasm_lib.zig_lib_dir = prepare.addOutputDirectoryArg("zig-lib-wasm64");
        wasm_lib.zig_lib_dir.?.addStepDependencies(&wasm_lib.step);
    }
    wasm_lib.root_module.addOptions("build_options", runtime_build.addBuildOptions(b, wasmBackend(ctx.backend)));
    // -Dstrip=true drops debug information from the browser artifact.
    wasm_lib.root_module.strip = ctx.wasm_strip;
    wasm_lib.entry = .disabled;
    wasm_lib.rdynamic = true;
    if (!is_wasm64) wasm_lib.max_memory = 2 * 1024 * 1024 * 1024;
    // ReleaseSafe: works around LLVM WASM backend miscompilation at -Os/-O3
    // that produces NaN in BERT encoder FFN linear ops. 1.2 MB binary.

    // Tokenizer modules for WASM target (pure Zig, no C deps)
    const wasm_tokenizer_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tokenizer/src/tokenizer.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    wasm_tokenizer_mod.addImport("antfly_grapheme", b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tokenizer/src/grapheme.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    }));
    const wasm_hf_tokenizer_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tokenizer/src/hf_root.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    const wasm_audio_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/audio/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    @import("antfly_media").support.attach(b, wasm_audio_mod, b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/media" })));
    const wasm_image_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/image/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    const wasm_hash_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/hash/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
    });
    wasm_image_mod.addImport("antfly_hash", wasm_hash_mod);
    wasm_image_mod.addImport("image_work_control", b.createModule(.{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/image/src/work_control.zig" })), .target = wasm_target, .optimize = .safe, .single_threaded = true }));
    const image_values = b.createModule(.{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/image/src/values.zig" })), .target = wasm_target, .optimize = .safe, .single_threaded = true });
    const image_processing = b.createModule(.{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/image/src/processing.zig" })), .target = wasm_target, .optimize = .safe, .single_threaded = true });
    image_processing.addImport("image_values", image_values);
    image_processing.addImport("image_work_control", wasm_image_mod.import_table.get("image_work_control").?);
    wasm_image_mod.addImport("image_values", image_values);
    wasm_image_mod.addImport("image_processing", image_processing);
    wasm_platform_mod.single_threaded = true;
    const wasm_linalg_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/linalg/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    const wasm_ml_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/ml/src/root.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    wasm_ml_mod.addImport("antfly_platform", wasm_platform_mod);
    const wasm_protobuf = b.dependency("protobuf", .{ .target = wasm_target, .optimize = .safe }).module("protobuf");
    // Reuse generated source without importing the native runtime module.
    const wasm_sentencepiece_proto = b.createModule(.{
        .root_source_file = ctx.graph.sentencepiece_proto_mod.root_source_file,
        .target = wasm_target,
        .optimize = .safe,
        .imports = &.{.{ .name = "protobuf", .module = wasm_protobuf }},
    });
    const wasm_onnx = @import("onnx_graph").support.create(b, .{
        .root = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/onnx" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
        .protobuf = wasm_protobuf,
        .ml = wasm_ml_mod,
    });
    wasm_tokenizer_mod.addImport("sentencepiece_proto", wasm_sentencepiece_proto);
    wasm_tokenizer_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_hf_tokenizer_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_hf_tokenizer_mod.addImport("inference_tokenizer", wasm_tokenizer_mod);
    wasm_lib.root_module.addImport("jinja", wasm_jinja_mod);
    wasm_lib.root_module.addImport("inference_audio", wasm_audio_mod);
    wasm_lib.root_module.addImport("antfly_media", wasm_audio_mod.import_table.get("antfly_media").?);
    wasm_lib.root_module.addImport("inference_tokenizer", wasm_tokenizer_mod);
    wasm_lib.root_module.addImport("inference_hf_tokenizer", wasm_hf_tokenizer_mod);
    wasm_linalg_mod.addImport("antfly_tile", wasm_tile_mod);
    wasm_lib.root_module.addImport("antfly_tile", wasm_tile_mod);
    wasm_lib.root_module.addImport("inference_linalg", wasm_linalg_mod);
    wasm_lib.root_module.addImport("antfly_image", wasm_image_mod);
    // Speaker timelines (`inference_chunker.diarization`) for browser
    // diarization. Only that namespace is referenced; the chunker's
    // tokenizer-data dependency stays out of the browser artifact.
    const wasm_chunker_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/chunker/src/mod.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    wasm_chunker_mod.addImport("antfly_hash", wasm_hash_mod);
    wasm_chunker_mod.addImport("antfly_image", wasm_image_mod);
    wasm_chunker_mod.addImport("inference_audio", wasm_audio_mod);
    wasm_chunker_mod.addImport("inference_hf_tokenizer", wasm_hf_tokenizer_mod);
    wasm_lib.root_module.addImport("inference_chunker", wasm_chunker_mod);
    @import("antfly_video").support.attach(b, wasm_lib.root_module, b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/video" })), .{
        .media = wasm_audio_mod.import_table.get("antfly_media").?,
        .image = wasm_image_mod,
    });
    const wasm_runtime_abi_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/runtime/src/root.zig" })),
        .target = wasm_target,
        .optimize = .safe,
    });
    wasm_runtime_abi_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_lib.root_module.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    const wasm_document_runs_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/readers/src/document_runs.zig" })),
        .target = wasm_target,
        .optimize = .safe,
    });
    wasm_lib.root_module.addImport("antfly_document_runs", wasm_document_runs_mod);
    wasm_lib.root_module.addImport("antfly_platform", wasm_platform_mod);
    wasm_lib.root_module.addImport("antfly_document_runs", b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/readers/src/document_runs.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    }));
    const wasm_decisions_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/decisions/root.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    const cloudflare_mod = b.createModule(.{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/cloudflare/root.zig" })), .target = wasm_target, .optimize = .safe });
    const cf_config = b.createModule(.{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/cloudflare/routing.zig" })), .target = wasm_target, .optimize = .safe });
    cf_config.addAnonymousImport("cloudflare_api", .{ .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/cloudflare_api/root.zig" })) });
    cloudflare_mod.addImport("antfly_cloudflare_config", cf_config);
    wasm_decisions_mod.addImport("antfly_cloudflare", cloudflare_mod);
    wasm_lib.root_module.addImport("antfly_decisions", wasm_decisions_mod);
    // Boundary preprocessing needs shared text/window contracts, not hosted
    // provider clients or their generated API and HTTP dependencies.
    const wasm_extracting_text_mod = b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/extracting/src/text_root.zig" })),
        .target = wasm_target,
        .optimize = .safe,
        .single_threaded = true,
    });
    wasm_lib.root_module.addImport("antfly_extracting", wasm_extracting_text_mod);
    wasm_lib.root_module.addImport("ml", wasm_ml_mod);
    wasm_lib.root_module.addImport("onnx_graph", wasm_onnx.graph);
    wasm_lib.root_module.addImport("onnx_data", wasm_onnx.data);

    const wasm_install = b.addInstallArtifact(wasm_lib, .{
        .dest_sub_path = wasm_install_name,
    });

    const wasm_step = ctx.step("wasm", "Build WASM module for browser inference");
    wasm_step.dependOn(&wasm_install.step);
    // Only the package-local ABI regression consumes this tiny test image.
    // Top-level inference-wasm and installed browser distributions stay clean.
    if (ctx.paths.inference_root.len == 0) {
        const diagnostics_fixture = b.addExecutable(.{
            .name = if (is_wasm64) "antfly-inference-diagnostics-wasm64" else "antfly-inference-diagnostics-wasm32",
            .root_module = b.createModule(.{
                .root_source_file = ctx.path("src/wasm_diagnostics_fixture.zig"),
                .target = wasm_target,
                .optimize = .safe,
                .single_threaded = true,
            }),
        });
        diagnostics_fixture.entry = .disabled;
        diagnostics_fixture.rdynamic = true;
        const fixture_install = b.addInstallArtifact(diagnostics_fixture, .{});
        wasm_step.dependOn(&fixture_install.step);
    }
    const browser_name = if (ctx.backend.enable_webgpu) "antfly-extraction-webgpu.wasm" else "antfly-extraction-cpu.wasm";
    if (!is_wasm64) {
        const browser_install = b.addInstallFile(wasm_lib.getEmittedBin(), browser_name);
        wasm_step.dependOn(&browser_install.step);
    }
    wasm_step.dependOn(ctx.install_apache_licenses(
        b,
        b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, ".." })),
        "antfly-inference-wasm",
        "share/licenses/antfly-inference-wasm",
    ));
    if (!is_wasm64) {
        const wasm_compat_install = b.addInstallFile(wasm_lib.getEmittedBin(), "antfly-inference.wasm");
        wasm_step.dependOn(&wasm_compat_install.step);
    }
    return wasm_step;
}
