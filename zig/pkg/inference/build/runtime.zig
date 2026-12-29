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
const onnx_build = @import("onnx_graph").support;
pub const OnnxModules = onnx_build.Modules;
const jit_identity = @import("jit_identity.zig");

/// Inline `pdf_standard_fonts` module for the generated write-files directory;
/// mirrors `inline_source` in zig/build_support/antfly/fonts.zig.
const pdf_standard_fonts_source =
    \\pub const regular = @embedFile("lib/pdf/fonts/roboto/Roboto-Regular.ttf");
    \\pub const bold = @embedFile("lib/pdf/fonts/roboto/Roboto-Bold.ttf");
    \\pub const glyphCodepoints = @import("lib/pdf/src/agl_lookup.zig").codepoints;
    \\
;

pub const BackendOptions = struct {
    allow_downloads: bool = true,
    enable_metal: bool = false,
    enable_cuda: bool = false,
    cuda_artifacts: []const u8 = "fatbin",
    cuda_libraries: []const u8 = "auto",
    enable_pjrt: bool = false,
    enable_native: bool = true,
    enable_system_blas: bool = false,
    enable_runtime_openblas: bool = true,
    blas_root: ?[]const u8 = null,
    enable_wasm: bool = false,
    enable_webgpu: bool = false,
    wasm_memory_model: []const u8 = "wasm32",
    link_libc: bool = true,
    skip_openapi: bool = false,
    enable_native_quant_dispatch_stats: bool = false,
    /// Development-only: architecture families compiled into
    /// antfly-inference-dev (`-Ddev-architectures`). "all" everywhere else.
    dev_architectures: []const u8 = "all",
    /// Development-only: architecture families compiled into test binaries
    /// (`-Dtest-architectures`). "all" everywhere else.
    test_architectures: []const u8 = "all",
};

pub const Paths = struct {
    /// Path from the active build.zig directory to pkg/inference.
    inference_root: []const u8,
    /// Path from the active build.zig directory to the shared Zig tree (zig/).
    shared_lib_root: []const u8,
};

pub const SharedModules = struct {
    tile: ?*std.Build.Module = null,
    build_info_mod: *std.Build.Module,
    build_info_object: *std.Build.Step.Compile,
    tokenizer_mod: *std.Build.Module,
    hf_tokenizer_mod: *std.Build.Module,
    fixed_tokenizer_data_mod: *std.Build.Module,
    json: ?*std.Build.Module = null,
    httpx: ?*std.Build.Module = null,
    platform: ?*std.Build.Module = null,
    runtime_abi: ?*std.Build.Module = null,
    fst: ?*std.Build.Module = null,
    scraping: ?*std.Build.Module = null,
    google: ?*std.Build.Module = null,
    objectstore: ?*std.Build.Module = null,
    regex: ?*std.Build.Module = null,
    jsonschema: ?*std.Build.Module = null,
    image: ?*std.Build.Module = null,
    pdf: ?*std.Build.Module = null,
    pdf_source: ?*std.Build.Module = null,
    hash: ?*std.Build.Module = null,
    // Entrypoints choose these implementations explicitly; missing source
    // must fail its consumer rather than select a compatibility fallback.
    prometheus: *std.Build.Module,
    structlog: *std.Build.Module,
    jinja: ?*std.Build.Module = null,
    protobuf: *std.Build.Module,
    sentencepiece_proto: *std.Build.Module,
    ml: ?*std.Build.Module = null,
    ml_tabular: ?*std.Build.Module = null,
    onnx: ?OnnxModules = null,
    pjrt: ?*std.Build.Module = null,
    inference_api: ?*std.Build.Module = null,
    inference_config_openapi: ?*std.Build.Module = null,
    inference_api_source: ?std.Build.LazyPath = null,
    audio_openapi: ?*std.Build.Module = null,
    s3_openapi: ?*std.Build.Module = null,
    generating_openapi: ?*std.Build.Module = null,
    chunking_api_openapi: ?*std.Build.Module = null,
    extraction_openapi: ?*std.Build.Module = null,
    extracting: ?*std.Build.Module = null,
    generating: ?*std.Build.Module = null,
    reader_config: ?*std.Build.Module = null,
    inference_client: ?*std.Build.Module = null,
};

pub const Config = struct {
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    paths: Paths,
    backend: BackendOptions,
    shared: SharedModules,
    register_public_modules: bool = false,
};

pub const Graph = struct {
    pdf_source_mod: *std.Build.Module,
    document_runs_mod: *std.Build.Module,
    runtime_abi_mod: *std.Build.Module,
    build_info_mod: *std.Build.Module,
    build_info_object: *std.Build.Step.Compile,
    identities: jit_identity.Modules,
    build_options: *std.Build.Step.Options,
    build_options_mod: *std.Build.Module,
    /// Explicit settings for backend qualification, including inactive backends.
    qualification_build_options_mod: *std.Build.Module,
    json_mod: *std.Build.Module,
    httpx_mod: *std.Build.Module,
    platform_mod: *std.Build.Module,
    google_mod: *std.Build.Module,
    fst_mod: *std.Build.Module,
    scraping_mod: *std.Build.Module,
    objectstore_mod: *std.Build.Module,
    regex_mod: *std.Build.Module,
    jsonschema_mod: *std.Build.Module,
    image_mod: *std.Build.Module,
    prometheus_mod: *std.Build.Module,
    structlog_mod: *std.Build.Module,
    jinja_mod: *std.Build.Module,
    protobuf_mod: *std.Build.Module,
    sentencepiece_proto_mod: *std.Build.Module,
    ml_mod: *std.Build.Module,
    ml_tabular_mod: *std.Build.Module,
    onnx: OnnxModules,
    pjrt_mod: ?*std.Build.Module,
    /// Tests may qualify PJRT contracts even when the product backend is disabled.
    qualification_pjrt_mod: *std.Build.Module,
    inference_api_mod: *std.Build.Module,
    transcribing_mod: *std.Build.Module,
    apple_native_mod: *std.Build.Module,
    inference_client_mod: ?*std.Build.Module,
    inference_tokenizer_mod: *std.Build.Module,
    inference_hf_tokenizer_mod: *std.Build.Module,
    inference_linalg_mod: *std.Build.Module,
    tile_mod: *std.Build.Module,
    inference_fixed_tokenizer_data_mod: *std.Build.Module,
    inference_audio_mod: *std.Build.Module,
    inference_chunker_mod: *std.Build.Module,
    generating_openapi_mod: *std.Build.Module,
    chunking_api_openapi_mod: *std.Build.Module,
    extraction_openapi_mod: *std.Build.Module,
    extracting_mod: *std.Build.Module,
    reader_config_mod: *std.Build.Module,
    inference_mod: *std.Build.Module,
    inference_internal_mod: *std.Build.Module,

    /// Attach release metadata only at a final link, never to a runtime archive.
    pub fn linkBuildInfo(self: Graph, module: *std.Build.Module) void {
        module.addImport("build_info", self.build_info_mod);
        module.addObject(self.build_info_object);
    }
};

pub fn create(config: Config) Graph {
    const b = config.b;
    const backend = config.backend;
    const shared = config.shared;
    const paths = config.paths;
    const target = config.target;
    const optimize = config.optimize;

    const build_options = addBuildOptions(b, backend);
    const build_options_mod = build_options.createModule();
    const qualification_options = addExplicitBuildOptions(b, backend);
    // Equal generated files must share one module identity in a compilation.
    const qualification_build_options_mod = if (std.mem.eql(u8, build_options.contents.items, qualification_options.contents.items))
        build_options_mod
    else
        qualification_options.createModule();
    const identities = jit_identity.create(b, b.path(paths.inference_root), backend.enable_metal, backend.enable_cuda);

    const json_mod = shared.json orelse createSharedModule(config, "lib/json/src/mod.zig");
    const httpx_mod = shared.httpx orelse blk: {
        const mod = createSharedModule(config, "lib/httpx/src/httpx.zig");
        mod.addImport("antfly-json", json_mod);
        break :blk mod;
    };
    const platform_mod = shared.platform orelse @panic("inference runtime requires a configured antfly_platform module");
    const runtime_abi_mod = shared.runtime_abi orelse blk: {
        const mod = createSharedModule(config, "lib/runtime/src/root.zig");
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_platform", platform_mod);
        break :blk mod;
    };
    const fst_mod = shared.fst orelse createSharedModule(config, "lib/fst/src/mod.zig");
    const google_mod = shared.google orelse blk: {
        const cancellation = createSharedModule(config, "lib/runtime/src/cancellation.zig");
        cancellation.addImport("antfly_runtime_abi", runtime_abi_mod);
        const credentials = createSharedModule(config, "lib/credentials/src/root.zig");
        credentials.addImport("httpx", httpx_mod);
        credentials.addImport("antfly_cancellation", cancellation);
        credentials.addImport("antfly_platform", platform_mod);
        const mod = createSharedModule(config, "lib/google/src/root.zig");
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_credentials", credentials);
        mod.addImport("antfly_platform", platform_mod);
        break :blk mod;
    };
    const objectstore_mod = shared.objectstore orelse blk: {
        const mod = createSharedModule(config, "lib/objectstore/src/root.zig");
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_platform", platform_mod);
        mod.addImport("antfly_google", google_mod);
        break :blk mod;
    };
    const scraping_mod = shared.scraping orelse blk: {
        const mod = createSharedModule(config, "lib/scraping/src/mod.zig");
        mod.addImport("antfly_data_uri", createSharedModule(config, "lib/scraping/src/data_uri.zig"));
        mod.addImport("antfly_platform", platform_mod);
        mod.addImport("antfly_source_reference", createSharedModule(config, "lib/scraping/src/source_reference.zig"));
        mod.addImport("objectstore", objectstore_mod);
        mod.addImport("httpx", httpx_mod);
        break :blk mod;
    };
    const regex_mod = shared.regex orelse blk: {
        const mod = createSharedModule(config, "lib/regex/src/mod.zig");
        mod.addImport("antfly_capture_regex", createSharedModule(config, "lib/regex/src/captures.zig"));
        mod.addImport("antfly_fst", fst_mod);
        mod.addImport("antfly_grapheme", shared.tokenizer_mod.import_table.get("antfly_grapheme").?);
        mod.addImport("antfly_platform", platform_mod);
        break :blk mod;
    };
    const jsonschema_mod = shared.jsonschema orelse blk: {
        const mod = createSharedModule(config, "lib/jsonschema/src/mod.zig");
        mod.addImport("antfly-json", json_mod);
        mod.addImport("antfly_platform", platform_mod);
        mod.addImport("antfly_regex", regex_mod);
        break :blk mod;
    };
    const structured_mod = b.modules.get("antfly_structured") orelse blk: {
        const module = b.addModule("antfly_structured", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/structured/root.zig")) });
        module.addImport("antfly_jsonschema", jsonschema_mod);
        break :blk module;
    };
    const hash_mod = shared.hash orelse createSharedModule(config, "lib/hash/src/mod.zig");
    const image_mod = shared.image orelse createSharedModule(config, "lib/image/src/mod.zig");
    if (shared.image == null) {
        image_mod.addImport("antfly_hash", hash_mod);
        image_mod.addImport("image_work_control", createSharedModule(config, "lib/image/src/work_control.zig"));
        const values = createSharedModule(config, "lib/image/src/values.zig");
        const processing = createSharedModule(config, "lib/image/src/processing.zig");
        processing.addImport("image_values", values);
        processing.addImport("image_work_control", image_mod.import_table.get("image_work_control").?);
        image_mod.addImport("image_values", values);
        image_mod.addImport("image_processing", processing);
    }
    structured_mod.addImport("antfly_image", image_mod);
    const prometheus_mod = shared.prometheus;
    const structlog_mod = shared.structlog;
    const jinja_mod = shared.jinja orelse b.dependency("jinja", .{
        .target = target,
        .optimize = optimize,
    }).module("jinja");
    const protobuf_mod = shared.protobuf;
    const sentencepiece_proto_mod = shared.sentencepiece_proto;
    const ml_mod = shared.ml orelse blk: {
        const mod = createSharedModuleNamed(config, "ml", "lib/ml/src/root.zig");
        mod.addImport("antfly_platform", platform_mod);
        break :blk mod;
    };
    const ml_tabular_mod = shared.ml_tabular orelse createSharedModuleNamed(config, "ml_tabular", "lib/ml/tabular/src/root.zig");
    const onnx = shared.onnx orelse onnx_build.create(b, .{
        .root = b.path(pathJoin(b, paths.shared_lib_root, "lib/onnx")),
        .target = target,
        .optimize = optimize,
        .protobuf = protobuf_mod,
        .ml = ml_mod,
    });
    const qualification_pjrt_mod = shared.pjrt orelse b.dependency("pjrt", .{
        .target = target,
        .optimize = optimize,
    }).module("pjrt");
    const pjrt_mod = if (backend.enable_pjrt) qualification_pjrt_mod else null;

    const generating_openapi_mod = shared.generating_openapi orelse addOrCreateModule(b, config.register_public_modules, "antfly_generating_openapi", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_generating_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    });
    var shared_with_generating = shared;
    if (shared.generating_openapi == null) generating_openapi_mod.addImport("antfly_provider_openapi", b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_provider_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    }));
    shared_with_generating.generating_openapi = generating_openapi_mod;
    const chunking_api_openapi_mod = shared.chunking_api_openapi orelse addChunkingApiOpenApiModule(b, target, optimize, paths, generating_openapi_mod);
    shared_with_generating.chunking_api_openapi = chunking_api_openapi_mod;
    const extraction_openapi_mod = shared.extraction_openapi orelse addExtractionOpenApiModule(b, target, optimize, paths, generating_openapi_mod);
    shared_with_generating.extraction_openapi = extraction_openapi_mod;
    const extracting_mod = shared.extracting orelse blk: {
        const mod = b.createModule(.{
            .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/extracting/src/mod.zig")),
            .target = target,
            .optimize = optimize,
        });
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_extraction_openapi", extraction_openapi_mod);
        mod.addAnonymousImport("fastino_api", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/fastino_api/root.zig")) });
        break :blk mod;
    };
    const reader_config_mod = shared.reader_config orelse createSharedModule(config, "lib/readers/src/config.zig");

    const s3_openapi_mod = shared.s3_openapi orelse createSharedModule(config, "pkg/antfly-embedded/src/openapi/generated/antfly_s3_openapi/root.zig");
    shared_with_generating.s3_openapi = s3_openapi_mod;
    const inference_api_mod = shared.inference_api orelse addInferenceApiModule(b, target, optimize, httpx_mod, backend.skip_openapi, paths, config.register_public_modules, shared_with_generating);
    const document_runs_mod = b.modules.get("antfly_document_runs") orelse createSharedModule(config, "lib/readers/src/document_runs.zig");
    const readers_mod = b.modules.get("antfly_readers") orelse createSharedModule(config, "lib/readers/src/mod.zig");
    readers_mod.addImport("antfly_document_runs", document_runs_mod);
    readers_mod.addImport("httpx", httpx_mod);
    readers_mod.addImport("inference_api", inference_api_mod);
    readers_mod.addImport("antfly_google", google_mod);
    readers_mod.addImport("antfly_reader_config", reader_config_mod);
    readers_mod.addImport("antfly_scraping", scraping_mod);
    readers_mod.addImport("antfly_image", image_mod);
    const audio_openapi_mod = shared.audio_openapi orelse blk: {
        const mod = createSharedModule(config, "pkg/antfly-embedded/src/openapi/generated/antfly_audio_openapi/root.zig");
        mod.addImport("antfly_s3_openapi", s3_openapi_mod);
        break :blk mod;
    };
    const generating_mod = shared.generating orelse blk: {
        const module = createSharedModule(config, "lib/generating/src/mod.zig");
        module.addImport("antfly-json", json_mod);
        module.addImport("antfly_generating_openapi", generating_openapi_mod);
        module.addAnonymousImport("anthropic_api", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/anthropic_api/root.zig")) });
        break :blk module;
    };
    structured_mod.addImport("antfly_generating", generating_mod);
    structured_mod.addImport("antfly_extracting", extracting_mod);
    structured_mod.addImport("antfly_image", image_mod);
    const transcribing_mod = b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/transcribing/src/mod.zig")),
        .target = target,
        .optimize = optimize,
    });
    transcribing_mod.addImport("antfly_audio_openapi", audio_openapi_mod);
    transcribing_mod.addImport("httpx", httpx_mod);
    transcribing_mod.addImport("inference_api", inference_api_mod);
    transcribing_mod.addImport("antfly_scraping", scraping_mod);
    transcribing_mod.addImport("antfly_google", google_mod);
    // Every inference composition has a portable Apple provider surface.
    // Native server composition replaces these imports when it builds the bridge.
    const apple_native_options = b.addOptions();
    apple_native_options.addOption(bool, "enabled", false);
    const apple_native_mod = createSharedModule(config, "lib/apple_native/src/mod.zig");
    const apple_options_mod = apple_native_options.createModule();
    apple_native_mod.addImport("apple_native_options", apple_options_mod);
    if (!readers_mod.import_table.contains("apple_reader_options")) readers_mod.addImport("apple_reader_options", apple_options_mod);
    if (!readers_mod.import_table.contains("antfly_inference_work")) {
        const work_mod = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.inference_root, "src/host/work.zig")), .target = target, .optimize = optimize });
        work_mod.addImport("antfly_scraping", scraping_mod);
        work_mod.addImport("antfly_image", image_mod);
        readers_mod.addImport("antfly_inference_work", work_mod);
    }
    readers_mod.addImport("antfly_platform", platform_mod);
    readers_mod.addImport("antfly_runtime_abi", runtime_abi_mod);
    apple_native_mod.addImport("antfly_platform", platform_mod);
    apple_native_mod.addImport("httpx", httpx_mod);
    transcribing_mod.addImport("antfly_apple_native", apple_native_mod);
    if (shared.generating == null) generating_mod.addImport("antfly_apple_native", apple_native_mod);
    const inference_client_mod = shared.inference_client orelse if (!backend.skip_openapi) blk: {
        const mod = addOrCreateModule(b, config.register_public_modules, "inference_client", .{
            .root_source_file = b.path(pathJoin(b, paths.inference_root, "../inference-client/src/root.zig")),
            .target = target,
            .optimize = optimize,
        });
        mod.addImport("httpx", httpx_mod);
        mod.addImport("inference_api", inference_api_mod);
        break :blk mod;
    } else null;

    const inference_tokenizer_mod = shared.tokenizer_mod;
    const inference_hf_tokenizer_mod = shared.hf_tokenizer_mod;
    const inference_fixed_tokenizer_data_mod = shared.fixed_tokenizer_data_mod;
    if (config.register_public_modules) {
        b.modules.put(b.allocator, "inference_tokenizer", inference_tokenizer_mod) catch @panic("OOM");
        b.modules.put(b.allocator, "inference_hf_tokenizer", inference_hf_tokenizer_mod) catch @panic("OOM");
        b.modules.put(b.allocator, "inference_fixed_tokenizer_data", inference_fixed_tokenizer_data_mod) catch @panic("OOM");
        b.modules.put(b.allocator, "sentencepiece_proto", sentencepiece_proto_mod) catch @panic("OOM");
    }

    const tile_mod = shared.tile orelse b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/tile/src/mod.zig")),
        .target = target,
        .optimize = optimize,
    });

    const inference_linalg_mod = addOrCreateModule(b, config.register_public_modules, "inference_linalg", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/linalg/src/mod.zig")),
        .target = target,
        .optimize = optimize,
    });

    inference_linalg_mod.addImport("antfly_tile", tile_mod);
    addX86Kernels(
        b,
        inference_linalg_mod,
        b.path(pathJoin(b, paths.shared_lib_root, "lib/linalg")),
        target,
        optimize,
    );

    const inference_audio_mod = addOrCreateModule(b, config.register_public_modules, "inference_audio", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/audio/src/mod.zig")),
        .target = target,
        .optimize = optimize,
    });

    @import("antfly_media").support.attach(b, inference_audio_mod, b.path(pathJoin(b, paths.shared_lib_root, "lib/media")));

    transcribing_mod.addImport("inference_audio", inference_audio_mod);

    const inference_chunker_mod = addOrCreateModule(b, config.register_public_modules, "inference_chunker", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/chunker/src/mod.zig")),
        .target = target,
        .optimize = optimize,
    });
    inference_chunker_mod.addImport("inference_audio", inference_audio_mod);
    inference_chunker_mod.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    inference_chunker_mod.addImport("inference_fixed_tokenizer_data", inference_fixed_tokenizer_data_mod);
    inference_chunker_mod.addImport("antfly_image", image_mod);
    inference_chunker_mod.addImport("antfly_hash", hash_mod);

    const inference_mod = b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.inference_root, "src/inference.zig")),
        .target = target,
        .optimize = optimize,
    });
    // Reuse the embedded consumer's source identity when sharing a build.
    // Keep build imports inside this package so standalone builds work too.
    const decisions_mod = b.modules.get("antfly_decisions") orelse b.addModule("antfly_decisions", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/decisions/root.zig")),
    });
    const cloudflare_mod = b.modules.get("antfly_cloudflare") orelse b.addModule("antfly_cloudflare", .{
        .root_source_file = b.path(b.pathJoin(&.{ paths.shared_lib_root, "lib/cloudflare/root.zig" })),
        .target = target,
        .optimize = optimize,
    });
    cloudflare_mod.addImport("httpx", httpx_mod);
    const cloudflare_config_mod = b.modules.get("antfly_cloudflare_config") orelse b.addModule("antfly_cloudflare_config", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/cloudflare/routing.zig")) });
    cloudflare_config_mod.addAnonymousImport("cloudflare_api", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/cloudflare_api/root.zig")) });
    cloudflare_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    generating_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    const chat_context_mod = b.modules.get("antfly_chat_context") orelse b.addModule("antfly_chat_context", .{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/chat_context/root.zig")) });
    generating_mod.addImport("antfly_chat_context", chat_context_mod);
    reader_config_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    readers_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    transcribing_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    transcribing_mod.addImport("antfly_cloudflare", cloudflare_mod);
    extracting_mod.addImport("antfly_cloudflare", cloudflare_mod);
    extracting_mod.addImport("antfly_image", image_mod);
    decisions_mod.addImport("antfly_cloudflare", cloudflare_mod);
    inference_mod.addImport("antfly_cloudflare", cloudflare_mod);
    inference_mod.addImport("antfly_decisions", decisions_mod);
    inference_mod.addImport("antfly_structured", structured_mod);
    decisions_mod.addImport("antfly_structured", structured_mod);
    inference_mod.addImport("antfly_runtime_abi", runtime_abi_mod);
    addInferenceRootImports(inference_mod, .{
        .build_info_mod = shared.build_info_mod,
        .identities = identities,
        .build_options_mod = build_options_mod,
        .json_mod = json_mod,
        .httpx_mod = httpx_mod,
        .inference_api_mod = inference_api_mod,
        .inference_audio_mod = inference_audio_mod,
        .inference_chunker_mod = inference_chunker_mod,
        .jinja_mod = jinja_mod,
        .inference_tokenizer_mod = inference_tokenizer_mod,
        .inference_hf_tokenizer_mod = inference_hf_tokenizer_mod,
        .inference_linalg_mod = inference_linalg_mod,
        .tile_mod = tile_mod,
        .inference_fixed_tokenizer_data_mod = inference_fixed_tokenizer_data_mod,
        .jsonschema_mod = jsonschema_mod,
        .scraping_mod = scraping_mod,
        .image_mod = image_mod,
        .ml_mod = ml_mod,
        .ml_tabular_mod = ml_tabular_mod,
        .prometheus_mod = prometheus_mod,
        .structlog_mod = structlog_mod,
        .onnx = onnx,
        .pjrt_mod = pjrt_mod,
        .platform_mod = platform_mod,
        .protobuf_mod = protobuf_mod,
        .reader_config_mod = reader_config_mod,
        .inference_client_mod = inference_client_mod,
    });
    const pdf_mod = shared.pdf orelse blk: {
        const files = b.addWriteFiles();
        _ = files.addCopyFile(b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/fonts/roboto/Roboto-Regular.ttf")), "lib/pdf/fonts/roboto/Roboto-Regular.ttf");
        _ = files.addCopyFile(b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/fonts/roboto/Roboto-Bold.ttf")), "lib/pdf/fonts/roboto/Roboto-Bold.ttf");
        _ = files.addCopyFile(b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/agl_lookup.zig")), "lib/pdf/src/agl_lookup.zig");
        _ = files.addCopyFile(b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/agl_data.zig")), "lib/pdf/src/agl_data.zig");
        const fonts = b.createModule(.{ .root_source_file = files.add("pdf_standard_fonts.zig", pdf_standard_fonts_source), .target = target, .optimize = optimize });
        const font = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/font/src/mod.zig")), .target = target, .optimize = optimize });
        const pdf = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/mod.zig")), .target = target, .optimize = optimize });
        const values = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/values.zig")), .target = target, .optimize = optimize });
        pdf.addImport("pdf_values", values);
        // Match the canonical PDF module's shared namespaces. Standalone
        // inference builds construct this module without the Antfly graph.
        const syntax = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/syntax.zig")), .target = target, .optimize = optimize });
        const text = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/text_encoding.zig")), .target = target, .optimize = optimize });
        text.addImport("pdf_standard_fonts", fonts);
        const structure = b.createModule(.{ .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/pdf/src/text_structure.zig")), .target = target, .optimize = optimize });
        structure.addImport("pdf_values", values);
        pdf.addImport("pdf_syntax", syntax);
        pdf.addImport("pdf_text_encoding", text);
        pdf.addImport("pdf_text_structure", structure);
        pdf.addImport("antfly_image", image_mod);
        pdf.addImport("antfly_hash", hash_mod);
        pdf.addImport("antfly_font", font);
        pdf.addImport("pdf_standard_fonts", fonts);
        pdf.addImport("antfly_platform", platform_mod);
        if (target.result.os.tag == .macos) {
            @import("antfly_platform").addMacosSdkPaths(b, pdf, target);
            pdf.linkFramework("CoreFoundation", .{});
            pdf.linkFramework("CoreGraphics", .{});
        }
        break :blk pdf;
    };
    const documents_mod = b.modules.get("antfly_documents") orelse b.addModule("antfly_documents", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "lib/documents/src/root.zig")),
        .target = target,
        .optimize = optimize,
    });
    documents_mod.addImport("antfly_hash", hash_mod);
    documents_mod.addImport("antfly_image", image_mod);
    documents_mod.addImport("antfly_pdf", pdf_mod);
    inference_mod.addImport("antfly_documents", documents_mod);
    inference_mod.addImport("antfly_pdf", pdf_mod);
    const media_mod = inference_audio_mod.import_table.get("antfly_media").?;
    inference_mod.addImport("antfly_media", media_mod);
    @import("antfly_video").support.attach(b, inference_mod, b.path(pathJoin(b, paths.shared_lib_root, "lib/video")), .{ .media = media_mod, .image = image_mod });
    inference_mod.addImport("antfly_generating", generating_mod);
    inference_mod.addImport("antfly_generating_openapi", generating_openapi_mod);
    inference_mod.addImport("antfly_extraction_openapi", extraction_openapi_mod);
    inference_mod.addImport("antfly_extracting", extracting_mod);
    inference_mod.addImport("antfly_readers", readers_mod);
    inference_mod.addImport("antfly_document_runs", document_runs_mod);
    inference_mod.addImport("antfly_transcribing", transcribing_mod);
    configureRuntimeLinks(b, inference_mod, target, backend, paths);
    inference_mod.link_libc = backend.link_libc;

    const inference_internal_mod = b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.inference_root, "src/inference_internal.zig")),
        .target = target,
        .optimize = optimize,
    });
    inference_internal_mod.addImport("antfly_readers", readers_mod);
    inference_internal_mod.addImport("antfly_document_runs", document_runs_mod);
    inference_internal_mod.addImport("antfly_decisions", decisions_mod);
    inference_internal_mod.addImport("antfly_structured", structured_mod);
    inference_internal_mod.addImport("antfly_extracting", extracting_mod);
    inference_internal_mod.addImport("build_info", shared.build_info_mod);
    identities.addImports(inference_internal_mod);
    inference_internal_mod.addImport("build_options", build_options_mod);
    inference_internal_mod.addImport("jinja", jinja_mod);
    inference_internal_mod.addImport("inference_tokenizer", inference_tokenizer_mod);
    inference_internal_mod.addImport("inference_hf_tokenizer", inference_hf_tokenizer_mod);
    inference_internal_mod.addImport("inference_fixed_tokenizer_data", inference_fixed_tokenizer_data_mod);
    inference_internal_mod.addImport("antfly_image", image_mod);
    inference_internal_mod.addImport("antfly_pdf", pdf_mod);
    inference_internal_mod.addImport("antfly_documents", documents_mod);
    inference_internal_mod.addImport("inference_chunker", inference_chunker_mod);
    inference_internal_mod.addImport("inference_audio", inference_audio_mod);
    inference_internal_mod.addImport("antfly_media", media_mod);
    inference_internal_mod.addImport("antfly_video", inference_mod.import_table.get("antfly_video").?);
    inference_internal_mod.addImport("ml", ml_mod);
    inference_internal_mod.addImport("ml_tabular", ml_tabular_mod);
    if (pjrt_mod) |pjrt| inference_internal_mod.addImport("pjrt", pjrt);
    inference_internal_mod.addImport("inference_linalg", inference_linalg_mod);
    inference_internal_mod.addImport("antfly_tile", tile_mod);
    inference_internal_mod.addImport("protobuf", protobuf_mod);
    inference_internal_mod.addImport("antfly_platform", platform_mod);
    inference_internal_mod.addImport("antfly_runtime_abi", runtime_abi_mod);
    inference_internal_mod.addImport("onnx_graph", onnx.graph);
    inference_internal_mod.addImport("onnx_data", onnx.data);
    configureRuntimeLinks(b, inference_internal_mod, target, backend, paths);
    inference_internal_mod.link_libc = backend.link_libc;

    inference_mod.addImport("inference_internal", inference_mod);
    // Native task CLIs share document ingestion and composition with HTTP.
    // Reuse every dependency's source identity in the internal CLI owner.
    var shared_imports = inference_mod.import_table.iterator();
    while (shared_imports.next()) |entry| {
        if (!std.mem.eql(u8, entry.key_ptr.*, "inference_internal")) inference_internal_mod.addImport(entry.key_ptr.*, entry.value_ptr.*);
    }
    inference_internal_mod.addImport("inference_internal", inference_internal_mod);

    return .{
        .pdf_source_mod = shared.pdf_source orelse pdf_mod,
        .document_runs_mod = document_runs_mod,
        .runtime_abi_mod = runtime_abi_mod,
        .build_info_mod = shared.build_info_mod,
        .build_info_object = shared.build_info_object,
        .identities = identities,
        .build_options = build_options,
        .build_options_mod = build_options_mod,
        .qualification_build_options_mod = qualification_build_options_mod,
        .json_mod = json_mod,
        .httpx_mod = httpx_mod,
        .platform_mod = platform_mod,
        .google_mod = google_mod,
        .fst_mod = fst_mod,
        .scraping_mod = scraping_mod,
        .objectstore_mod = objectstore_mod,
        .regex_mod = regex_mod,
        .jsonschema_mod = jsonschema_mod,
        .image_mod = image_mod,
        .prometheus_mod = prometheus_mod,
        .structlog_mod = structlog_mod,
        .jinja_mod = jinja_mod,
        .protobuf_mod = protobuf_mod,
        .sentencepiece_proto_mod = sentencepiece_proto_mod,
        .ml_mod = ml_mod,
        .ml_tabular_mod = ml_tabular_mod,
        .onnx = onnx,
        .pjrt_mod = pjrt_mod,
        .qualification_pjrt_mod = qualification_pjrt_mod,
        .inference_api_mod = inference_api_mod,
        .transcribing_mod = transcribing_mod,
        .apple_native_mod = apple_native_mod,
        .inference_client_mod = inference_client_mod,
        .inference_tokenizer_mod = inference_tokenizer_mod,
        .inference_hf_tokenizer_mod = inference_hf_tokenizer_mod,
        .inference_linalg_mod = inference_linalg_mod,
        .tile_mod = tile_mod,
        .inference_fixed_tokenizer_data_mod = inference_fixed_tokenizer_data_mod,
        .inference_audio_mod = inference_audio_mod,
        .inference_chunker_mod = inference_chunker_mod,
        .generating_openapi_mod = generating_openapi_mod,
        .chunking_api_openapi_mod = chunking_api_openapi_mod,
        .extraction_openapi_mod = extraction_openapi_mod,
        .extracting_mod = extracting_mod,
        .reader_config_mod = reader_config_mod,
        .inference_mod = inference_mod,
        .inference_internal_mod = inference_internal_mod,
    };
}

pub const StandaloneCompileOptions = struct {
    strip: bool,
    enable_metal: bool,
    enable_cuda: bool,
    enable_pjrt: bool,
};

pub const MeasuredCudaPjrtCompileMemory = struct {
    cli_mib: usize,
    unfiltered_test_mib: usize,
    bench_server_mib: ?usize = null,

    pub fn testMiB(self: @This(), selected_filters: usize, runtime_filter: bool) ?usize {
        return if (selected_filters == 0 and !runtime_filter) self.unfiltered_test_mib else null;
    }
};

fn measuredCompileMemoryMiB(peak: usize) error{ InvalidCompilerPeak, Overflow }!usize {
    if (peak == 0) return error.InvalidCompilerPeak;
    const quarter = try std.math.add(usize, peak / 4, @intFromBool(peak % 4 != 0));
    const headroom = try std.math.add(usize, peak, quarter);
    const quantum = 64 * 1024 * 1024;
    const rounded_units = (try std.math.add(usize, headroom, quantum - 1)) / quantum;
    return try std.math.mul(usize, rounded_units, 64);
}

/// Exact observed Linux ARM CUDA+PJRT profiles only. The Linux build root
/// defaults to explicit arch/OS/GNU with cpu_model determined_by_arch_os.
/// Pinned Zig resolves that NON-null arch query to baseline, not host-native.
/// Preserve explicit baseline's historical declaration separately.
pub fn measuredCudaPjrtCompileMemory(host: std.Build.ResolvedTarget, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize, options: StandaloneCompileOptions) ?MeasuredCudaPjrtCompileMemory {
    if (options.strip or optimize != .fast or !options.enable_cuda or !options.enable_pjrt or options.enable_metal or
        host.result.os.tag != .linux or host.result.cpu.arch != .aarch64 or
        target.result.os.tag != .linux or target.result.cpu.arch != .aarch64 or target.result.abi != .gnu or
        !target.query.cpu_features_add.isEmpty() or !target.query.cpu_features_sub.isEmpty()) return null;
    if (target.query.cpu_model == .baseline) return .{ .cli_mib = 41984, .unfiltered_test_mib = 70144 };
    const implicit_baseline: std.Target.Query = .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu };
    if (host.result.abi != .gnu or !target.query.eql(implicit_baseline)) return null;
    const baseline = std.Target.Cpu.baseline(.aarch64, target.result.os);
    if (target.result.cpu.model != baseline.model or !target.result.cpu.features.eql(baseline.features)) return null;
    // Actual default-query 3c compiler observations, not host CPU metadata:
    // Server26,062,315,520B; CLI35,334,074,368B;
    // suite58,988,552,192B. +25%, ceil64MiB.
    return .{
        .bench_server_mib = measuredCompileMemoryMiB(26_062_315_520) catch unreachable,
        .cli_mib = measuredCompileMemoryMiB(35_334_074_368) catch unreachable,
        .unfiltered_test_mib = measuredCompileMemoryMiB(58_988_552_192) catch unreachable,
    };
}

pub fn addStandaloneExecutable(b: *std.Build, graph: Graph, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize, inference_root: []const u8, link_libc: bool, options: StandaloneCompileOptions) *std.Build.Step.Compile {
    // These unstripped ReleaseFast profiles reserve the measured compiler peak
    // plus 25%, rounded up to 64 MiB. Keep other modes and targets independent.
    const baseline_cpu = switch (target.query.cpu_model) {
        .baseline => true,
        else => false,
    };
    const measured_release = !options.strip and !(options.enable_metal or options.enable_cuda or options.enable_pjrt) and baseline_cpu and optimize == .fast;
    const darwin_linux_release = measured_release and b.graph.host.result.os.tag == .macos and
        b.graph.host.result.cpu.arch == .aarch64 and target.result.os.tag == .linux and target.result.cpu.arch == .x86_64 and
        target.result.abi == .gnu;
    // CI's native Nix/glibc compiler peaked at 10,717,630,464 bytes, versus
    // 12,537,217,024 bytes for the Darwin-hosted cross-build.
    const native_linux_release = measured_release and b.graph.host.result.os.tag == .linux and
        b.graph.host.result.cpu.arch == .x86_64 and target.result.os.tag == .linux and
        target.result.cpu.arch == .x86_64 and target.result.abi == .gnu;
    // Exact native Linux aarch64 CUDA+PJRT ReleaseFast, unstripped CLI:
    // A measured 35,198,545,920 bytes (declaration-only failure at 32 GiB).
    // Reserve 25% headroom rounded up to 64 MiB; do not extrapolate to other
    // backend combinations, CPU models, cross targets, stripped or debug modes.
    const measured_cuda_pjrt_arm_linux = measuredCudaPjrtCompileMemory(b.graph.host, target, optimize, options);
    // The exact native Darwin aarch64 CUDA+Metal+PJRT ReleaseFast,
    // unstripped A CLI completed cleanly under a 24 GiB declaration. Its
    // displayed MaxRSS is rounded, so use that declared upper bound rather
    // than inventing byte precision; 25% headroom gives exactly 30 GiB.
    const native_metal_arm_macos = !options.strip and optimize == .fast and options.enable_metal and target.query.isNative() and
        b.graph.host.result.os.tag == .macos and b.graph.host.result.cpu.arch == .aarch64 and
        target.result.os.tag == .macos and target.result.cpu.arch == .aarch64;
    const measured_all_accelerators_arm_macos = native_metal_arm_macos and options.enable_cuda and options.enable_pjrt;
    // Wolfspider's standalone Metal-only build peaked at 24,442,224,640 bytes.
    const measured_metal_arm_macos = native_metal_arm_macos and !options.enable_cuda and !options.enable_pjrt;
    // Two unstripped CUDA-only GB10 builds of the default GNU baseline CLI
    // peaked at 28,989,366,272 and 28,329,730,048 bytes on the pinned compiler.
    const default_arm_linux: std.Target.Query = .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu };
    const measured_cuda_arm_linux = !options.strip and optimize == .fast and options.enable_cuda and
        !options.enable_metal and !options.enable_pjrt and b.graph.host.result.os.tag == .linux and
        b.graph.host.result.cpu.arch == .aarch64 and b.graph.host.result.abi == .gnu and target.query.eql(default_arm_linux);
    const default_compile_memory_mb: usize = if (measured_cuda_arm_linux) measuredCompileMemoryMiB(28_989_366_272) catch unreachable else if (measured_metal_arm_macos) measuredCompileMemoryMiB(24_442_224_640) catch unreachable else if (measured_all_accelerators_arm_macos) 30720 else if (measured_cuda_pjrt_arm_linux) |profile| profile.cli_mib else if (darwin_linux_release) 14976 else if (native_linux_release) 12800 else if (target.result.os.tag == .macos) 14 * 1024 else 7 * 1024;
    const compile_memory_mb = b.option(usize, "inference-compile-memory-mb", "Declared standalone inference compiler memory bound in MiB") orelse
        default_compile_memory_mb;
    if (compile_memory_mb == 0) @panic("inference compiler memory bound must be positive");
    const exe = b.addExecutable(.{
        .name = "antfly-inference-dev",
        .max_rss = std.math.mul(usize, compile_memory_mb, 1024 * 1024) catch @panic("inference compiler memory bound overflows"),
        .root_module = b.createModule(.{
            .root_source_file = b.path(pathJoin(b, inference_root, "src/main.zig")),
            .target = target,
            .optimize = optimize,
        }),
    });
    graph.linkBuildInfo(exe.root_module);
    exe.root_module.strip = options.strip;
    exe.root_module.addImport("inference", graph.inference_mod);
    exe.root_module.addImport("build_options", graph.build_options_mod);
    exe.root_module.addImport("structlog", graph.structlog_mod);
    exe.root_module.addImport("antfly_platform", graph.platform_mod);
    exe.root_module.link_libc = link_libc;
    return exe;
}

const InferenceRootImports = struct {
    build_info_mod: *std.Build.Module,
    identities: jit_identity.Modules,
    build_options_mod: *std.Build.Module,
    json_mod: *std.Build.Module,
    httpx_mod: *std.Build.Module,
    inference_api_mod: *std.Build.Module,
    inference_audio_mod: *std.Build.Module,
    inference_chunker_mod: *std.Build.Module,
    jinja_mod: *std.Build.Module,
    inference_tokenizer_mod: *std.Build.Module,
    inference_hf_tokenizer_mod: *std.Build.Module,
    inference_linalg_mod: *std.Build.Module,
    tile_mod: *std.Build.Module,
    inference_fixed_tokenizer_data_mod: *std.Build.Module,
    jsonschema_mod: *std.Build.Module,
    scraping_mod: *std.Build.Module,
    image_mod: *std.Build.Module,
    ml_mod: *std.Build.Module,
    ml_tabular_mod: *std.Build.Module,
    prometheus_mod: *std.Build.Module,
    structlog_mod: *std.Build.Module,
    onnx: OnnxModules,
    pjrt_mod: ?*std.Build.Module,
    platform_mod: *std.Build.Module,
    protobuf_mod: *std.Build.Module,
    reader_config_mod: *std.Build.Module,
    inference_client_mod: ?*std.Build.Module,
};

pub fn addInferenceRootImports(module: *std.Build.Module, imports: InferenceRootImports) void {
    module.addImport("build_info", imports.build_info_mod);
    imports.identities.addImports(module);
    module.addImport("build_options", imports.build_options_mod);
    module.addImport("antfly-json", imports.json_mod);
    module.addImport("httpx", imports.httpx_mod);
    module.addImport("inference_api", imports.inference_api_mod);
    module.addImport("inference_audio", imports.inference_audio_mod);
    module.addImport("inference_chunker", imports.inference_chunker_mod);
    module.addImport("jinja", imports.jinja_mod);
    module.addImport("inference_tokenizer", imports.inference_tokenizer_mod);
    module.addImport("inference_hf_tokenizer", imports.inference_hf_tokenizer_mod);
    module.addImport("inference_linalg", imports.inference_linalg_mod);
    module.addImport("antfly_tile", imports.tile_mod);
    module.addImport("inference_fixed_tokenizer_data", imports.inference_fixed_tokenizer_data_mod);
    module.addImport("antfly_jsonschema", imports.jsonschema_mod);
    module.addImport("antfly_scraping", imports.scraping_mod);
    module.addImport("antfly_image", imports.image_mod);
    module.addImport("ml", imports.ml_mod);
    module.addImport("ml_tabular", imports.ml_tabular_mod);
    module.addImport("prometheus", imports.prometheus_mod);
    module.addImport("structlog", imports.structlog_mod);
    module.addImport("onnx_graph", imports.onnx.graph);
    module.addImport("onnx_data", imports.onnx.data);
    if (imports.pjrt_mod) |pjrt| module.addImport("pjrt", pjrt);
    module.addImport("antfly_platform", imports.platform_mod);
    module.addImport("protobuf", imports.protobuf_mod);
    module.addImport("antfly_reader_config", imports.reader_config_mod);
    if (imports.inference_client_mod) |mod| {
        module.addImport("inference_client", mod);
    }
}

/// Product artifacts depend only on settings for compiled backends.
pub fn addBuildOptions(b: *std.Build, backend: BackendOptions) *std.Build.Step.Options {
    var active = backend;
    if (!active.enable_cuda) {
        active.cuda_artifacts = "fatbin";
        active.cuda_libraries = "auto";
    }
    if (!active.enable_wasm) {
        active.enable_webgpu = false;
        active.wasm_memory_model = "wasm32";
    }
    return addExplicitBuildOptions(b, active);
}

fn addExplicitBuildOptions(b: *std.Build, backend: BackendOptions) *std.Build.Step.Options {
    const options = b.addOptions();
    addCommonOptions(options, backend);
    options.addOption(bool, "enable_native_quant_dispatch_stats", backend.enable_native_quant_dispatch_stats);
    return options;
}

fn addCommonOptions(options: *std.Build.Step.Options, backend: BackendOptions) void {
    options.addOption(bool, "allow_downloads", backend.allow_downloads);
    options.addOption(bool, "enable_metal", backend.enable_metal);
    options.addOption(bool, "enable_cuda", backend.enable_cuda);
    options.addOption([]const u8, "cuda_artifacts", backend.cuda_artifacts);
    options.addOption([]const u8, "cuda_libraries", backend.cuda_libraries);
    options.addOption(bool, "enable_pjrt", backend.enable_pjrt);
    options.addOption(bool, "enable_native", backend.enable_native);
    options.addOption(bool, "enable_system_blas", backend.enable_system_blas);
    options.addOption(bool, "enable_runtime_openblas", backend.enable_runtime_openblas);
    options.addOption(bool, "enable_wasm", backend.enable_wasm);
    options.addOption(bool, "enable_webgpu", backend.enable_webgpu);
    options.addOption(bool, "link_libc", backend.link_libc);
    options.addOption([]const u8, "wasm_memory_model", backend.wasm_memory_model);
    options.addOption(bool, "skip_openapi", backend.skip_openapi);
    options.addOption([]const u8, "dev_architectures", backend.dev_architectures);
    options.addOption([]const u8, "test_architectures", backend.test_architectures);
}

/// Entrypoints resolve the scripts owner and share a host compiler when available.
pub fn addInferenceApiOverride(
    b: *std.Build,
    comptime openapi_build: type,
    scripts_root: std.Build.LazyPath,
    compiler: ?*std.Build.Step.Compile,
) ?std.Build.LazyPath {
    const spec = b.option([]const u8, "inference-openapi-spec", "Path to the inference OpenAPI YAML spec used to generate inference_api") orelse return null;
    return openapi_build.addGeneratedDirectory(b, .{
        .compiler = compiler orelse b.dependency("openapi", .{ .target = b.graph.host, .optimize = .safe }).artifact("openapi-zig"),
        .scripts_root = scripts_root,
        .spec = b.path(spec),
        .package_name = "inference_api",
        .generate = "types,server,client",
        .import_mappings = &.{
            .{ "./config.yaml", "antfly_inference_config_openapi" },
            .{ "../shared/generating.yaml", "antfly_generating_openapi" },
            .{ "../shared/chunking.yaml", "antfly_chunking_api_openapi" },
            .{ "../ai/extraction.yaml", "antfly_extraction_openapi" },
            .{ "../ai/decision.yaml", "antfly_decision_openapi" },
        },
    });
}

fn addInferenceApiModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    httpx_mod: *std.Build.Module,
    skip_openapi: bool,
    paths: Paths,
    register_public_modules: bool,
    shared: SharedModules,
) *std.Build.Module {
    const generating_openapi_mod = shared.generating_openapi orelse addOrCreateModule(b, register_public_modules, "antfly_generating_openapi", .{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_generating_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    });
    if (shared.generating_openapi == null) generating_openapi_mod.addImport("antfly_provider_openapi", b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_provider_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    }));
    const chunking_api_openapi_mod = shared.chunking_api_openapi orelse addChunkingApiOpenApiModule(b, target, optimize, paths, generating_openapi_mod);

    const config_openapi_mod = shared.inference_config_openapi orelse blk: {
        const module = b.createModule(.{
            .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_inference_config_openapi/root.zig")),
            .target = target,
            .optimize = optimize,
        });
        module.addImport("antfly_generating_openapi", generating_openapi_mod);
        module.addImport("antfly_chunking_api_openapi", chunking_api_openapi_mod);
        module.addImport("antfly_s3_openapi", shared.s3_openapi.?);
        inline for (.{ "scraping", "logging", "resources" }) |name| {
            module.addImport("antfly_" ++ name ++ "_openapi", b.createModule(.{
                .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_" ++ name ++ "_openapi/root.zig")),
                .target = target,
                .optimize = optimize,
            }));
        }
        break :blk module;
    };

    if (skip_openapi) {
        const empty_wf = b.addWriteFiles();
        const empty_root = empty_wf.add("inference_api_stub.zig",
            \\comptime {
            \\    @compileError("inference_api is unavailable because -Dskip-openapi=true was set; build a target that does not import the generated HTTP server/client API.");
            \\}
            \\
        );
        const mod = addOrCreateModule(b, register_public_modules, "inference_api", .{
            .root_source_file = empty_root,
            .target = target,
            .optimize = optimize,
        });
        mod.addImport("antfly_decision_openapi", addDecisionOpenApiModule(b, target, optimize, paths, generating_openapi_mod));
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_inference_config_openapi", config_openapi_mod);
        mod.addImport("antfly_generating_openapi", generating_openapi_mod);
        mod.addImport("antfly_chunking_api_openapi", chunking_api_openapi_mod);
        return mod;
    }

    if (shared.inference_api_source == null) {
        const mod = addOrCreateModule(b, register_public_modules, "inference_api", .{
            .root_source_file = b.path(pathJoin(b, paths.inference_root, "src/api/generated/inference_api/root.zig")),
            .target = target,
            .optimize = optimize,
        });
        mod.addImport("antfly_decision_openapi", addDecisionOpenApiModule(b, target, optimize, paths, generating_openapi_mod));
        mod.addImport("httpx", httpx_mod);
        mod.addImport("antfly_inference_config_openapi", config_openapi_mod);
        mod.addImport("antfly_generating_openapi", generating_openapi_mod);
        mod.addImport("antfly_chunking_api_openapi", chunking_api_openapi_mod);
        mod.addImport("antfly_extraction_openapi", shared.extraction_openapi orelse addExtractionOpenApiModule(b, target, optimize, paths, generating_openapi_mod));
        return mod;
    }

    const gen_dir = shared.inference_api_source.?;
    const mod = addOrCreateModule(b, register_public_modules, "inference_api", .{
        .root_source_file = gen_dir.path(b, "root.zig"),
        .target = target,
        .optimize = optimize,
    });
    mod.addImport("antfly_decision_openapi", addDecisionOpenApiModule(b, target, optimize, paths, generating_openapi_mod));
    mod.addImport("httpx", httpx_mod);
    mod.addImport("antfly_inference_config_openapi", config_openapi_mod);
    mod.addImport("antfly_generating_openapi", generating_openapi_mod);
    mod.addImport("antfly_chunking_api_openapi", chunking_api_openapi_mod);
    mod.addImport("antfly_extraction_openapi", shared.extraction_openapi orelse addExtractionOpenApiModule(b, target, optimize, paths, generating_openapi_mod));
    return mod;
}

fn addDecisionOpenApiModule(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize, paths: Paths, generating: *std.Build.Module) *std.Build.Module {
    _ = target;
    _ = optimize;
    return @import("decision_modules.zig").createOpenApi(b, b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_decision_openapi/root.zig")), generating);
}

fn addChunkingApiOpenApiModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    paths: Paths,
    generating_openapi_mod: *std.Build.Module,
) *std.Build.Module {
    const mod = b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_chunking_api_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    });
    mod.addImport("antfly_generating_openapi", generating_openapi_mod);
    return mod;
}

fn addExtractionOpenApiModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    paths: Paths,
    generating_openapi_mod: *std.Build.Module,
) *std.Build.Module {
    const mod = b.createModule(.{
        .root_source_file = b.path(pathJoin(b, paths.shared_lib_root, "pkg/antfly-embedded/src/openapi/generated/antfly_extraction_openapi/root.zig")),
        .target = target,
        .optimize = optimize,
    });
    mod.addImport("antfly_generating_openapi", generating_openapi_mod);
    return mod;
}

fn createSharedModule(config: Config, relative_path: []const u8) *std.Build.Module {
    return config.b.createModule(.{
        .root_source_file = config.b.path(pathJoin(config.b, config.paths.shared_lib_root, relative_path)),
        .target = config.target,
        .optimize = config.optimize,
    });
}

fn createSharedModuleNamed(config: Config, public_name: []const u8, relative_path: []const u8) *std.Build.Module {
    return addOrCreateModule(config.b, config.register_public_modules, public_name, .{
        .root_source_file = config.b.path(pathJoin(config.b, config.paths.shared_lib_root, relative_path)),
        .target = config.target,
        .optimize = config.optimize,
    });
}

fn addOrCreateModule(b: *std.Build, register_public_modules: bool, name: []const u8, options: std.Build.Module.CreateOptions) *std.Build.Module {
    if (register_public_modules) return b.addModule(name, options);
    return b.createModule(options);
}

pub fn configureRuntimeLinks(
    b: *std.Build,
    module: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    backend: BackendOptions,
    paths: Paths,
) void {
    if (backend.link_libc) {
        addMacosSdkPaths(b, module, target);
    }
    if (backend.enable_system_blas) {
        configureSystemBlas(b, module, target, backend.blas_root);
    }
    configureMetal(b, module, target, backend.enable_metal, paths);
    configureCudaVideo(b, module, target, backend.enable_cuda, paths);
}

pub fn configureCudaVideo(b: *std.Build, module: *std.Build.Module, target: std.Build.ResolvedTarget, enabled: bool, paths: Paths) void {
    // The decoder binds the NVIDIA driver with dlopen at runtime and its
    // headers are vendored, so it builds without CUDA. Zig callers reference
    // its symbols whether or not the CUDA backend is enabled; linking it
    // on every Linux build keeps `-Dcuda=false` links resolvable.
    _ = enabled;
    if (target.result.os.tag != .linux) return;
    module.addCSourceFile(.{ .file = b.path(pathJoin(b, paths.inference_root, "src/ops/cuda/video_decode.c")), .flags = &.{"-std=c11"} });
}

pub fn configureSystemBlas(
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
        module.addIncludePath(b.graph.cwdRelativePath(b.fmt("{s}/include", .{root})));
        module.addLibraryPath(b.graph.cwdRelativePath(b.fmt("{s}/lib", .{root})));
        module.addRPath(b.graph.cwdRelativePath(b.fmt("{s}/lib", .{root})));
    }
    module.linkSystemLibrary("openblas", .{});
}

pub fn configureMetal(
    b: *std.Build,
    module: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    enable_metal: bool,
    paths: Paths,
) void {
    if (!enable_metal or target.result.os.tag != .macos) return;
    addMacosSdkPaths(b, module, target);
    module.linkFramework("Foundation", .{});
    module.linkFramework("Metal", .{});
    module.linkFramework("MetalPerformanceShaders", .{});
    module.addCSourceFile(.{ .file = b.path(pathJoin(b, paths.inference_root, "src/backends/metal_kernels.m")), .flags = &.{"-fobjc-arc"} });
    module.linkFramework("MetalPerformanceShadersGraph", .{});
    module.link_libcpp = true;
    module.addCSourceFile(.{ .file = b.path(pathJoin(b, paths.inference_root, "src/ops/metal/bf16_mps.mm")), .flags = &.{ "-fobjc-arc", "-std=c++17" } });
}

fn addMacosSdkPaths(b: *std.Build, module: *std.Build.Module, target: std.Build.ResolvedTarget) void {
    @import("antfly_platform").addMacosSdkPaths(b, module, target);
}

fn pathJoin(b: *std.Build, root: []const u8, relative_path: []const u8) []const u8 {
    if (root.len == 0) return relative_path;
    return b.fmt("{s}/{s}", .{ root, relative_path });
}

/// Keep optional ISA instructions in a distinct object. Importers remain
/// baseline compatible, including GNU/musl, static binaries, and PIC users.
pub fn addX86Kernels(b: *std.Build, module: *std.Build.Module, root: std.Build.LazyPath, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) void {
    if (target.result.os.tag != .linux or target.result.cpu.arch != .x86_64) return;
    var query = target.query;
    query.cpu_model = .baseline;
    query.cpu_features_add = std.Target.x86.featureSet(&.{ .avx, .avx2, .fma, .f16c });
    query.cpu_features_sub = .empty;
    const object = b.addObject(.{
        .name = "antfly-linalg-avx2",
        .root_module = b.createModule(.{
            .root_source_file = root.path(b, "src/x86_avx2.zig"),
            .target = b.resolveTargetQuery(query),
            .optimize = optimize,
            .pic = true,
        }),
    });
    module.addObject(object);
    query.cpu_features_add = std.Target.x86.featureSet(&.{ .avx, .avx2, .fma, .f16c, .avx512f, .avx512bw, .avx512dq, .avx512vl });
    const wide = b.addObject(.{
        .name = "antfly-linalg-avx512",
        .root_module = b.createModule(.{
            .root_source_file = root.path(b, "src/x86_avx512.zig"),
            .target = b.resolveTargetQuery(query),
            .optimize = optimize,
            .pic = true,
        }),
    });
    module.addObject(wide);
}

/// Source library suites use the original PDF package without changing the
/// production document module's native owner selection.
pub fn sourceDocumentsModule(b: *std.Build, original: *std.Build.Module, pdf: *std.Build.Module) *std.Build.Module {
    const graph = @import("module_rewrite.zig");
    const image = pdf.import_table.get("antfly_image").?;
    const replacements = [_]graph.Replacement{
        .{ .source = original.import_table.get("antfly_image").?, .target = image },
        .{ .source = original.import_table.get("antfly_pdf").?, .target = pdf },
    };
    var source: graph.Rewriter = .{ .b = b, .replacements = &replacements };
    return source.rewrite(original);
}

test "measured implicit baseline CUDA compiler bounds use exact byte peaks and checked headroom" {
    try std.testing.expectEqual(@as(usize, 31104), try measuredCompileMemoryMiB(26_062_315_520));
    try std.testing.expectEqual(@as(usize, 34560), try measuredCompileMemoryMiB(28_989_366_272));
    try std.testing.expectEqual(@as(usize, 42176), try measuredCompileMemoryMiB(35_334_074_368));
    try std.testing.expectEqual(@as(usize, 70336), try measuredCompileMemoryMiB(58_988_552_192));
    try std.testing.expectEqual(@as(usize, 64), try measuredCompileMemoryMiB(1));
    try std.testing.expectEqual(@as(usize, 64), try measuredCompileMemoryMiB(53_687_091));
    try std.testing.expectEqual(@as(usize, 128), try measuredCompileMemoryMiB(53_687_092));
    try std.testing.expectError(error.InvalidCompilerPeak, measuredCompileMemoryMiB(0));
    try std.testing.expectError(error.Overflow, measuredCompileMemoryMiB(std.math.maxInt(usize)));
}

test "measured implicit baseline CUDA profile excludes native CPU overrides targets flags and filtered suites" {
    // Pure resolved metadata; no host probing, target detection or IO.
    const os = std.Target.Os.Tag.linux.defaultVersionRange(.aarch64, .gnu);
    const result: std.Target = .{ .cpu = std.Target.Cpu.baseline(.aarch64, os), .os = os, .abi = .gnu, .ofmt = .elf };
    var host: std.Build.ResolvedTarget = .{ .query = .{}, .result = result };
    host.result.cpu = std.Target.aarch64.cpu.cortex_x925.toCpu(.aarch64);
    const implicit: std.Build.ResolvedTarget = .{ .query = .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu }, .result = result };
    var target = implicit;
    const options: StandaloneCompileOptions = .{ .strip = false, .enable_cuda = true, .enable_pjrt = true, .enable_metal = false };
    const profile = measuredCudaPjrtCompileMemory(host, target, .fast, options).?;
    try std.testing.expectEqual(@as(?usize, 31104), profile.bench_server_mib);
    try std.testing.expectEqual(@as(usize, 42176), profile.cli_mib);
    try std.testing.expectEqual(@as(?usize, 70336), profile.testMiB(0, false));
    try std.testing.expectEqual(@as(?usize, null), profile.testMiB(1, false));
    try std.testing.expectEqual(@as(?usize, null), profile.testMiB(0, true));
    target.query.cpu_model = .baseline;
    const baseline = measuredCudaPjrtCompileMemory(host, target, .fast, options).?;
    try std.testing.expectEqual(@as(?usize, null), baseline.bench_server_mib);
    try std.testing.expectEqual(@as(usize, 41984), baseline.cli_mib);
    try std.testing.expectEqual(@as(usize, 70144), baseline.unfiltered_test_mib);
    target = host; // True native Cortex-X925 has no measured default claim.
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.query.cpu_model = .native;
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.query.cpu_model = .{ .explicit = result.cpu.model };
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.result.cpu = std.Target.aarch64.cpu.cortex_x925.toCpu(.aarch64);
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.query.cpu_features_add.addFeature(@backingInt(std.Target.aarch64.Feature.aes));
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.query.cpu_features_sub.addFeature(@backingInt(std.Target.aarch64.Feature.aes));
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.result.cpu.features.addFeature(@backingInt(std.Target.aarch64.Feature.aes));
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.query.glibc_version = .{ .major = 2, .minor = 39, .patch = 0 };
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.result.abi = .musl;
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    target = implicit;
    target.result.cpu.arch = .x86_64;
    try std.testing.expect(measuredCudaPjrtCompileMemory(host, target, .fast, options) == null);
    var other_host = host;
    other_host.result.abi = .musl;
    try std.testing.expect(measuredCudaPjrtCompileMemory(other_host, implicit, .fast, options) == null);
    other_host = host;
    other_host.result.os.tag = .macos;
    try std.testing.expect(measuredCudaPjrtCompileMemory(other_host, implicit, .fast, options) == null);
    for ([_]std.lang.Optimize{ .debug, .safe, .small }) |optimize| try std.testing.expect(measuredCudaPjrtCompileMemory(host, implicit, optimize, options) == null);
    for (0..4) |flag| {
        var changed = options;
        switch (flag) {
            0 => changed.strip = true,
            1 => changed.enable_cuda = false,
            2 => changed.enable_pjrt = false,
            else => changed.enable_metal = true,
        }
        try std.testing.expect(measuredCudaPjrtCompileMemory(host, implicit, .fast, changed) == null);
    }
}
