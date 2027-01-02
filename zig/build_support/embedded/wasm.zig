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

//! The browser runtime owns one target/profile and never receives native modules.
const std = @import("std");
const storage_build = @import("storage.zig");
const platform_build = @import("antfly_platform");
const image_build = @import("../../lib/image/build_support.zig");
const pdf_build = @import("../../lib/pdf/build_support.zig");
const tokenizer_build = @import("../../lib/tokenizer/build_support.zig");
const codegen = @import("../openapi.zig");
const configureBrowserModule = @import("embedded.zig").configureBrowserModule;
const addSnowballModule = @import("snowball.zig").addSnowballModule;

pub const Result = struct {
    artifact: *std.Build.Step.Compile,
    install: []const *std.Build.Step,
    smoke: *std.Build.Step.Run,
};

pub fn add(b: *std.Build, sentencepiece_proto_source: std.Build.LazyPath, version: []const u8) Result {
    // ReleaseSafe avoids LLVM inference miscompilation and V8's local-variable
    // limit for unoptimized database batch functions.
    const optimize: std.lang.Optimize = .safe;
    // Browser bundles retain ReleaseSafe checks but do not need DWARF in the
    // shipped module. Keep debugger metadata an explicit opt-in: it accounts
    // for most of the bundle size and its Linux LLVM build exhausted 24 GiB.
    const strip = b.option(bool, "wasm-strip", "Strip embedded WASM debug information") orelse true;
    const wasm_target = b.resolveTargetQuery(.{
        .cpu_arch = .wasm32,
        .os_tag = .freestanding,
        .cpu_features_add = std.Target.wasm.featureSet(&.{ .atomics, .bulk_memory, .simd128 }),
    });
    const build_options = storage_build.makeRootBuildOptions(b, false, false, false, false, false);
    const json_mod = b.createModule(.{ .root_source_file = b.path("lib/json/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    const httpx_mod = b.createModule(.{ .root_source_file = b.path("lib/httpx/src/httpx.zig"), .target = wasm_target, .optimize = optimize });
    httpx_mod.addImport("antfly-json", json_mod);
    const api = codegen.createCommittedModules(b, .{
        .create_decision_api = @import("../../lib/decisions/build.zig").createOpenApi,
        .root = b.path("pkg/antfly-embedded/src/openapi/generated"),
        .client_root = b.path("pkg/antfly-client/src/openapi/generated"),
        .server_root = b.path("pkg/antfly-server-api/src/openapi/generated"),
        .target = wasm_target,
        .optimize = optimize,
        .json = json_mod,
        .httpx = httpx_mod,
    });
    // Browser readers consume wire contracts, never the inference server or
    // its native provider graph. Reuse the canonical shared schema owners.
    const inference_api_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/api/generated/inference_api/types.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const decision_api_mod = @import("../../lib/decisions/build.zig").createOpenApi(b, b.path("pkg/antfly-embedded/src/openapi/generated/antfly_decision_openapi/root.zig"), api.generating);
    inference_api_mod.addImport("antfly_decision_openapi", decision_api_mod);
    inference_api_mod.addImport("antfly_chunking_api_openapi", api.chunking_api);
    inference_api_mod.addImport("antfly_extraction_openapi", api.extraction);
    inference_api_mod.addImport("antfly_generating_openapi", api.generating);
    inference_api_mod.addImport("antfly_inference_config_openapi", api.inference_config);
    const wasm_protobuf_mod = b.dependency("protobuf", .{ .target = wasm_target, .optimize = optimize }).module("protobuf");
    const wasm_handlebars_mod = b.dependency("handlebars", .{ .target = wasm_target, .optimize = optimize }).module("handlebars");
    const wasm_platform_mod = platform_build.createModule(b, .{
        .root_source_file = b.path("lib/platform/src/root.zig"),
        .filesystem_capacity_source_file = b.path("lib/platform/src/filesystem_capacity.c"),
        .target = wasm_target,
        .optimize = optimize,
        .link_libc = false,
    });
    const wasm_credentials_mod = b.createModule(.{
        .root_source_file = b.path("lib/credentials/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_objectstore_mod = b.createModule(.{
        .root_source_file = b.path("lib/objectstore/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_google_mod = b.createModule(.{
        .root_source_file = b.path("lib/google/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_tile_mod = b.createModule(.{
        .root_source_file = b.path("lib/tile/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_vector_mod = b.createModule(.{
        .root_source_file = b.path("lib/vector/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_hash_mod = b.createModule(.{
        .root_source_file = b.path("lib/hash/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_vectorindex_mod = b.createModule(.{
        .root_source_file = b.path("lib/vectorindex/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_bloom_mod = b.createModule(.{
        .root_source_file = b.path("lib/bloom/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_image_mod = image_build.createModule(b, b.path("lib/image"), wasm_target, optimize, wasm_hash_mod);
    const wasm_pdf_standard_fonts_mod = @import("../antfly/fonts.zig").create(b, wasm_target, optimize);
    const wasm_font_mod = b.createModule(.{
        .root_source_file = b.path("lib/font/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_pdf_mod = pdf_build.createModule(b, b.path("lib/pdf"), wasm_target, optimize, wasm_image_mod, wasm_hash_mod, wasm_font_mod, wasm_pdf_standard_fonts_mod, wasm_platform_mod);
    const wasm_sentencepiece_proto_mod = tokenizer_build.createSentencePieceProtoModule(b, sentencepiece_proto_source, wasm_protobuf_mod);
    wasm_google_mod.addImport("httpx", httpx_mod);
    wasm_google_mod.addImport("antfly_credentials", wasm_credentials_mod);
    wasm_google_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_objectstore_mod.addImport("httpx", httpx_mod);
    wasm_objectstore_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_objectstore_mod.addImport("antfly_google", wasm_google_mod);
    wasm_vector_mod.addImport("protobuf", wasm_protobuf_mod);
    wasm_vector_mod.addImport("antfly_tile", wasm_tile_mod);
    wasm_vectorindex_mod.addImport("antfly_vector", wasm_vector_mod);
    wasm_vectorindex_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_vectorindex_mod.addImport("antfly_hash", wasm_hash_mod);
    const fst_mod = b.createModule(.{ .root_source_file = b.path("lib/fst/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    const grapheme_mod = b.createModule(.{ .root_source_file = b.path("lib/tokenizer/src/grapheme.zig"), .target = wasm_target, .optimize = optimize });
    const regex_mod = b.createModule(.{ .root_source_file = b.path("lib/regex/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    regex_mod.addImport("antfly_fst", fst_mod);
    regex_mod.addImport("antfly_grapheme", grapheme_mod);
    regex_mod.addImport("antfly_platform", wasm_platform_mod);
    const sql_regex_mod = @import("../../lib/sql_regex/build.zig").createModule(b, wasm_target, optimize, b.path("lib/sql_regex"));
    regex_mod.addImport("antfly_capture_regex", sql_regex_mod.import_table.get("antfly_capture_regex").?);
    const chunking_mod = b.createModule(.{ .root_source_file = b.path("lib/chunking/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    chunking_mod.addImport("antfly-json", json_mod);
    chunking_mod.addImport("antfly_chunking_api_openapi", api.chunking_api);
    chunking_mod.addImport("antfly_chunking_openapi", api.chunking);
    const cloudflare_config_mod = b.createModule(.{ .root_source_file = b.path("lib/cloudflare/routing.zig"), .target = wasm_target, .optimize = optimize });
    cloudflare_config_mod.addAnonymousImport("cloudflare_api", .{ .root_source_file = b.path("pkg/antfly-embedded/src/openapi/generated/cloudflare_api/root.zig") });
    const reranking_mod = b.createModule(.{ .root_source_file = b.path("lib/reranking/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    reranking_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    reranking_mod.addImport("antfly-json", json_mod);
    reranking_mod.addImport("antfly_reranking_openapi", api.reranking);
    const embedded_wasm_deps = .{
        build_options,
        storage_build.createBuildCapabilities(b, false),
        json_mod,
        api.public,
        api.query,
        api.indexes,
        api.sort,
        api.metadata,
        api.schema,
        reranking_mod,
        wasm_objectstore_mod,
        httpx_mod,
        wasm_platform_mod,
        chunking_mod,
        wasm_bloom_mod,
        wasm_vector_mod,
        wasm_vectorindex_mod,
        wasm_hash_mod,
        fst_mod,
        regex_mod,
        sql_regex_mod,
        wasm_image_mod,
        wasm_font_mod,
        wasm_pdf_mod,
        wasm_handlebars_mod,
    };

    // SQL catalog filters share coercion and compiler contracts even when
    // the browser does not execute a native SQL cursor. Keep this dependency
    // in the browser profile rather than borrowing the native module.
    const wasm_sql_parser_mod = b.createModule(.{
        .root_source_file = b.path("lib/sql/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const embedded_support_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/embedded_root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_runtime_abi_mod = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_storage_boundary = @import("storage_boundary.zig").createWithOptions(b, wasm_target, optimize, .{ .runtime_abi = wasm_runtime_abi_mod });
    @call(.auto, configureBrowserModule, .{ b, wasm_storage_boundary, embedded_support_wasm_mod } ++ embedded_wasm_deps ++ .{addSnowballModule});
    embedded_support_wasm_mod.addImport("antfly_google", wasm_google_mod);
    embedded_support_wasm_mod.addImport("antfly_embeddings_openapi", api.embeddings);
    embedded_support_wasm_mod.addImport("antfly_common_openapi", api.common);
    embedded_support_wasm_mod.addImport("antfly_credentials", wasm_credentials_mod);
    embedded_support_wasm_mod.addImport("antfly_inference_config_openapi", api.inference_config);
    embedded_support_wasm_mod.addImport("antfly_logging_openapi", api.logging);
    embedded_support_wasm_mod.addImport("antfly_middleware_openapi", api.middleware);
    embedded_support_wasm_mod.addImport("antfly_scraping_openapi", api.scraping);
    embedded_support_wasm_mod.addImport("antfly_s3_openapi", api.s3);
    embedded_support_wasm_mod.addImport("sql_parser", wasm_sql_parser_mod);
    embedded_support_wasm_mod.addImport("antfly_sql_grammar", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/sql/grammar.zig"),
        .target = wasm_sql_parser_mod.resolved_target,
        .optimize = wasm_sql_parser_mod.optimize,
    }));
    embedded_support_wasm_mod.addImport("antfly_compress", b.createModule(.{
        .root_source_file = b.path("lib/compress/src/mod.zig"),
        .imports = &.{.{ .name = "antfly_hash", .module = wasm_hash_mod }},
        .target = wasm_target,
        .optimize = optimize,
    }));
    const wasm_cypher_mod = @import("../../lib/cypher/build_support.zig").createModule(b, b.path("lib/cypher"), wasm_target, optimize);
    wasm_cypher_mod.addImport("cypher_regex_capture", sql_regex_mod.import_table.get("antfly_capture_regex").?);
    embedded_support_wasm_mod.addImport("cypher", wasm_cypher_mod);
    embedded_support_wasm_mod.addImport("inference_api", inference_api_mod);
    const wasm_cancellation_mod = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/cancellation.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    embedded_support_wasm_mod.addImport("antfly_cancellation", wasm_cancellation_mod);
    wasm_credentials_mod.addImport("antfly_cancellation", wasm_cancellation_mod);
    wasm_credentials_mod.addImport("httpx", httpx_mod);
    wasm_credentials_mod.addImport("antfly_platform", wasm_platform_mod);
    const wasm_cache_budget_mod = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/cache_budget.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_cache_budget_mod.addImport("antfly_platform", wasm_platform_mod);
    embedded_support_wasm_mod.addImport("antfly_cache_budget", wasm_cache_budget_mod);
    wasm_cancellation_mod.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    wasm_runtime_abi_mod.addImport("httpx", httpx_mod);
    wasm_runtime_abi_mod.addImport("antfly_platform", wasm_platform_mod);
    embedded_support_wasm_mod.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    const wasm_runtime_fs_mod = b.createModule(.{
        .root_source_file = b.path("lib/runtime/src/fs.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_runtime_fs_mod.addImport("antfly_platform", wasm_platform_mod);
    embedded_support_wasm_mod.addImport("antfly_runtime_fs", wasm_runtime_fs_mod);
    embedded_support_wasm_mod.addImport("antfly_public_limits", b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/api/public_limits.zig"),
        .target = wasm_target,
        .optimize = optimize,
    }));
    embedded_support_wasm_mod.addImport("antfly_template_content", b.createModule(.{
        .root_source_file = b.path("lib/template/src/content_part.zig"),
        .target = wasm_target,
        .optimize = optimize,
    }));
    embedded_support_wasm_mod.addImport("antfly_sparse_embedding", b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/host/sparse_embedding.zig"),
        .target = wasm_target,
        .optimize = optimize,
    }));
    const wasm_matcher_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/matcher/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    const wasm_resolver_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/resolver/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_resolver_mod.addImport("antfly_grapheme", grapheme_mod);
    wasm_resolver_mod.addImport("antfly_matcher", wasm_matcher_mod);
    wasm_resolver_mod.addImport("antfly_hash", wasm_hash_mod);
    wasm_resolver_mod.addImport("antfly_platform", wasm_platform_mod);
    embedded_support_wasm_mod.addImport("antfly_resolver", wasm_resolver_mod);
    embedded_support_wasm_mod.addImport("antfly_matcher", wasm_matcher_mod);
    const wasm_data_uri_mod = b.createModule(.{
        .root_source_file = b.path("lib/scraping/src/data_uri.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    embedded_support_wasm_mod.addImport("antfly_data_uri", wasm_data_uri_mod);
    embedded_support_wasm_mod.addImport("antfly_source_reference", b.createModule(.{
        .root_source_file = b.path("lib/scraping/src/source_reference.zig"),
        .target = wasm_target,
        .optimize = optimize,
    }));
    const inference_work_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/host/work.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    inference_work_mod.addImport("antfly_data_uri", wasm_data_uri_mod);
    inference_work_mod.addImport("antfly_image", wasm_image_mod);
    embedded_support_wasm_mod.addImport("antfly_inference_work", inference_work_mod);
    const inference_remote_capabilities_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/inference/remote_capabilities.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    inference_remote_capabilities_mod.addImport("antfly-json", json_mod);
    inference_remote_capabilities_mod.addImport("antfly_platform", wasm_platform_mod);
    inference_remote_capabilities_mod.addImport("httpx", httpx_mod);
    inference_remote_capabilities_mod.addImport("antfly_inference_work", inference_work_mod);
    inference_remote_capabilities_mod.addImport("antfly_cancellation", wasm_cancellation_mod);
    embedded_support_wasm_mod.addImport("antfly_inference_remote_capabilities", inference_remote_capabilities_mod);
    const inference_execution_control_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/host/execution_control.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    inference_execution_control_mod.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    const wasm_document_runs_mod = b.createModule(.{
        .root_source_file = b.path("lib/readers/src/document_runs.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    inference_execution_control_mod.addImport("antfly_document_runs", wasm_document_runs_mod);
    inference_execution_control_mod.addImport("antfly_platform", wasm_platform_mod);
    inference_execution_control_mod.addImport("antfly_cancellation", wasm_cancellation_mod);
    const inference_execution_context_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/inference/execution_context.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    inference_execution_context_mod.addImport("antfly_platform", wasm_platform_mod);
    inference_execution_context_mod.addImport("httpx", httpx_mod);
    inference_execution_context_mod.addImport("antfly_inference_remote_capabilities", inference_remote_capabilities_mod);
    inference_execution_context_mod.addImport("antfly_cancellation", wasm_cancellation_mod);
    inference_execution_context_mod.addImport("antfly_inference_execution_control", inference_execution_control_mod);
    embedded_support_wasm_mod.addImport("antfly_inference_execution_context", inference_execution_context_mod);
    const wasm_documents = b.createModule(.{
        .root_source_file = b.path("lib/documents/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_documents.addImport("antfly_hash", wasm_hash_mod);
    wasm_documents.addImport("antfly_image", wasm_image_mod);
    wasm_documents.addImport("antfly_pdf", wasm_pdf_mod);
    embedded_support_wasm_mod.addImport("antfly_documents", wasm_documents);
    const wasm_reader_config = b.createModule(.{
        .root_source_file = b.path("lib/readers/src/config.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_reader_config.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    embedded_support_wasm_mod.addImport("antfly_reader_config", wasm_reader_config);
    const wasm_readers_mod = b.createModule(.{
        .root_source_file = b.path("lib/readers/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_readers_mod.addImport("antfly_document_runs", wasm_document_runs_mod);
    wasm_readers_mod.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    wasm_readers_mod.addImport("antfly_reader_config", wasm_reader_config);
    const wasm_scraping_mod = b.createModule(.{
        .root_source_file = b.path("lib/scraping/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_scraping_mod.addImport("antfly_source_reference", embedded_support_wasm_mod.import_table.get("antfly_source_reference").?);
    wasm_scraping_mod.addImport("objectstore", wasm_objectstore_mod);
    wasm_scraping_mod.addImport("httpx", httpx_mod);
    wasm_scraping_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_scraping_mod.addImport("antfly_data_uri", wasm_data_uri_mod);
    embedded_support_wasm_mod.addImport("antfly_scraping", wasm_scraping_mod);
    const apple_options = b.addOptions();
    apple_options.addOption(bool, "enabled", false);
    const apple_options_mod = apple_options.createModule();
    wasm_readers_mod.addImport("httpx", httpx_mod);
    wasm_readers_mod.addImport("inference_api", inference_api_mod);
    wasm_readers_mod.addImport("antfly_google", wasm_google_mod);
    wasm_readers_mod.addImport("antfly_scraping", wasm_scraping_mod);
    wasm_readers_mod.addImport("antfly_image", wasm_image_mod);
    wasm_readers_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_readers_mod.addImport("antfly_inference_work", inference_work_mod);
    wasm_readers_mod.addImport("apple_reader_options", apple_options_mod);
    embedded_support_wasm_mod.addImport("antfly_readers", wasm_readers_mod);
    const wasm_embeddings_mod = b.createModule(.{
        .root_source_file = b.path("lib/embeddings/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_embeddings_mod.addImport("antfly-json", json_mod);
    wasm_embeddings_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    wasm_embeddings_mod.addImport("antfly_embeddings_openapi", api.embeddings);
    embedded_support_wasm_mod.addImport("antfly_embeddings", wasm_embeddings_mod);

    const embedded_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    embedded_wasm_mod.addImport("embedded_support", embedded_support_wasm_mod);

    const embedded_db_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/db.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    embedded_db_wasm_mod.addImport("embedded_support", embedded_support_wasm_mod);

    const embedded_api_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/engine/api.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    embedded_api_wasm_mod.addImport("embedded_support", embedded_support_wasm_mod);
    embedded_api_wasm_mod.addImport("embedded_db_surface", embedded_db_wasm_mod);
    embedded_wasm_mod.addImport("embedded_db_surface", embedded_db_wasm_mod);
    embedded_wasm_mod.addImport("embedded_api_surface", embedded_api_wasm_mod);

    const antfly_embedded_db_pkg_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/db.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    antfly_embedded_db_pkg_wasm_mod.addImport("embedded_db_surface", embedded_db_wasm_mod);

    const antfly_embedded_api_pkg_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/api.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    antfly_embedded_api_pkg_wasm_mod.addImport("embedded_api_surface", embedded_api_wasm_mod);

    const antfly_embedded_pkg_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    antfly_embedded_pkg_wasm_mod.addImport("embedded_surface", embedded_wasm_mod);

    // --- Inference WASM modules for unified antfly.wasm ---
    const inference_wasm_build_options = b.addOptions();
    inference_wasm_build_options.addOption(bool, "enable_pjrt", false);
    inference_wasm_build_options.addOption(bool, "enable_cuda", false);
    inference_wasm_build_options.addOption([]const u8, "cuda_artifacts", "portable");
    inference_wasm_build_options.addOption([]const u8, "cuda_libraries", "off");
    inference_wasm_build_options.addOption(bool, "enable_metal", false);
    inference_wasm_build_options.addOption(bool, "enable_native", false);
    inference_wasm_build_options.addOption(bool, "enable_system_blas", false);
    inference_wasm_build_options.addOption(bool, "enable_wasm", true);
    inference_wasm_build_options.addOption(bool, "enable_webgpu", true);
    inference_wasm_build_options.addOption(bool, "link_libc", false);
    inference_wasm_build_options.addOption(bool, "skip_openapi", false);
    inference_wasm_build_options.addOption([]const u8, "wasm_memory_model", "wasm32");
    inference_wasm_build_options.addOption(bool, "enable_native_quant_dispatch_stats", false);
    const inference_wasm_build_options_mod = inference_wasm_build_options.createModule();

    const wasm_inference_jinja_mod = b.createModule(.{
        .root_source_file = b.path("lib/jinja/src/jinja.zig"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
    });
    const wasm_inference_tokenizer_mod = b.createModule(.{
        .root_source_file = b.path("lib/tokenizer/src/tokenizer.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_inference_tokenizer_mod.addImport("antfly_grapheme", grapheme_mod);
    wasm_inference_tokenizer_mod.addImport("sentencepiece_proto", wasm_sentencepiece_proto_mod);
    wasm_inference_tokenizer_mod.addImport("antfly_platform", wasm_platform_mod);
    const wasm_inference_hf_tokenizer_mod = b.createModule(.{
        .root_source_file = b.path("lib/tokenizer/src/hf_root.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_inference_hf_tokenizer_mod.addImport("inference_tokenizer", wasm_inference_tokenizer_mod);
    wasm_inference_hf_tokenizer_mod.addImport("antfly_platform", wasm_platform_mod);
    const wasm_inference_linalg_mod = b.createModule(.{
        .root_source_file = b.path("lib/linalg/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_inference_linalg_mod.addImport("antfly_tile", wasm_tile_mod);
    const wasm_inference_ml_mod = b.createModule(.{
        .root_source_file = b.path("lib/ml/src/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
    });
    wasm_inference_ml_mod.addImport("antfly_platform", wasm_platform_mod);
    const wasm_onnx = @import("onnx_graph").support.create(b, .{
        .root = b.path("lib/onnx"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
        .protobuf = wasm_protobuf_mod,
        .ml = wasm_inference_ml_mod,
    });
    const wasm_inference_audio_mod = b.createModule(.{
        .root_source_file = b.path("lib/audio/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    @import("antfly_media").support.attach(b, wasm_inference_audio_mod, b.path("lib/media"));
    // Browser-owned modules must share the same media/image identities as
    // audio and storage. Never borrow target-specific native runtime modules.
    const wasm_chunker_mod = b.createModule(.{
        .root_source_file = b.path("lib/chunker/src/mod.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    wasm_chunker_mod.addImport("inference_audio", wasm_inference_audio_mod);
    wasm_chunker_mod.addImport("inference_hf_tokenizer", wasm_inference_hf_tokenizer_mod);
    wasm_chunker_mod.addImport("antfly_image", wasm_image_mod);
    wasm_chunker_mod.addImport("antfly_hash", wasm_hash_mod);
    const fixed_tokenizer_files = b.addWriteFiles();
    _ = fixed_tokenizer_files.addCopyFile(b.path("lib/tokenizer/testdata/embedder/tokenizer.json"), "tokenizer.json");
    wasm_chunker_mod.addImport("inference_fixed_tokenizer_data", b.createModule(.{
        .root_source_file = fixed_tokenizer_files.add("root.zig", "pub const tokenizer_json = @embedFile(\"tokenizer.json\");\n"),
    }));
    embedded_support_wasm_mod.addImport("inference_chunker", wasm_chunker_mod);
    const inference_wasm_inference_mod = b.createModule(.{
        .root_source_file = b.path("pkg/inference/src/wasm_entry.zig"),
        .target = wasm_target,
        .optimize = optimize,
    });
    // The native decision owner is wired to native structured-generation
    // providers. Browser inference owns a separate source identity/profile,
    // just like the standalone inference WASM product.
    const wasm_decisions_mod = b.createModule(.{
        .root_source_file = b.path("lib/decisions/root.zig"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
    });
    const wasm_schema_mod = b.createModule(.{ .root_source_file = b.path("lib/jsonschema/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    wasm_schema_mod.addImport("antfly-json", json_mod);
    wasm_schema_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_schema_mod.addImport("antfly_regex", regex_mod);
    // Template dependency inspection shares lossless numeric equality with
    // native rendering, while retaining browser-only provider capabilities.
    embedded_support_wasm_mod.addImport("antfly_jsonschema", wasm_schema_mod);
    const wasm_generating_mod = b.createModule(.{ .root_source_file = b.path("lib/generating/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    wasm_generating_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    wasm_generating_mod.addImport("antfly-json", json_mod);
    wasm_generating_mod.addImport("antfly_generating_openapi", api.generating);
    wasm_generating_mod.addAnonymousImport("anthropic_api", .{ .root_source_file = b.path("pkg/antfly-embedded/src/openapi/generated/anthropic_api/root.zig") });
    const wasm_apple_mod = b.createModule(.{ .root_source_file = b.path("lib/apple_native/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    wasm_apple_mod.addImport("apple_native_options", apple_options_mod);
    wasm_apple_mod.addImport("antfly_platform", wasm_platform_mod);
    wasm_apple_mod.addImport("httpx", httpx_mod);
    wasm_generating_mod.addImport("antfly_apple_native", wasm_apple_mod);
    wasm_generating_mod.addAnonymousImport("antfly_chat_context", .{ .root_source_file = b.path("lib/chat_context/root.zig") });
    const wasm_cloudflare_mod = b.createModule(.{ .root_source_file = b.path("lib/cloudflare/root.zig"), .target = wasm_target, .optimize = optimize });
    wasm_cloudflare_mod.addImport("antfly_cloudflare_config", cloudflare_config_mod);
    wasm_decisions_mod.addImport("antfly_cloudflare", wasm_cloudflare_mod);
    const wasm_synthesizing_mod = b.createModule(.{ .root_source_file = b.path("lib/synthesizing/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    wasm_synthesizing_mod.addImport("antfly_audio_openapi", api.audio);
    wasm_synthesizing_mod.addImport("httpx", httpx_mod);
    wasm_synthesizing_mod.addImport("antfly_cloudflare", wasm_cloudflare_mod);
    wasm_synthesizing_mod.addImport("antfly_google", wasm_google_mod);
    embedded_support_wasm_mod.addImport("antfly_synthesizing", wasm_synthesizing_mod);
    // Browser enrichment needs provider capabilities, not native transport,
    // credentials or audio acquisition implementations.
    const wasm_transcribing_types_mod = b.createModule(.{ .root_source_file = b.path("lib/transcribing/src/types.zig"), .target = wasm_target, .optimize = optimize });
    embedded_support_wasm_mod.addImport("antfly_transcribing", wasm_transcribing_types_mod);
    const wasm_extracting_mod = b.createModule(.{ .root_source_file = b.path("lib/extracting/src/mod.zig"), .target = wasm_target, .optimize = optimize });
    wasm_extracting_mod.addImport("antfly_cloudflare", wasm_cloudflare_mod);
    wasm_extracting_mod.addImport("antfly_image", wasm_image_mod);
    wasm_extracting_mod.addImport("httpx", httpx_mod);
    wasm_extracting_mod.addImport("antfly_extraction_openapi", api.extraction);
    wasm_extracting_mod.addAnonymousImport("fastino_api", .{ .root_source_file = b.path("pkg/antfly-embedded/src/openapi/generated/fastino_api/root.zig") });
    const wasm_structured_mod = b.createModule(.{ .root_source_file = b.path("lib/structured/root.zig"), .target = wasm_target, .optimize = optimize });
    wasm_structured_mod.addImport("antfly_jsonschema", wasm_schema_mod);
    wasm_structured_mod.addImport("antfly_image", wasm_image_mod);
    wasm_structured_mod.addImport("antfly_generating", wasm_generating_mod);
    wasm_structured_mod.addImport("antfly_extracting", wasm_extracting_mod);
    const structured_boundary = @import("embedded_boundary.zig").add(b, wasm_structured_mod);
    b.step("embedded-wasm-structured-boundary-check", "Resolve constrained generation browser module dependencies").dependOn(&structured_boundary.step);
    wasm_decisions_mod.addImport("antfly_structured", wasm_structured_mod);
    wasm_resolver_mod.addImport("antfly_decisions", wasm_decisions_mod);
    embedded_support_wasm_mod.addImport("antfly_generating", wasm_generating_mod);
    embedded_support_wasm_mod.addImport("antfly_structured", wasm_structured_mod);
    embedded_support_wasm_mod.addImport("antfly_decisions", wasm_decisions_mod);
    inference_wasm_inference_mod.addImport("antfly_documents", wasm_documents);
    inference_wasm_inference_mod.addImport("antfly_jsonschema", wasm_schema_mod);
    const info = @import("../../lib/build_info/build_support.zig").create(b, .{
        .root = b.path("lib/build_info"),
        .target = wasm_target,
        .optimize = optimize,
        .version = version,
    });
    inference_wasm_inference_mod.addImport("build_info", info.module);
    inference_wasm_inference_mod.addImport("antfly_decisions", wasm_decisions_mod);
    inference_wasm_inference_mod.addImport("antfly_extracting", wasm_extracting_mod);
    // Live diarization keeps its speaker timeline in the chunker library.
    inference_wasm_inference_mod.addImport("inference_chunker", wasm_chunker_mod);
    inference_wasm_inference_mod.addImport("antfly_runtime_abi", wasm_runtime_abi_mod);
    inference_wasm_inference_mod.addImport("build_options", inference_wasm_build_options_mod);
    inference_wasm_inference_mod.addImport("inference_audio", wasm_inference_audio_mod);
    inference_wasm_inference_mod.addImport("antfly_media", wasm_inference_audio_mod.import_table.get("antfly_media").?);
    inference_wasm_inference_mod.addImport("antfly_tile", wasm_tile_mod);
    inference_wasm_inference_mod.addImport("inference_linalg", wasm_inference_linalg_mod);
    inference_wasm_inference_mod.addImport("inference_tokenizer", wasm_inference_tokenizer_mod);
    inference_wasm_inference_mod.addImport("inference_hf_tokenizer", wasm_inference_hf_tokenizer_mod);
    inference_wasm_inference_mod.addImport("antfly_image", wasm_image_mod);
    @import("antfly_video").support.attach(b, inference_wasm_inference_mod, b.path("lib/video"), .{
        .media = wasm_inference_audio_mod.import_table.get("antfly_media").?,
        .image = wasm_image_mod,
    });
    inference_wasm_inference_mod.addImport("antfly_platform", wasm_platform_mod);
    inference_wasm_inference_mod.addImport("antfly_document_runs", wasm_document_runs_mod);
    inference_wasm_inference_mod.addImport("antfly_readers", wasm_readers_mod);
    inference_wasm_inference_mod.addImport("jinja", wasm_inference_jinja_mod);
    inference_wasm_inference_mod.addImport("ml", wasm_inference_ml_mod);
    inference_wasm_inference_mod.addImport("onnx_graph", wasm_onnx.graph);
    inference_wasm_inference_mod.addImport("onnx_data", wasm_onnx.data);

    const serverless_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly/src/serverless_runtime_wasm.zig"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
        .strip = !(b.option(bool, "serverless-debug", "Retain serverless WASM debug information") orelse false),
    });
    var host_imports = embedded_support_wasm_mod.import_table.iterator();
    while (host_imports.next()) |entry| serverless_mod.addImport(entry.key_ptr.*, entry.value_ptr.*);
    const serverless_sources = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/source_catalog.zig"),
        .target = wasm_target,
        .optimize = optimize,
        .single_threaded = true,
    });
    var source_imports = serverless_mod.import_table.iterator();
    while (source_imports.next()) |entry| serverless_sources.addImport(entry.key_ptr.*, entry.value_ptr.*);
    serverless_sources.addImport("antfly_credentials", wasm_credentials_mod);
    serverless_sources.addImport("antfly_google", wasm_google_mod);
    serverless_sources.addImport("antfly_source_root", serverless_sources);
    serverless_sources.addImport("antfly_test_source_root", serverless_mod);
    serverless_sources.addImport("antfly_server_test_sources", serverless_mod);
    serverless_mod.addImport("antfly_local_sources", serverless_sources);
    serverless_mod.addImport("antfly_source_root", serverless_sources);
    const serverless_wasm = b.addExecutable(.{ .name = "antfly-serverless", .root_module = serverless_mod });
    serverless_wasm.entry = .disabled;
    serverless_wasm.rdynamic = true;
    serverless_wasm.export_memory = true;
    serverless_wasm.stack_size = 1024 * 1024;
    serverless_wasm.max_memory = 32 * 1024 * 1024;
    const host_install = b.addInstallArtifact(serverless_wasm, .{ .dest_dir = .{ .override = .prefix }, .dest_sub_path = "antfly-serverless/host.raw.wasm" });
    b.step("serverless-wasm", "Build the R2-backed serverless WASM host").dependOn(&host_install.step);

    const antfly_wasm_mod = b.createModule(.{
        .root_source_file = b.path("pkg/antfly-embedded/src/wasm_root.zig"),
        .strip = strip,
        .target = wasm_target,
        .optimize = optimize,
    });
    antfly_wasm_mod.addImport("antfly_embedded_db", antfly_embedded_db_pkg_wasm_mod);
    antfly_wasm_mod.addImport("antfly_embedded_api", antfly_embedded_api_pkg_wasm_mod);
    antfly_wasm_mod.addImport("inference_runtime", inference_wasm_inference_mod);

    info.link(antfly_wasm_mod);
    antfly_wasm_mod.single_threaded = true;
    const antfly_wasm = b.addExecutable(.{
        .name = "antfly_wasm",
        .root_module = antfly_wasm_mod,
        // Keep the production bundle's existing conservative reservation.
        // The optional DWARF build exceeded the 24 GiB runner envelope; its
        // larger reservation makes a bounded CI invocation reject that
        // profile before spending time on a build which cannot fit.
        .max_rss = (if (strip) @as(u64, 20) else 32) * 1024 * 1024 * 1024,
    });
    antfly_wasm.entry = .disabled;
    // Embedded batch commits can have over 1 MiB of nested wasm32 frames.
    antfly_wasm.stack_size = 4 * 1024 * 1024;
    const boundary = b.step("embedded-wasm-module-boundary-check", "Resolve the browser engine and inference module boundary");
    @import("embedded_boundary.zig").afterBinding(boundary, antfly_wasm, null);
    antfly_wasm.rdynamic = true;
    antfly_wasm.export_memory = true;
    const install_antfly_wasm = b.addInstallArtifact(antfly_wasm, .{
        .dest_dir = .{ .override = .prefix },
        .dest_sub_path = "antfly-wasm/antfly.wasm",
    });
    const install_antfly_wasm_smoke_run = b.addInstallFile(
        b.path("pkg/antfly-embedded/wasm_smoke_run.mjs"),
        "antfly-wasm/run.mjs",
    );
    const install_antfly_wasm_client = b.addInstallFile(
        b.path("pkg/antfly-embedded/wasm_client.mjs"),
        "antfly-wasm/antfly_embedded_wasm_client.mjs",
    );
    const install_antfly_wasm_opfs_fs = b.addInstallFile(
        b.path("pkg/antfly-embedded/wasm_opfs_fs.mjs"),
        "antfly-wasm/antfly_embedded_opfs_fs.mjs",
    );
    const install_antfly_wasm_browser = b.addInstallFile(
        b.path("pkg/antfly-embedded/wasm_smoke_browser.mjs"),
        "antfly-wasm/browser.mjs",
    );
    const install_antfly_wasm_index = b.addInstallFile(
        b.path("pkg/antfly-embedded/wasm_smoke_index.html"),
        "antfly-wasm/index.html",
    );
    const install_antfly_wasm_readme = b.addInstallFile(
        b.path("pkg/antfly-embedded/WASM.md"),
        "antfly-wasm/README.md",
    );

    const install_antfly_wasm_webgpu_ops = b.addInstallFile(
        b.path("pkg/antfly-embedded/webgpu_ops.mjs"),
        "antfly-wasm/webgpu_ops.mjs",
    );
    const shader_names = [_][]const u8{
        "attention",            "causal_attention",     "cross_attention",
        "gqa_cached_attention", "gqa_causal_attention", "layer_norm",
        "matmul",               "matmul_transb",        "matmul_transb_q4_0",
        "matmul_transb_q4_1",   "matmul_transb_q5_0",   "matmul_transb_q5_1",
        "matmul_transb_q8_0",   "matmul_transb_q8_1",   "matmul_transb_iq4_nl",
        "matmul_transb_iq4_xs", "matmul_transb_q2_k",   "matmul_transb_q3_k",
        "matmul_transb_q4_k",   "matmul_transb_q5_k",   "matmul_transb_q6_k",
        "matmul_transb_q8_k",   "rms_norm",
    };
    var install_shader_steps: [shader_names.len]*std.Build.Step = undefined;
    for (shader_names, 0..) |name, i| {
        const install_shader = b.addInstallFile(
            b.path(b.fmt("pkg/antfly-embedded/shaders/{s}.wgsl", .{name})),
            b.fmt("antfly-wasm/shaders/{s}.wgsl", .{name}),
        );
        install_shader_steps[i] = &install_shader.step;
    }

    const atomic_fixture = b.addExecutable(.{
        .name = "platform-atomic-wasm-fixture",
        .root_module = b.createModule(.{
            .root_source_file = b.path("lib/platform/tests/atomic_wasm_fixture.zig"),
            .target = wasm_target,
            .optimize = optimize,
            .single_threaded = true,
            .imports = &.{ .{ .name = "platform_time", .module = b.createModule(.{
                .root_source_file = b.path("lib/platform/src/time.zig"),
                .target = wasm_target,
                .optimize = optimize,
            }) }, .{ .name = "platform_entropy", .module = b.createModule(.{
                .root_source_file = b.path("lib/platform/src/entropy.zig"),
                .target = wasm_target,
                .optimize = optimize,
            }) }, .{ .name = "vector", .module = b.createModule(.{
                .root_source_file = b.path("lib/vector/src/vector.zig"),
                .imports = &.{.{ .name = "antfly_tile", .module = wasm_tile_mod }},
                .target = wasm_target,
                .optimize = optimize,
            }) }, .{ .name = "platform_atomic", .module = b.createModule(.{
                .root_source_file = b.path("lib/platform/src/atomic.zig"),
                .target = wasm_target,
                .optimize = optimize,
                .single_threaded = true,
            }) } },
        }),
    });
    atomic_fixture.entry = .disabled;
    atomic_fixture.rdynamic = true;
    atomic_fixture.export_memory = true;
    const run_atomic_fixture = b.addSystemCommand(&.{"node"});
    run_atomic_fixture.addFileArg2(b.path("lib/platform/tests/atomic_wasm_test.mjs"), .{ .make_absolute = true });
    run_atomic_fixture.addFileArg2(atomic_fixture.getEmittedBin(), .{ .make_absolute = true });

    const run_antfly_wasm_smoke = b.addSystemCommand(&.{
        "node",
    });
    run_antfly_wasm_smoke.addFileArg2(b.graph.path(.install_prefix, "antfly-wasm/run.mjs"), .{ .make_absolute = true });
    run_antfly_wasm_smoke.step.dependOn(&run_atomic_fixture.step);
    return .{
        .artifact = antfly_wasm,
        .install = std.mem.concat(b.allocator, *std.Build.Step, &.{
            &.{
                @import("../../lib/product_licenses/build.zig").installApache(b, b.path(".."), "antfly-wasm", "antfly-wasm"),
                &install_antfly_wasm.step,
                &install_antfly_wasm_smoke_run.step,
                &install_antfly_wasm_client.step,
                &install_antfly_wasm_opfs_fs.step,
                &install_antfly_wasm_browser.step,
                &install_antfly_wasm_index.step,
                &install_antfly_wasm_readme.step,
                &install_antfly_wasm_webgpu_ops.step,
            },
            &install_shader_steps,
        }) catch @panic("OOM"),
        .smoke = run_antfly_wasm_smoke,
    };
}
