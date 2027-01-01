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
const record_reader = @import("antfly-json").records;
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const generating_runtime = @import("generating/mod.zig");
const constrained = @import("antfly_structured");
const constrained_runtime = @import("generating/constrained_runtime.zig");
const generated_extractor = @import("antfly_structured").extraction;
const managed_embedder = @import("inference/managed_embedder.zig");
const common_secrets = @import("common/secrets.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const readers = @import("antfly_readers");
const inference_config = @import("common/config.zig");
const reader_config = @import("antfly_reader_config");
const transcribing = @import("antfly_transcribing");
const extracting = @import("antfly_extracting");
const extraction_api = @import("antfly_extraction_openapi");
const asset_producer = @import("storage/db/enrichment/asset_producer.zig");
pub const Request = asset_producer.Request;
/// Pure route selection shared by execution and privacy disclosure. It neither
/// fetches capabilities nor resolves credentials when inspecting a policy.
pub const ProducerRouting = struct {
    execution: execution_context.ExecutionEnvironment = .{},
    generator_linked: bool = false,
    extractor_linked: bool = false,

    pub fn init(execution: execution_context.ExecutionEnvironment, provider: ?managed_embedder.AntflyProvider) ProducerRouting {
        const linked = provider orelse return .{ .execution = execution };
        return .{
            .execution = execution,
            .generator_linked = linked.generate_messages != null or linked.generate_text != null or
                linked.generate_messages_with_attachments != null or linked.generate_messages_with_context != null or
                linked.generate_text_with_context != null or linked.generate_messages_with_attachments_with_context != null,
            .extractor_linked = linked.extract != null or linked.extract_with_context != null,
        };
    }
    pub fn generatorEndpoint(self: @This(), explicit: ?[]const u8) ?[]const u8 {
        return self.execution.resolveAntflyEndpoint(explicit, self.generator_linked);
    }
    pub fn extractorEndpoint(self: @This(), explicit: ?[]const u8) ?[]const u8 {
        return self.execution.resolveAntflyEndpoint(explicit, self.extractor_linked);
    }
    pub fn externalPrivacy(self: @This(), producer: @import("privacy/contract.zig").Producer) bool {
        return self.externalConfig(producer.config, producer.type == .generator);
    }
    fn string(config: std.json.Value, key: []const u8) ?[]const u8 {
        const value = config.object.get(key) orelse return null;
        return if (value == .string) value.string else null;
    }
    fn externalConfig(self: @This(), config: std.json.Value, generator: bool) bool {
        if (config != .object) return false;
        // Generated extractors execute their generator route, independently of
        // whether a native extractor callback is installed in this process.
        if (config.object.get("generator")) |nested| if (nested == .object) return self.externalConfig(nested, true);
        const provider = string(config, "provider") orelse return false;
        if (std.mem.eql(u8, provider, "apple") or std.mem.eql(u8, provider, "mock")) return false;
        if (!std.mem.eql(u8, provider, "antfly")) return true;
        const explicit = string(config, "url") orelse string(config, "api_url");
        return (if (generator) self.generatorEndpoint(explicit) else self.extractorEndpoint(explicit)) != null;
    }
};

const inference_work = @import("antfly_inference_work");
const remote_capabilities = @import("antfly_inference_remote_capabilities");
const execution_context = @import("antfly_inference_execution_context");
const RequestContext = execution_context.RequestContext;

const provider_limits = @import("common/provider_limits.zig");
const Allocator = std.mem.Allocator;
const local_reader_batch_ceiling: usize = 64;
const test_png_data_uri = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
const test_png_2x3 = [_]u8{
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
    0x00, 0x00, 0x00, 0x0d, 'I',  'H',  'D',  'R',
    0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x03,
};
const test_png_3x3 = [_]u8{
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
    0x00, 0x00, 0x00, 0x0d, 'I',  'H',  'D',  'R',
    0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x03,
};
const max_asset_provider_timeout_ms: u64 = 300_000;
const default_asset_provider_response_bytes: usize = 64 << 20;
const invocation_response_resident_multiplier: usize = 4;
// This is an enforced allocator budget for request construction and parsing,
// not an estimate of what a particular JSON implementation happens to use.
const invocation_nonmedia_allocator_multiplier: usize = 8;
const invocation_control_bytes_per_item: usize = 4096;
const default_provider_response_envelope_bytes: usize = 1 << 20;
// A JSON string may encode one logical byte as a six-byte \u00XX escape. Use
// the task-neutral worst case until a provider publishes a tighter wire codec.
const provider_json_result_wire_multiplier: usize = 6;
// GLiNER boundary extraction's reviewed long-document contract (see
// zig/pkg/inference/models/gliner2/GLINER25.md's LengthContract) qualifies
// documents up to 182 KB / 28,275 words / 29 windows for the embedded
// extraction path. A small, fixed fraction of the embedded node's own
// host/scratch budget (tens of GiB by default; see
// standalone/inference_provider.zig's createEmbeddedInferenceNode) --
// comfortably covering that qualified bound -- so
// invocationMemoryForRequests's allocator ceiling for local extraction never
// falls below what a single qualified-length document needs, regardless of
// what the generic caller-side response-envelope arithmetic happens to
// produce for a given result-size configuration.
const extraction_qualified_document_allocator_floor_bytes: usize = 256 << 20;

pub const ResultLimits = struct {
    reader_bytes_per_item: usize = 256 << 10,
    generator_bytes_per_item: usize = 1 << 20,
    extractor_bytes_per_item: usize = 4 << 20,
    transcriber_bytes_per_item: usize = 4 << 20,
    copy_bytes_per_item: usize = 16 << 20,
    document_extraction_bytes_per_item: usize = 16 << 20,

    fn forProducer(self: ResultLimits, producer_type: asset_producer.ProducerType) usize {
        return switch (producer_type) {
            .reader => self.reader_bytes_per_item,
            .generator, .decision => self.generator_bytes_per_item,
            .extractor => self.extractor_bytes_per_item,
            .transcriber => self.transcriber_bytes_per_item,
            .copy, .vector_labels, .media_output => self.copy_bytes_per_item,
            .document_extraction => self.document_extraction_bytes_per_item,
        };
    }
};
fn mergeReaderExecution(report: *inference_work.ExecutionReport, chunk: readers.BatchExecution) !void {
    report.requested_items = std.math.add(usize, report.requested_items, chunk.requested_items) catch
        return error.InvalidReadExecutionReport;
    report.native_batches = std.math.add(usize, report.native_batches, chunk.native_batches) catch
        return error.InvalidReadExecutionReport;
    report.native_items = std.math.add(usize, report.native_items, chunk.native_items) catch
        return error.InvalidReadExecutionReport;
    report.serial_items = std.math.add(usize, report.serial_items, chunk.serial_items) catch
        return error.InvalidReadExecutionReport;
    report.fallback_items = std.math.add(usize, report.fallback_items, chunk.fallback_items) catch
        return error.InvalidReadExecutionReport;
    if (chunk.fallback_items > 0)
        report.fallback_reason = chunk.fallback_reason orelse "reader_fallback";
}

test "reader split windows share the original response budget" {
    const FakeReader = struct {
        var tail_attempts: usize = 0;

        fn read(_: *Runtime, alloc: Allocator, _: readers.Config, request: readers.Request) !readers.BatchResult {
            if (request.images.len > 1) return error.ReaderRequestTooLarge;
            const expected: usize = if (std.mem.eql(u8, request.images[0], "first")) 10 else 4;
            try std.testing.expectEqual(@as(?usize, expected), request.max_response_bytes);
            if (expected == 4) {
                tail_attempts += 1;
                if (tail_attempts == 1) return error.InferenceCapabilitiesStale;
            }
            const items = try alloc.alloc(readers.Result, 1);
            errdefer alloc.free(items);
            items[0] = .{ .text = try alloc.dupe(u8, "text") };
            return .{ .items = items, .execution = .{ .requested_items = 1, .serial_items = 1 }, .response_body_bytes = 6 };
        }
    };
    const alloc = std.testing.allocator;
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    FakeReader.tail_attempts = 0;
    try std.testing.expectError(error.ResponseTooLarge, runtime.readImageWindows(alloc, .{ .provider = .antfly, .url = "https://reader.example" }, readers.Request{
        .images = &.{ "first", "second" },
        .max_response_bytes = 10,
    }, FakeReader.read));
    try std.testing.expectEqual(@as(usize, 2), FakeReader.tail_attempts);
}

test "reader split windows share rounded geometry envelopes" {
    const geometry: remote_capabilities.DiscoveryMediaGeometry = .{
        .batch = .{ .encoded = 1031, .framed = 1000, .pixels = 251 },
        .first = .{ .encoded = 1000, .framed = 980, .pixels = 240 },
    };
    const rounded = geometry.roundedUp();
    try std.testing.expectEqual(@as(usize, 1152), rounded.batch.encoded);
    try std.testing.expectEqual(@as(usize, 1024), rounded.batch.framed);
    try std.testing.expectEqual(@as(u64, 256), rounded.batch.pixels);
    try std.testing.expect(rounded.first.encoded <= rounded.batch.encoded);
    try std.testing.expectEqual(rounded, rounded.roundedUp());
}

test "reader split windows share lower bound checks for mixed media" {
    const lease: remote_capabilities.CapabilityLease = .{ .capabilities = .{
        .task = .read,
        .input_modalities = .{ .image = true },
        .input_granularity = .page,
        .output = .read_result,
        .batch = .{ .max_decoded_pixels = 100 },
    } };
    const inline_lower_bound: remote_capabilities.DiscoveryMediaGeometry = .{
        .batch = .{ .pixels = 140 },
        .first = .{ .pixels = 140 },
    };
    try std.testing.expectError(error.InferenceDiscoveryTooManyItems, Runtime.validateReaderPlacementGeometry(lease, inline_lower_bound, 2, false));
}

test "reader split windows share bounded inline placement decoding" {
    const png_uri = test_png_data_uri ++ "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" ++ "invalid-tail!";
    var complete = true;
    var mime: Runtime.ReaderMimeShape = .{};
    const geom = try Runtime.readerMediaGeometry(readers.Request{ .images = &.{png_uri} }, &complete, &mime);
    try std.testing.expect(complete);
    try std.testing.expectEqual(@as(u64, 6), geom.batch.pixels);
    try std.testing.expectEqual(@as(usize, png_uri.len), geom.batch.encoded);
    try std.testing.expectEqual(@as(u8, 1), mime.batch);
}
test "reader split windows share WebP canvas geometry from an incomplete RIFF" {
    const header = "RIFF\x00\x00\x02\x00WEBPVP8X\x0a\x00\x00\x00\x00\x00\x00\x00\x0f\x00\x00\x1f\x00\x00";
    const uri_prefix = "data:image/webp;base64,";
    var uri: [uri_prefix.len + std.base64.standard.Encoder.calcSize(header.len)]u8 = undefined;
    @memcpy(uri[0..uri_prefix.len], uri_prefix);
    _ = std.base64.standard.Encoder.encode(uri[uri_prefix.len..], header);
    var complete = true;
    var mime: Runtime.ReaderMimeShape = .{};
    const geometry = try Runtime.readerMediaGeometry(readers.Request{ .images = &.{&uri} }, &complete, &mime);
    try std.testing.expect(complete);
    try std.testing.expectEqual(@as(u64, 16 * 32), geometry.batch.pixels);
    try std.testing.expectEqual(@as(u8, 16), mime.batch);
}

test "reader split windows share conservative discovery for TIFF in mixed image requests" {
    var complete = true;
    var mime: Runtime.ReaderMimeShape = .{};
    _ = try Runtime.readerMediaGeometry(readers.Request{ .images = &.{ test_png_data_uri, "data:image/tiff;base64,SUkqAA==" } }, &complete, &mime);
    try std.testing.expect(!mime.known);
    try std.testing.expect(!complete);
}

test "reader split windows share the proxy JPEG metadata scan boundary" {
    const frame = "\xff\xc0\x00\x08\x08\x00\x0d\x00\x0b\x01";
    try std.testing.expect(Runtime.readerGeometryVerifiable("\xff\xd8" ++ frame));
    const alloc = std.testing.allocator;
    const jpeg = try alloc.alloc(u8, (64 << 10) + frame.len + 2);
    defer alloc.free(jpeg);
    @memset(jpeg, 0);
    @memcpy(jpeg[0..6], "\xff\xd8\xff\xe1\xff\xfe");
    @memcpy(jpeg[(64 << 10) + 2 ..], frame);
    try std.testing.expect(!Runtime.readerGeometryVerifiable(jpeg));
}

test "reader execution report preserves mixed native and fallback completion" {
    var report = inference_work.ExecutionReport{};
    try mergeReaderExecution(&report, .{
        .requested_items = 2,
        .native_batches = 1,
        .native_items = 1,
        .serial_items = 1,
        .fallback_items = 1,
        .fallback_reason = "native_batch_failed",
    });
    try mergeReaderExecution(&report, .{
        .requested_items = 2,
        .native_batches = 1,
        .native_items = 1,
        .serial_items = 1,
    });
    try report.validate();
    try std.testing.expectEqual(@as(usize, 4), report.requested_items);
    try std.testing.expectEqual(@as(usize, 2), report.native_items);
    try std.testing.expectEqual(@as(usize, 2), report.serial_items);
    try std.testing.expectEqual(@as(usize, 1), report.fallback_items);
    try std.testing.expectEqual(@as(usize, 2), report.native_batches);
    try std.testing.expectEqualStrings("native_batch_failed", report.fallback_reason.?);
}

test "asset producer runtime apple OCR uses local media without embedded inference" {
    if (!readers.apple.enabled) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{});
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const media = [_]asset_producer.EncodedMedia{.{ .bytes = readers.apple.testing.fixture_png, .mime_type = "image/png" }};
    const request = asset_producer.Request{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"apple\"}",
        .source_text = "",
        .media = &media,
        .content_type = "text/plain",
        .inline_media_trusted = true,
        .item_id = "page-1",
        .source_fingerprint = "doc-1",
        .page_number = 1,
    };
    var producer = runtime.producer();
    const caps = (try producer.capabilitiesForRequests(alloc, &.{request})).?;
    try std.testing.expect(caps.borrowed_rasters);
    try std.testing.expectEqual(inference_work.BatchMode.serial_compatibility, caps.batch.mode);
    const plan = try producer.invocationMemoryForRequests(alloc, &.{request});
    try std.testing.expectEqual(inference_work.AttachmentTransport.borrowed_binary, plan.attachment_transport);
    try std.testing.expect(plan.fixed_bytes >= readers.apple.native_workspace_reservation_bytes);
    // The server's host-budget tests qualify the 1 GiB document slice on a
    // 36 GiB host. Local sources consume that envelope without owning policy.
    try std.testing.expect(plan.fixed_bytes < 1024 * 1024 * 1024);
    try std.testing.expect(!try runtime.requestForegroundBounded(alloc, request));
    const output = try producer.produce(alloc, request);
    defer alloc.free(output);
    try std.testing.expectEqualStrings("Antfly local OCR\nInvoice 12345\nTotal USD 42.00", output);

    const decoded = try @import("antfly_image").png.decodeRgba(alloc, media[0].bytes);
    defer alloc.free(decoded.rgba);
    var raster_request = request;
    raster_request.media = &.{};
    const raster = readers.RasterImage{
        .bytes = decoded.rgba,
        .width = decoded.width,
        .height = decoded.height,
        .stride_bytes = @as(usize, decoded.width) * 4,
        .item_id = request.item_id,
        .source_fingerprint = request.source_fingerprint,
        .page_number = request.page_number,
    };
    try std.testing.expect(try producer.borrowedRasterBatchAvailable(alloc, &.{raster_request}));
    var batch = try producer.produceBorrowedRasterBatchReported(alloc, &.{raster_request}, &.{raster});
    defer batch.deinit(alloc);
    try std.testing.expectEqualStrings(output, batch.items[0].result.value);
    try std.testing.expectEqualStrings("page-1", batch.items[0].identity.item_id);
    try std.testing.expectEqual(@as(usize, 1), batch.execution.serial_items);
}

test "Apple transcription admission uses the effective download ceiling" {
    if (!transcribing.apple_native.enabled) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    var producer = runtime.producer();
    var request = asset_producer.Request{
        .producer_type = .transcriber,
        .config_json = "{\"provider\":\"apple\"}",
        .source_text = "https://example.com/recording.wav",
        .content_type = "text/plain",
    };
    const baseline = try producer.invocationMemoryForRequests(alloc, &.{request});
    try std.testing.expect(baseline.fixed_bytes >= transcribing.apple_native.workspace_bytes + transcribing.default_max_download_bytes);
    // Pad with JSON whitespace so config-buffer overhead is identical.
    request.config_json = "{\"provider\":\"apple\",\"max_download_bytes\":0}        ";
    const zero = try producer.invocationMemoryForRequests(alloc, &.{request});
    request.config_json = "{\"provider\":\"apple\",\"max_download_bytes\":134217728}";
    const explicit = try producer.invocationMemoryForRequests(alloc, &.{request});
    try std.testing.expectEqual(zero.fixed_bytes, explicit.fixed_bytes);
    try std.testing.expectEqual(zero.allocator_limit_bytes, explicit.allocator_limit_bytes);
}

test "asset producer runtime derives coherent logical and wire result ceilings" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{
        .keep_alive = false,
        .max_response_size = 64,
    });
    defer client.deinit();
    var limits = ResultLimits{};
    limits.generator_bytes_per_item = 10;
    var runtime = Runtime.initWithOptions(alloc, &client, .{
        .max_provider_response_bytes = 64,
        .provider_response_envelope_bytes = 8,
        .result_limits = limits,
    });
    defer runtime.deinit();

    const request = asset_producer.Request{
        .producer_type = .generator,
        .config_json = "{\"provider\":\"openai\",\"model\":\"vision\",\"url\":\"https://example.test/v1\"}",
        .source_text = "prompt",
    };
    const plan = try runtime.producer().invocationMemoryForRequests(alloc, &.{request});
    try std.testing.expectEqual(@as(usize, 9), plan.max_result_bytes);
    try std.testing.expectEqual(@as(usize, 64), runtime.responseLimitForTask(.generator, 1));
    var different_task = request;
    different_task.producer_type = .copy;
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        runtime.producer().invocationMemoryForRequests(alloc, &.{ request, different_task }),
    );
}

test "asset producer runtime applies result ceilings to non-model producers" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var limits = ResultLimits{};
    limits.copy_bytes_per_item = 4;
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .result_limits = limits });
    defer runtime.deinit();

    try std.testing.expectError(
        error.InferenceResultTooLarge,
        runtime.producer().produce(alloc, .{
            .producer_type = .copy,
            .config_json = "",
            .source_text = "12345",
        }),
    );
}

fn localInvocationAllocatorOwner(
    provider: managed_embedder.AntflyProvider,
) !inference_work.InvocationAllocatorOwner {
    if (!provider.owns_invocation_admission)
        return error.InferenceInvocationMemoryUnavailable;
    return .executor;
}

test "asset producer runtime local invocation ownership fails closed without executor admission" {
    var context: u8 = 0;
    var provider = managed_embedder.AntflyProvider{
        .ptr = &context,
        .embed_dense_texts = undefined,
        .embed_sparse_texts = undefined,
    };
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        localInvocationAllocatorOwner(provider),
    );
    provider.owns_invocation_admission = true;
    try std.testing.expectEqual(
        inference_work.InvocationAllocatorOwner.executor,
        try localInvocationAllocatorOwner(provider),
    );
}

// Regression test for the "a single 182 KB document is rejected on a fixed
// constant" defect: the generic nonmedia-bytes/response-envelope arithmetic
// in invocationMemoryForRequests has no notion of GLiNER boundary
// extraction's qualified long-document bound (GLINER25.md's LengthContract,
// 182 KB / 28,275 words / 29 windows). For the local/embedded extraction
// path the allocator ceiling must be floored at
// extraction_qualified_document_allocator_floor_bytes so a document at that
// qualified bound is comfortably admitted.
test "asset producer runtime floors the local extractor allocator ceiling at the qualified document bound" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();

    const Local = struct {
        pub fn extract(_: *anyopaque, _: Allocator, _: []const u8, _: extracting.Request) !extracting.Response {
            return error.TestUnexpectedResult;
        }
        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }
    };
    var context: u8 = 0;
    const provider = managed_embedder.AntflyProvider{
        .ptr = &context,
        .owns_invocation_admission = true,
        .embed_dense_texts = Local.embedDense,
        .embed_sparse_texts = Local.embedSparse,
        .extract = Local.extract,
    };
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = provider });
    defer runtime.deinit();

    // A document at the qualified long-document bound (182 KB), plus a
    // modest schema, as the sole item in the invocation.
    const document = try alloc.alloc(u8, 182 * 1024);
    defer alloc.free(document);
    @memset(document, 'a');
    const request = asset_producer.Request{
        .producer_type = .extractor,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"gliner-boundary\",\"schema\":{\"entities\":[\"person\"]}}",
        .source_text = document,
        .content_type = "application/json",
    };

    const plan = try runtime.producer().invocationMemoryForRequests(alloc, &.{request});
    try std.testing.expectEqual(inference_work.InvocationAllocatorOwner.executor, plan.allocator_owner);
    try std.testing.expect(plan.allocator_limit_bytes >= extraction_qualified_document_allocator_floor_bytes);
    // The floor must never shrink the ceiling below what the generic
    // arithmetic would have produced for a larger, well-provisioned response
    // budget, and the invariant fixed_bytes >= allocator_limit_bytes >=
    // max_result_bytes must still hold after flooring.
    try plan.validate();
}

// Regression for the dogfood ingest's six terminal failures: planning a tiny
// section (150-560 bytes) with the ordinary GLiNER extractor config parses
// that config into a JSON value tree whose allocations exceed a budget scaled
// only from the request's own bytes. Resolution must reach the provider (which
// here fails with a sentinel) rather than failing closed with
// InferenceInvocationMemoryExceeded before the invocation.
test "asset producer runtime resolves a plan for a tiny local extractor request" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();

    const Local = struct {
        pub fn extract(_: *anyopaque, _: Allocator, _: []const u8, _: extracting.Request) !extracting.Response {
            return error.TestUnexpectedResult;
        }
        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }
    };
    var context: u8 = 0;
    const provider = managed_embedder.AntflyProvider{
        .ptr = &context,
        .owns_invocation_admission = true,
        .embed_dense_texts = Local.embedDense,
        .embed_sparse_texts = Local.embedSparse,
        .extract = Local.extract,
    };
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = provider });
    defer runtime.deinit();

    const request = asset_producer.Request{
        .producer_type = .extractor,
        .config_json =
        \\{"model":"fastino/gliner2.5-base-v1","options":{"include_confidence":true,"include_spans":true,"long_document":{"mode":"window"}},"provider":"antfly","schema":{"entities":["component","subsystem","file","test","invariant","decision","person","model","backend","format","protocol"],"relations":[{"type":"depends_on"},{"type":"owns"},{"type":"implements"},{"type":"supersedes"},{"type":"tested_by"},{"type":"documented_in"}]}}
        ,
        .source_text = "This document tracks reader and OCR parity between the Zig server in this repo and the reference.",
        .content_type = "application/json",
    };
    try std.testing.expectError(error.TestUnexpectedResult, runtime.producer().produce(alloc, request));
}

/// Two in-flight local transcriptions keep the model busy while the other
/// recording is decoded and windowed; more only adds memory pressure.
pub const default_local_transcriber_width: usize = 2;

// Invocation-local only: shared Runtime handles never mutate identity state.
// Mixed revisions (including a retry after a route change) are not reusable.
const ModelExecutionIdentity = struct {
    revision: ?[32]u8 = null,
    invalid: bool = false,
    selector: bool = false,
    observed: ?[32]u8 = null,
    expected: ?[32]u8 = null,

    fn recordSelector(self: *@This(), observed: ?[32]u8) !void {
        if (self.expected != null) return error.ModelExecutionIdentityUnavailable;
        if (self.revision != null or (self.selector and !std.meta.eql(self.observed, observed))) self.invalid = true;
        self.selector = true;
        self.observed = observed;
    }
    fn finish(self: @This(), batch: *asset_producer.ProducedBatch, requests: []const asset_producer.Request) void {
        if (requests.len != 1 or (requests[0].producer_type != .reader and requests[0].producer_type != .generator)) return;
        batch.executed_model_revision = self.result();
        batch.executed_selector = self.selector and !self.invalid;
        batch.observed_model_revision = if (batch.executed_selector) self.observed else null;
    }
    fn record(self: *@This(), revision: ?[32]u8) !void {
        if (self.selector) self.invalid = true;
        if (self.expected) |expected| {
            const actual = revision orelse return error.ModelExecutionIdentityUnavailable;
            if (!std.mem.eql(u8, &expected, &actual)) return error.ModelExecutionRevisionChanged;
        }
        const value = revision orelse {
            self.invalid = true;
            return;
        };
        if (self.revision) |prior| {
            if (!std.mem.eql(u8, &prior, &value)) self.invalid = true;
        } else self.revision = value;
    }
    fn result(self: @This()) ?[32]u8 {
        return if (self.invalid) null else self.revision;
    }
};

const immutableAntflyModel = asset_producer.immutableAntflyModel;

pub const Runtime = struct {
    alloc: Allocator,
    http: *httpx.Client,
    capability_cache: remote_capabilities.Cache,
    // Borrowed-client runtimes also retain OAuth caches outside invocation buffers.
    google_credentials: transcribing.CredentialManager,
    borrowed_google_credentials: ?*transcribing.CredentialManager = null,
    execution: execution_context.Context = .{},
    request_progress: ?execution_context.ProgressSink = null,
    retry_after_ms: ?*?u64 = null,
    model_execution_identity: ?*ModelExecutionIdentity = null,
    owned_provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    owned_default_endpoint: ?[]u8 = null,
    owned_source_table: ?[]u8 = null,
    limits: *provider_limits.Registry = &provider_limits.process_registry,
    provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    inference_connections: ?*const inference_config.Config.ConnectionsConfig = null,
    attribution_principal: ?[]const u8 = null,
    attribution_metadata_json: []const u8 = "",
    enable_index_attribution: bool = false,
    document_checkpoints: ?readers.document_rpc.Factory = null,
    antfly_provider: ?managed_embedder.AntflyProvider = null,
    inference_api_url: ?[]const u8 = null,
    owns_inference_api_url: bool = false,
    /// Unresolved node credential (normally `${secret:...}`) paired with
    /// `inference_api_url`. Antfly-provider producers inherit it only when a
    /// request resolves to that default endpoint and the producer names no
    /// credential of its own; it resolves through `secret_store` per request
    /// and is never written into a durable producer config.
    inference_api_key: ?[]const u8 = null,
    owned_inference_api_key: ?[]u8 = null,
    secret_store: ?*common_secrets.FileStore = null,
    max_provider_response_bytes: usize = default_asset_provider_response_bytes,
    provider_response_envelope_bytes: usize = default_provider_response_envelope_bytes,
    result_limits: ResultLimits = .{},
    /// Recordings transcribed concurrently on the in-process (antfly) route.
    /// Model runs serialise on the session's execution gate, so the width
    /// only overlaps audio decoding, feature extraction and token decoding
    /// of one recording with the model time of another.
    local_transcriber_width: usize = default_local_transcriber_width,

    pub const Options = struct {
        limits: *provider_limits.Registry = &provider_limits.process_registry,
        provider_runtime: ?*managed_embedder.ProviderRuntime = null,
        inference_connections: ?*const inference_config.Config.ConnectionsConfig = null,
        attribution_principal: ?[]const u8 = null,
        attribution_metadata_json: []const u8 = "",
        enable_index_attribution: bool = false,
        antfly_provider: ?managed_embedder.AntflyProvider = null,
        /// Process-isolated Antfly inference endpoint. When no local provider
        /// is installed, Antfly asset configs without their own URL inherit
        /// this endpoint instead of falling back to an unrelated localhost
        /// default.
        inference_api_url: ?[]const u8 = null,
        /// Unresolved credential for `inference_api_url`; see `Runtime.inference_api_key`.
        inference_api_key: ?[]const u8 = null,
        secret_store: ?*common_secrets.FileStore = null,
        max_provider_response_bytes: usize = default_asset_provider_response_bytes,
        provider_response_envelope_bytes: usize = default_provider_response_envelope_bytes,
        result_limits: ResultLimits = .{},
        remote_capability_cache: ?*remote_capabilities.Cache = null,
        source_table: []const u8 = "",
    };

    pub fn init(alloc: Allocator, http: *httpx.Client) Runtime {
        return initWithOptions(alloc, http, .{});
    }

    pub fn initWithOptions(alloc: Allocator, http: *httpx.Client, options: Options) Runtime {
        return .{
            .alloc = alloc,
            .http = http,
            .capability_cache = remote_capabilities.Cache.init(alloc, http.io),
            .google_credentials = transcribing.CredentialManager.init(alloc, http.io),
            .execution = .{
                .default_endpoint = options.inference_api_url,
                .equivalent_route = if (http.config.request_origin == null) http.config.equivalent_route else null,
                .capability_cache = options.remote_capability_cache,
                .http_client = http,
                .io = http.io,
                .routing = .{ .source_table = options.source_table },
            },
            .limits = if (options.provider_runtime) |shared| shared.limits else options.limits,
            .provider_runtime = options.provider_runtime,
            .inference_connections = options.inference_connections,
            .attribution_principal = options.attribution_principal,
            .attribution_metadata_json = options.attribution_metadata_json,
            .enable_index_attribution = options.enable_index_attribution,
            .antfly_provider = options.antfly_provider,
            .inference_api_url = options.inference_api_url,
            .inference_api_key = options.inference_api_key,
            .secret_store = options.secret_store,
            .max_provider_response_bytes = options.max_provider_response_bytes,
            .provider_response_envelope_bytes = options.provider_response_envelope_bytes,
            .result_limits = options.result_limits,
        };
    }

    pub fn createOwned(alloc: Allocator, io: std.Io, options: Options) !*Runtime {
        const runtime = try alloc.create(Runtime);
        errdefer alloc.destroy(runtime);

        // Standalone producers own one stable provider runtime; server callers
        // borrow the service runtime. Both share clients and credential caches
        // across every batch and dependency instead of constructing row pools.
        var effective = options;
        const owned_provider = if (options.provider_runtime == null) owned: {
            const provider = try alloc.create(managed_embedder.ProviderRuntime);
            provider.* = managed_embedder.ProviderRuntime.init(alloc, io);
            provider.limits = options.limits;
            effective.provider_runtime = provider;
            break :owned provider;
        } else null;
        errdefer if (owned_provider) |provider| {
            provider.deinit();
            alloc.destroy(provider);
        };
        const client = try effective.provider_runtime.?.assetHttpClient();

        const owned_default_endpoint = if (options.inference_api_url) |endpoint|
            try normalizeAntflyInferenceBaseUrl(alloc, endpoint)
        else
            null;
        errdefer if (owned_default_endpoint) |endpoint| alloc.free(endpoint);
        const owned_source_table = if (options.source_table.len > 0)
            try alloc.dupe(u8, options.source_table)
        else
            null;
        errdefer if (owned_source_table) |source_table| alloc.free(source_table);
        const owned_inference_api_key = if (options.inference_api_key) |key|
            try alloc.dupe(u8, key)
        else
            null;
        errdefer if (owned_inference_api_key) |key| alloc.free(key);

        runtime.* = Runtime.initWithOptions(alloc, client, effective);
        runtime.owned_provider_runtime = owned_provider;
        runtime.owned_default_endpoint = owned_default_endpoint;
        runtime.owned_source_table = owned_source_table;
        runtime.execution.default_endpoint = owned_default_endpoint;
        runtime.execution.routing.source_table = owned_source_table orelse "";
        runtime.inference_api_url = owned_default_endpoint;
        runtime.owned_inference_api_key = owned_inference_api_key;
        runtime.inference_api_key = owned_inference_api_key;
        return runtime;
    }

    pub fn deinit(self: *Runtime) void {
        self.capability_cache.deinit();
        self.google_credentials.deinit();
        if (self.owned_default_endpoint) |endpoint| self.alloc.free(endpoint);
        if (self.owned_source_table) |source_table| self.alloc.free(source_table);
        if (self.owned_inference_api_key) |key| self.alloc.free(key);
        self.owned_inference_api_key = null;
        self.inference_api_key = null;
        if (self.owns_inference_api_url) {
            if (self.inference_api_url) |owned| self.alloc.free(owned);
            self.inference_api_url = null;
            self.owns_inference_api_url = false;
        }
        if (self.owned_provider_runtime) |provider| {
            provider.deinit();
            self.alloc.destroy(provider);
            self.owned_provider_runtime = null;
            self.provider_runtime = null;
        }
        self.* = undefined;
    }

    fn googleCredentialManager(self: *Runtime) *transcribing.CredentialManager {
        return self.borrowed_google_credentials orelse
            (if (self.provider_runtime) |provider| &provider.google_credentials else &self.google_credentials);
    }

    fn capabilityCache(self: *Runtime) *remote_capabilities.Cache {
        return self.execution.capability_cache orelse &self.capability_cache;
    }

    fn requestContext(self: *const Runtime) RequestContext {
        return .{
            .io = self.execution.io orelse self.http.io,
            .deadline_ns = self.execution.deadline_ns,
            .cancellation = if (self.execution.cancellation.ptr != null)
                self.execution.cancellation
            else
                null,
            .progress = self.request_progress,
        };
    }

    // An alias may change between planning and execution. Local workers can
    // reuse an alias only through a context-aware, receipt-checking bridge.
    fn localReadContext(self: *Runtime, local: managed_embedder.AntflyProvider, model: ?[]const u8, caps: ?inference_work.InferenceCapabilities, controlled: bool) !RequestContext {
        var context = self.requestContext();
        if (self.model_execution_identity) |identity| {
            const guarded = controlled and local.checks_reader_publication;
            const revision = if (caps) |c| c.model_revision else null;
            if (revision != null and (guarded or immutableAntflyModel(model))) {
                try identity.record(revision);
                if (guarded) context.expected_reader_publication = revision;
            } else {
                try identity.recordSelector(if (caps) |c| c.observed_model_revision orelse revision else null);
            }
        }
        return context;
    }

    fn linkedModelCapabilities(
        self: *const Runtime,
        alloc: Allocator,
        provider: managed_embedder.AntflyProvider,
        model: []const u8,
        task: inference_work.Task,
    ) !?inference_work.InferenceCapabilities {
        if (provider.model_capabilities_with_context) |resolve|
            return try managed_embedder.AntflyProviderBoundary.call(
                "model_capabilities_with_context",
                provider.boundary_dispatch,
                resolve,
                .{ provider.ptr, alloc, model, task, self.requestContext() },
            );
        const resolve = provider.model_capabilities orelse return null;
        return try managed_embedder.AntflyProviderBoundary.call(
            "model_capabilities",
            provider.boundary_dispatch,
            resolve,
            .{ provider.ptr, alloc, model, task },
        );
    }

    fn linkedReaderAvailable(self: *const Runtime) bool {
        const provider = self.antfly_provider orelse return false;
        return provider.read_images != null or provider.read_encoded_images != null or
            provider.read_encoded_images_reported != null or provider.read_images_with_context != null or
            provider.read_encoded_images_with_context != null or
            provider.read_encoded_images_reported_with_context != null or
            provider.read_raster_images_reported != null or
            provider.read_raster_images_reported_with_context != null;
    }

    fn linkedGeneratorAvailable(self: *const Runtime) bool {
        return ProducerRouting.init(self.execution, self.antfly_provider).generator_linked;
    }

    fn linkedExtractorAvailable(self: *const Runtime) bool {
        return ProducerRouting.init(self.execution, self.antfly_provider).extractor_linked;
    }

    fn linkedTranscriberAvailable(self: *const Runtime) bool {
        const provider = self.antfly_provider orelse return false;
        return provider.transcribe_audio != null or provider.transcribe_audio_with_context != null;
    }

    /// The node default credential travels only with the node default
    /// endpoint: a producer whose effective URL is any other endpoint never
    /// receives it.
    fn defaultInferenceCredentialReference(self: *const Runtime, routed_url: ?[]const u8) ?[]const u8 {
        const routed = routed_url orelse return null;
        if (!execution_context.isDefaultEndpoint(routed, self.inference_api_url)) return null;
        return self.inference_api_key;
    }

    /// Resolve the default credential for one request. Caller owns the token.
    fn resolveDefaultInferenceCredential(self: *const Runtime, alloc: Allocator, routed_url: ?[]const u8) !?[]u8 {
        const reference = self.defaultInferenceCredentialReference(routed_url) orelse return null;
        var secret = (try common_secrets.SecretValue.initConfig(alloc, reference)) orelse return null;
        defer secret.deinit(alloc);
        return try secret.resolveOwned(alloc, self.secret_store);
    }

    fn routedReaderConfig(self: *const Runtime, cfg: readers.Config) readers.Config {
        if (cfg.provider != .antfly or (if (cfg.model) |model| std.mem.startsWith(u8, model, "connections/") else false)) return cfg;
        var routed = cfg;
        routed.url = self.execution.resolveAntflyEndpoint(cfg.resolvedUrl(), self.linkedReaderAvailable());
        routed.api_url = null;
        return routed;
    }

    fn routedTranscriberConfig(self: *const Runtime, cfg: transcribing.Config) transcribing.Config {
        if (cfg.provider != .antfly or (if (cfg.model) |model| std.mem.startsWith(u8, model, "connections/") else false)) return cfg;
        var routed = cfg;
        routed.url = self.execution.resolveAntflyEndpoint(cfg.resolvedUrl(), self.linkedTranscriberAvailable());
        routed.api_url = null;
        return routed;
    }

    fn routeGeneratorConfig(self: *const Runtime, alloc: Allocator, cfg: *generating_runtime.GeneratorConfig) !void {
        if (cfg.provider != .antfly) return;
        const endpoint = ProducerRouting.init(self.execution, self.antfly_provider).generatorEndpoint(cfg.url) orelse return;
        if (!std.mem.eql(u8, cfg.url, endpoint)) {
            const owned = try alloc.dupe(u8, endpoint);
            if (cfg.url.len != 0) alloc.free(cfg.url);
            cfg.url = owned;
        }
        // Inherited or named explicitly, the effective URL decides: only the
        // default endpoint gets the default credential. The generation backend
        // resolves this reference through the secret store per request; the
        // routed config is request-scoped.
        if (cfg.api_key == null) if (self.defaultInferenceCredentialReference(cfg.url)) |reference| {
            cfg.api_key = try alloc.dupe(u8, reference);
        };
    }

    const ExtractorConnectionContext = struct {
        arena: Allocator,
        connection: ?ResolvedInferenceConnection = null,
    };

    const ExtractorTransport = struct {
        http: *httpx.Client,
        cache: *remote_capabilities.Cache,
    };

    const ScopedExtractorTransport = struct {
        client: ?httpx.Client,
        cache: remote_capabilities.Cache,

        fn init(runtime: *Runtime, arena: Allocator, connection: ?ResolvedInferenceConnection, url: []const u8) !ScopedExtractorTransport {
            return .{
                .client = try runtime.inferenceConnectionHttp(arena, connection, url, .extract),
                .cache = remote_capabilities.Cache.init(std.heap.smp_allocator, runtime.http.io),
            };
        }

        fn deinit(self: *ScopedExtractorTransport) void {
            self.cache.deinit();
            if (self.client) |*http| http.deinit();
        }

        fn view(self: *ScopedExtractorTransport, runtime: *Runtime) ExtractorTransport {
            return if (self.client) |*http|
                .{ .http = http, .cache = &self.cache }
            else
                .{ .http = runtime.http, .cache = runtime.capabilityCache() };
        }
    };

    fn parseExtractorConfig(self: *const Runtime, alloc: Allocator, raw: []const u8, context: ?*ExtractorConnectionContext, route_legacy: bool) !extracting.Config {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        var value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, raw, .{});
        if (value != .object) return error.InvalidExtractionConfig;
        const requested_model = value.object.get("model") orelse .null;
        const reference = if (requested_model == .string)
            try inference_config.InferenceModelReference.parse(requested_model.string)
        else
            null;
        if (reference) |ref| {
            const connections = self.inference_connections orelse return error.ConnectionNotFound;
            const connection = try inference_config.resolveInferenceConnection(connections, ref.connection, "models.extract");
            const provider = value.object.get("provider") orelse return error.InvalidExtractionConfig;
            if (provider != .string or !std.mem.eql(u8, provider.string, connection.provider)) return error.ModelTaskMismatch;
            const kind = std.meta.stringToEnum(extracting.Provider, connection.provider) orelse return error.UnsupportedInferenceFeature;
            if (kind != .antfly and kind != .cloudflare and kind != .pioneer) return error.UnsupportedInferenceFeature;
            for ([_][]const u8{ "url", "api_url", "api_key", "bearer_token", "account_id", "gateway_id" }) |field| {
                if (value.object.contains(field)) return error.InvalidExtractionConfig;
            }
            const url = connection.url orelse switch (kind) {
                .cloudflare => try extracting.cloudflare.endpoint(scratch, connection.account_id orelse return error.InvalidExtractionConfig, ref.model),
                .pioneer => extracting.pioneer.default_url,
                .antfly => return error.ConnectionURLMissing,
                else => unreachable,
            };
            try value.object.put(scratch, "model", .{ .string = ref.model });
            try value.object.put(scratch, "url", .{ .string = url });
            if (connection.account_id) |account| try value.object.put(scratch, "account_id", .{ .string = account });
            if (connection.gateway_id) |gateway| try value.object.put(scratch, "gateway_id", .{ .string = gateway });
            var cfg = try extracting.parseConfigFromValue(alloc, value);
            errdefer cfg.deinit(alloc);
            if (context) |out| {
                if (connection.api_key) |credential| {
                    cfg.api_key = try common_secrets.resolveReferenceOwned(alloc, self.secret_store, credential);
                } else switch (kind) {
                    .cloudflare => return error.CloudflareCredentialMissing,
                    .pioneer => return error.PioneerCredentialMissing,
                    else => {},
                }
                out.connection = .{
                    .reference = .{ .connection = try out.arena.dupe(u8, ref.connection), .model = cfg.model },
                    .config = connection,
                };
            }
            return cfg;
        }
        var cfg = try extracting.parseConfigFromValue(alloc, value);
        errdefer cfg.deinit(alloc);
        if (route_legacy) try self.routeExtractorConfig(alloc, &cfg);
        return cfg;
    }

    fn routeExtractorConfig(self: *const Runtime, alloc: Allocator, cfg: *extracting.Config) !void {
        if (cfg.provider == .cloudflare or cfg.provider == .pioneer) {
            const env_name = if (cfg.provider == .cloudflare) "CLOUDFLARE_API_TOKEN" else extracting.pioneer.credential_env;
            var secret = try common_secrets.SecretValue.initConfigOrEnv(alloc, cfg.bearer_token orelse cfg.api_key, env_name);
            defer secret.deinit(alloc);
            const token = (try secret.resolveOwned(alloc, self.secret_store)) orelse return if (cfg.provider == .cloudflare) error.CloudflareCredentialMissing else error.PioneerCredentialMissing;
            if (cfg.api_key) |value| alloc.free(value);
            if (cfg.bearer_token) |value| alloc.free(value);
            cfg.api_key = token;
            cfg.bearer_token = null;
            return;
        }
        if (cfg.provider != .antfly) return;
        const original = cfg.resolvedUrl();
        const endpoint = ProducerRouting.init(self.execution, self.antfly_provider).extractorEndpoint(original) orelse return;
        if (original == null or !std.mem.eql(u8, original.?, endpoint)) {
            const owned = try alloc.dupe(u8, endpoint);
            if (cfg.url.len != 0) alloc.free(cfg.url);
            cfg.url = owned;
        }
        // `extracting` sends `api_key` verbatim, so resolve the default
        // reference for this request-scoped config only, and only when the
        // effective URL (inherited or explicit) is the default endpoint.
        if (cfg.api_key == null and cfg.bearer_token == null)
            cfg.api_key = try self.resolveDefaultInferenceCredential(alloc, cfg.resolvedUrl());
    }

    pub fn producer(self: *Runtime) asset_producer.Producer {
        return .{
            .ptr = self,
            // A caller-owned HTTP client may not have a finite request timeout,
            // so this borrowed interface cannot advertise the foreground
            // liveness contract.
            .vtable = &.{
                .verifies_generation_completion = true,
                .reports_selector = true,
                .produce = produce,
                .produce_with_context = produceWithContext,
                .produce_batch = produceBatch,
                .produce_batch_with_context = produceBatchWithContext,
                .produce_batch_reported = produceBatchReported,
                .produce_batch_reported_with_context = produceBatchReportedWithContext,
                .batch_mode = batchMode,
                .batch_mode_with_context = batchModeWithContext,
                .can_produce_batch = canProduceBatch,
                .capabilities_for_requests = capabilitiesForRequests,
                .capabilities_for_requests_with_context = capabilitiesForRequestsWithContext,
                .invocation_memory_for_requests = invocationMemoryForRequests,
                .invocation_memory_for_requests_with_context = invocationMemoryForRequestsWithContext,
                .produce_borrowed_raster_batch_reported = produceBorrowedRasterBatchReported,
                .produce_borrowed_raster_batch_reported_with_context = produceBorrowedRasterBatchReportedWithContext,
                .borrowed_raster_batch_available = borrowedRasterBatchAvailable,
                .borrowed_raster_batch_available_with_context = borrowedRasterBatchAvailableWithContext,
            },
        };
    }

    pub fn ownedProducer(self: *Runtime) asset_producer.Producer {
        return .{
            .ptr = self,
            .vtable = &.{
                .verifies_generation_completion = true,
                .reports_selector = true,
                .produce = produce,
                .produce_with_context = produceWithContext,
                .produce_batch = produceBatch,
                .produce_batch_with_context = produceBatchWithContext,
                .produce_batch_reported = produceBatchReported,
                .produce_batch_reported_with_context = produceBatchReportedWithContext,
                .batch_mode = batchMode,
                .batch_mode_with_context = batchModeWithContext,
                .can_produce_batch = canProduceBatch,
                .capabilities_for_requests = capabilitiesForRequests,
                .capabilities_for_requests_with_context = capabilitiesForRequestsWithContext,
                .invocation_memory_for_requests = invocationMemoryForRequests,
                .invocation_memory_for_requests_with_context = invocationMemoryForRequestsWithContext,
                .produce_borrowed_raster_batch_reported = produceBorrowedRasterBatchReported,
                .produce_borrowed_raster_batch_reported_with_context = produceBorrowedRasterBatchReportedWithContext,
                .borrowed_raster_batch_available = borrowedRasterBatchAvailable,
                .borrowed_raster_batch_available_with_context = borrowedRasterBatchAvailableWithContext,
                .deinit = deinitProducer,
                .foreground_bounded = true,
                .foreground_bounded_for_requests = foregroundBoundedForRequests,
            },
        };
    }

    fn foregroundBoundedForRequests(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
    ) !bool {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        for (requests, 0..) |request, i| {
            // Routing depends only on the producer type and configuration.
            // Avoid reparsing the overwhelmingly common homogeneous batch.
            if (i > 0 and request.producer_type == requests[i - 1].producer_type and
                std.mem.eql(u8, request.config_json, requests[i - 1].config_json)) continue;
            if (!try self.requestForegroundBounded(alloc, request)) return false;
        }
        return true;
    }

    fn privacyRequestsEmpty(alloc: Allocator, requests: []const asset_producer.Request) !bool {
        if (requests.len == 0 or !requestsShareRoute(requests)) return false;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const privacy = @import("privacy/document.zig");
        if (!try privacy.isManaged(a, requests[0].config_json)) return false;
        const config = try std.json.parseFromSliceLeaky(std.json.Value, a, requests[0].config_json, .{});
        const policy = try record_reader.parseFromValueLeaky(privacy.contract.Policy, a, config.object.get(privacy.config_key).?, .{});
        for (requests) |request| {
            var document_backing = inference_work.ReclaimingInvocationAllocator.init(alloc);
            var document_arena = std.heap.ArenaAllocator.init(document_backing.allocator());
            defer document_arena.deinit();
            const texts = privacy.selectedTexts(document_arena.allocator(), request.source_text, policy.fields) catch |err| {
                if (err == error.OutOfMemory) return err;
                return false;
            };
            for (texts) |text| if (text.len != 0) return false;
        }
        return true;
    }

    fn privacyInvocationMemory(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) anyerror!inference_work.InvocationMemoryPlan {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        // Planning needs fields and the physical producer, not a receipt's
        // canonical policy identity. Hashing/serializing that identity here
        // wastes the bounded resolution budget on large category descriptions.
        const privacy = @import("privacy/document.zig");
        const tree = try std.json.parseFromSliceLeaky(std.json.Value, a, requests[0].config_json, .{});
        if (tree != .object) return error.InvalidPrivacyProducer;
        const policy = try record_reader.parseFromValueLeaky(privacy.contract.Policy, a, tree.object.get(privacy.config_key) orelse return error.InvalidPrivacyProducer, .{});
        const resolved_producer = try privacy.resolve(a, policy, false);
        const config = try std.json.Stringify.valueAlloc(a, resolved_producer.config, .{});
        var largest: [8]asset_producer.Request = undefined;
        var text_backing = inference_work.ReclaimingInvocationAllocator.init(alloc);
        const text_alloc = text_backing.allocator();
        var count: usize = 0;
        defer for (largest[0..count]) |request| text_alloc.free(request.source_text);
        const capacity: usize = policy.execution.batch_items;
        var source_bytes: usize = 0;
        var largest_source: usize = 0;
        var source_structure: usize = 0;
        for (requests) |request| {
            source_bytes = try std.math.add(usize, source_bytes, request.source_text.len);
            largest_source = @max(largest_source, request.source_text.len);
            source_structure = @max(source_structure, try privacy.jsonStructureBytes(request.source_text));
            var document_backing = inference_work.ReclaimingInvocationAllocator.init(alloc);
            var document_arena = std.heap.ArenaAllocator.init(document_backing.allocator());
            defer document_arena.deinit();
            const texts = privacy.selectedTexts(document_arena.allocator(), request.source_text, policy.fields) catch |err| {
                if (err == error.OutOfMemory) return err;
                // Execution reports malformed source/field types per document.
                continue;
            };
            for (texts) |text| {
                if (text.len == 0) continue;
                const input: asset_producer.Request = .{ .producer_type = if (resolved_producer.type == .extractor) .extractor else .generator, .config_json = config, .source_text = text, .content_type = "application/json" };
                var index: usize = 0;
                while (index < count and largest[index].source_text.len >= input.source_text.len) : (index += 1) {}
                if (index >= capacity) continue;
                const owned_text = try text_alloc.dupe(u8, input.source_text);
                if (count == capacity) text_alloc.free(largest[count - 1].source_text);
                var next = @min(count, capacity - 1);
                while (next > index) : (next -= 1) largest[next] = largest[next - 1];
                largest[index] = input;
                largest[index].source_text = owned_text;
                count = @min(count + 1, capacity);
            }
        }
        // Host composition retains only normalized receipts and the bounded
        // logical outputs. At most one physical detector batch is resident.
        var host_runtime = self.*;
        const evidence_bytes = self.result_limits.forProducer(requests[0].producer_type);
        host_runtime.result_limits.copy_bytes_per_item = try privacy.projectionLimit(0, evidence_bytes);
        const host = try a.dupe(asset_producer.Request, requests);
        for (host) |*request| {
            request.producer_type = .copy;
            request.config_json = "";
        }
        var plan = try invocationMemoryForRequests(&host_runtime, a, host);
        // Logical results are document projections, not detector envelopes.
        // Charge the actual source sum, rather than largest-source * cohort
        // size, so one large row does not inflate every sibling's reservation.
        const projection_growth = try std.math.mul(usize, source_bytes, 3);
        plan.max_result_bytes = try std.math.add(usize, plan.max_result_bytes, projection_growth);
        plan.max_result_bytes_per_item = try privacy.projectionLimit(largest_source, evidence_bytes);
        // Normalized receipts coexist with final results until the cohort
        // returns; their source-sized text and evidence need their own charge.
        const retained = try std.math.add(usize, source_bytes, try std.math.mul(usize, evidence_bytes, requests.len));
        const growth = try std.math.add(usize, projection_growth, retained);
        plan.fixed_bytes = try std.math.add(usize, plan.fixed_bytes, growth);
        plan.allocator_limit_bytes = try std.math.add(usize, plan.allocator_limit_bytes, growth);
        const cells = try std.math.mul(usize, requests.len, policy.fields.len);
        // Configuration has several concurrent owned JSON views. Source DOMs
        // are released per document, so charge the largest shape only once.
        const shape = try std.math.add(usize, source_structure, try std.math.mul(usize, 4, try privacy.jsonStructureBytes(requests[0].config_json)));
        const control = try std.math.add(usize, shape, try std.math.add(usize, try std.math.mul(usize, requests[0].config_json.len, invocation_nonmedia_allocator_multiplier), try std.math.mul(usize, cells, 512)));
        plan.fixed_bytes = try std.math.add(usize, plan.fixed_bytes, control);
        plan.allocator_limit_bytes = try std.math.add(usize, plan.allocator_limit_bytes, control);
        if (count != 0) {
            const physical = try invocationMemoryForRequests(self, a, largest[0..count]);
            plan.fixed_bytes = try std.math.add(usize, plan.fixed_bytes, physical.fixed_bytes);
            plan.allocator_limit_bytes = try std.math.add(usize, plan.allocator_limit_bytes, physical.allocator_limit_bytes);
        }
        return plan;
    }

    fn invocationMemoryForRequests(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
    ) !inference_work.InvocationMemoryPlan {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0) return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 0 };
        if (!requestsShareRoute(requests)) return error.InferenceInvocationMemoryUnavailable;
        if (try @import("privacy/document.zig").isManaged(alloc, requests[0].config_json)) return self.privacyInvocationMemory(alloc, requests);
        const document_checkpoints = self.document_checkpoints != null and try requestsUseDocumentCheckpoints(alloc, requests);

        var nonmedia_bytes: usize = 0;
        for (requests) |request| {
            nonmedia_bytes = std.math.add(usize, nonmedia_bytes, request.config_json.len) catch
                return error.InferenceEncodedBytesExceeded;
            nonmedia_bytes = std.math.add(usize, nonmedia_bytes, request.source_text.len) catch
                return error.InferenceEncodedBytesExceeded;
            if (request.source_parts_json) |parts| nonmedia_bytes = std.math.add(usize, nonmedia_bytes, parts.len) catch
                return error.InferenceEncodedBytesExceeded;
        }
        var remote = false;
        var allocator_owner: inference_work.InvocationAllocatorOwner = .caller;
        var native_workspace_bytes: usize = 0;
        var caller_workspace_bytes: usize = 0;
        const transport: inference_work.AttachmentTransport = switch (requests[0].producer_type) {
            .copy, .document_extraction, .vector_labels, .media_output => .borrowed_binary,
            .decision => blk: {
                var parsed = try @import("functions/materialization.zig").parse(alloc, requests[0].config_json);
                defer parsed.deinit();
                const cfg = parsed.value.decider;
                remote = true;
                if (cfg.embedder) |name| {
                    const materialization = @import("functions/materialization.zig");
                    var dependencies = try materialization.registry(alloc, parsed.value);
                    defer dependencies.deinit();
                    const embedder = try dependencies.getEmbedderConfig(name);
                    remote = embedder.provider != .antfly or managed_embedder.hasRemoteAntflyEndpoint(embedder, self.inference_api_url) or self.antfly_provider == null;
                    var arena = std.heap.ArenaAllocator.init(alloc);
                    defer arena.deinit();
                    const a = arena.allocator();
                    const inputs = try a.alloc(@import("functions/decisions.zig").Request, requests.len);
                    for (requests, inputs) |request, *input| input.* = .{ .decider = "materialized", .questions = parsed.value.questions, .input = .{ .text = request.source_text } };
                    caller_workspace_bytes = try @import("functions/embedding_decisions.zig").workingBytes(a, cfg, embedder, inputs);
                } else if (cfg.decision_method == .cascade) {
                    var arena = std.heap.ArenaAllocator.init(alloc);
                    defer arena.deinit();
                    const scratch = arena.allocator();
                    const d = @import("functions/decisions.zig");
                    const definition = try d.cascade_contract.compile(scratch, cfg.cascade.?);
                    remote = false;
                    for (definition.stages) |stage| {
                        var stage_cfg = try d.DeciderConfig.parseStage(scratch, stage.decider);
                        var stage_remote = true;
                        if (stage_cfg.decision_method == .generated) {
                            try self.routeGeneratorConfig(scratch, &stage_cfg.generator.?);
                            // Ownership follows the route, not a model lookup.
                            // Discovery here would bypass cascade deadlines and
                            // make an unused optional stage a hard dependency.
                            stage_remote = stage_cfg.generator.?.provider != .antfly or stage_cfg.generator.?.url.len > 0 or !self.linkedGeneratorAvailable();
                        } else if (stage_cfg.provider == .antfly and stage_cfg.url.len == 0 and self.antfly_provider != null) {
                            stage_remote = self.antfly_provider.?.decide_json == null;
                        }
                        if (!stage_remote) allocator_owner = try localInvocationAllocatorOwner(self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable);
                        remote = remote or stage_remote;
                    }
                } else if (cfg.decision_method == .generated) {
                    try self.routeGeneratorConfig(alloc, &parsed.value.decider.generator.?);
                    var engine = self.constrainedRuntime();
                    const capabilities = try engine.capabilities(alloc, &parsed.value.decider.generator.?);
                    _ = try capabilities.select(cfg.output, cfg.probabilities);
                    remote = parsed.value.decider.generator.?.provider != .antfly or parsed.value.decider.generator.?.url.len > 0;
                } else if (cfg.provider == .antfly and cfg.url.len == 0 and self.antfly_provider != null) remote = self.antfly_provider.?.decide_json == null;
                if (!remote) allocator_owner = try localInvocationAllocatorOwner(self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable);
                break :blk .borrowed_binary;
            },
            .reader => blk: {
                var parsed = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
                    .allocate = .alloc_always,
                    .ignore_unknown_fields = true,
                });
                defer parsed.deinit();
                var resolved = if (parsed.value.model != null and (try inference_config.InferenceModelReference.parse(parsed.value.model.?)) != null)
                    try self.resolveReaderConfig(alloc, parsed.value)
                else
                    ResolvedReaderConfig{ .config = self.routedReaderConfig(parsed.value) };
                defer resolved.deinit(alloc);
                const cfg = resolved.config;
                try cfg.validate();
                remote = !isLocalReaderProvider(cfg.provider, cfg.resolvedUrl());
                if (cfg.provider == .apple) {
                    try readers.apple.checkAvailable();
                    native_workspace_bytes = readers.apple.native_workspace_reservation_bytes;
                    break :blk .borrowed_binary;
                }
                if (!remote) {
                    const local = self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable;
                    allocator_owner = try localInvocationAllocatorOwner(local);
                    const binary = local.read_encoded_images != null or local.read_encoded_images_reported != null or
                        local.read_encoded_images_with_context != null or
                        local.read_encoded_images_reported_with_context != null or
                        local.read_raster_images_reported != null or
                        local.read_raster_images_reported_with_context != null;
                    if (!binary and local.read_images == null and local.read_images_with_context == null and !(self.document_checkpoints != null and local.document_json != null))
                        return error.InferenceInvocationMemoryUnavailable;
                    break :blk if (binary) .borrowed_binary else .data_uri;
                }
                if (document_checkpoints) break :blk .borrowed_binary;
                break :blk .data_uri;
            },
            .generator => blk: {
                var parsed = try parseGeneratorProducerConfig(alloc, requests[0].config_json);
                defer parsed.deinit(alloc);
                try self.routeGeneratorConfig(alloc, &parsed.generator);
                if (parsed.output_schema != null and (parsed.generator.provider != .antfly or parsed.generator.url.len == 0)) {
                    var scratch = std.heap.ArenaAllocator.init(alloc);
                    defer scratch.deinit();
                    const a = scratch.allocator();
                    var generator = parsed.generator;
                    const connection = try self.resolveGeneratorConnection(a, &generator, .generate);
                    var scoped_http = try self.inferenceConnectionHttp(a, connection, generator.url, .generate);
                    defer if (scoped_http) |*client| client.deinit();
                    var engine = self.constrainedRuntimeWithHttp(if (scoped_http) |*client| client else null);
                    const caps = try engine.capabilities(a, &generator);
                    _ = try caps.select(parsed.output, null);
                }
                remote = parsed.generator.provider != .apple and (parsed.generator.url.len > 0 or parsed.generator.provider != .antfly);
                if (parsed.generator.provider == .apple) {
                    try @import("antfly_generating").apple_native.checkAvailable();
                    native_workspace_bytes = @import("antfly_generating").apple_native.workspace_bytes;
                    break :blk .borrowed_binary;
                }
                if (!remote) {
                    const local = self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable;
                    allocator_owner = try localInvocationAllocatorOwner(local);
                    // The completion-aware JSON callback embeds image parts as data URIs.
                    // Its caller owns the conversion even with a binary callback installed.
                    if (requests[0].require_complete_generation) {
                        if (local.generate_json == null) return error.UnsupportedInferenceFeature;
                        break :blk .data_uri;
                    }
                    if (parsed.output_schema != null and local.generate_json != null) break :blk .borrowed_binary;
                    if (local.generate_messages_with_attachments != null or
                        local.generate_messages_with_attachments_with_context != null) break :blk .borrowed_binary;
                    if (local.generate_messages == null and local.generate_messages_with_context == null)
                        return error.InferenceInvocationMemoryUnavailable;
                    break :blk .data_uri;
                }
                // Shaped placement can choose a different attachment transport.
                break :blk .data_uri;
            },
            .extractor => blk: {
                if (try generated_extractor.isGenerated(alloc, requests[0].config_json)) {
                    var parsed = try generated_extractor.parse(alloc, requests[0].config_json);
                    defer parsed.deinit();
                    var generator = parsed.value.generator;
                    var header_arena = std.heap.ArenaAllocator.init(alloc);
                    defer header_arena.deinit();
                    const connection = try self.resolveGeneratorConnection(header_arena.allocator(), &generator, .extract);
                    try self.routeGeneratorConfig(header_arena.allocator(), &generator);
                    var scoped_http = try self.inferenceConnectionHttp(header_arena.allocator(), connection, generator.url, .extract);
                    defer if (scoped_http) |*client| client.deinit();
                    var engine = self.constrainedRuntimeWithHttp(if (scoped_http) |*client| client else null);
                    const caps = try engine.capabilities(alloc, &generator);
                    _ = try caps.select(parsed.value.output, parsed.value.probabilities);
                    remote = generator.provider != .antfly or generator.url.len > 0;
                    if (!remote) allocator_owner = try localInvocationAllocatorOwner(self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable);
                    break :blk .borrowed_binary;
                }
                var parsed = try self.parseExtractorConfig(alloc, requests[0].config_json, null, true);
                defer parsed.deinit(alloc);
                remote = !isLocalExtractionProvider(parsed.provider, parsed.resolvedUrl());
                if (!remote) {
                    const local = self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable;
                    allocator_owner = try localInvocationAllocatorOwner(local);
                    if (local.extract == null and local.extract_with_context == null and !(document_checkpoints and local.document_json != null))
                        return error.InferenceInvocationMemoryUnavailable;
                }
                if (document_checkpoints) break :blk .borrowed_binary;
                if (!remote) break :blk extractorAttachmentTransport(parsed);
                // A later window can select a base64-only replica. Reserve
                // the larger representation before any extraction dispatch.
                break :blk .base64_payload;
            },
            .transcriber => blk: {
                var parsed = try parseTranscriberConfigAlloc(alloc, requests[0].config_json);
                defer parsed.deinit();
                var resolved = if (parsed.value.model != null and (try inference_config.InferenceModelReference.parse(parsed.value.model.?)) != null)
                    try self.resolveTranscriberConfig(alloc, parsed.value)
                else
                    ResolvedTranscriberConfig{ .config = self.routedTranscriberConfig(parsed.value) };
                defer resolved.deinit(alloc);
                const cfg = resolved.config;
                try cfg.validate();
                remote = cfg.provider != .apple and !isLocalTranscriberProvider(cfg.provider, cfg.resolvedUrl());
                if (cfg.provider == .apple) {
                    try transcribing.apple_native.checkAvailable();
                    // The adapter owns its bounded downloaded recording; Swift
                    // borrows it while AVAudioFile streams decoded samples.
                    native_workspace_bytes = transcribing.apple_native.workspace_bytes + transcribing.effectiveMaxDownloadBytes(cfg.max_download_bytes);
                    if (requests[0].media.len == 0 and !inference_work.hasDataUriScheme(requests[0].source_text))
                        native_workspace_bytes = @max(native_workspace_bytes, try transcribing.audioDownloadMemoryPeakBytes(cfg.max_download_bytes));
                    break :blk .borrowed_binary;
                }
                if (!remote) {
                    const local = self.antfly_provider orelse return error.InferenceInvocationMemoryUnavailable;
                    allocator_owner = try localInvocationAllocatorOwner(local);
                    if (local.transcribe_audio == null and local.transcribe_audio_with_context == null)
                        return error.InferenceInvocationMemoryUnavailable;
                }
                const inline_source = inference_work.hasDataUriScheme(requests[0].source_text);
                for (requests[1..]) |request| {
                    if (inference_work.hasDataUriScheme(request.source_text) != inline_source)
                        return error.InferenceInvocationMemoryUnavailable;
                }
                const has_media = requests[0].media.len != 0;
                for (requests[1..]) |request| if ((request.media.len != 0) != has_media)
                    return error.InferenceInvocationMemoryUnavailable;
                if (!remote) break :blk if (has_media or inline_source) .data_uri else .borrowed_binary;
                const selected_transport: inference_work.AttachmentTransport = switch (cfg.provider) {
                    .antfly => remoteAttachmentTransport(try self.transcriberCapabilities(alloc, cfg), .base64_payload),
                    .openai => .segmented_framed_binary,
                    .cloudflare, .vertex => .base64_payload,
                    .apple => unreachable,
                };
                if (!has_media and !inline_source) {
                    const source_peak = try selected_transport.peakResidentSize(transcribing.effectiveMaxDownloadBytes(cfg.max_download_bytes), 0);
                    const download_peak = try transcribing.audioDownloadMemoryPeakBytes(cfg.max_download_bytes);
                    // Connection state is quota-bounded; its body collection
                    // finishes before provider encoding starts.
                    caller_workspace_bytes = try std.math.mul(usize, @max(source_peak, download_peak), requests.len);
                }
                break :blk selected_transport;
            },
        };

        var fixed = std.math.mul(usize, nonmedia_bytes, invocation_nonmedia_allocator_multiplier) catch
            return error.InferenceEncodedBytesExceeded;
        const control = std.math.mul(usize, requests.len, invocation_control_bytes_per_item) catch
            return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, control) catch return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, native_workspace_bytes) catch return error.InferenceEncodedBytesExceeded;
        // A duplex snapshot reply can be a full raw source, independently of
        // the URI-sized request or text-sized final result. Bound that transport
        // workspace explicitly rather than charging it as model output.
        if (remote and document_checkpoints) fixed = std.math.add(usize, fixed, 128 * 1024 * 1024) catch return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, caller_workspace_bytes) catch return error.InferenceEncodedBytesExceeded;
        const configured_results = try self.configuredResultLimit(requests[0].producer_type, requests.len);
        const results = if (remote)
            self.remoteLogicalResultLimit(requests[0].producer_type, requests.len)
        else
            configured_results;
        const result_per_item = @min(
            self.result_limits.forProducer(requests[0].producer_type),
            results,
        );
        if (results == 0) return error.InvalidInferenceInvocationMemory;
        fixed = std.math.add(usize, fixed, results) catch return error.InferenceEncodedBytesExceeded;
        // Both HTTP routes and the linked inference-node ABI serialize a
        // bounded response and materialize typed caller-owned results. Model
        // memory is executor-owned for the linked route, but its request and
        // result bridge remains part of this boundary's hard allocator cap.
        const response_limit = self.responseLimitForTask(requests[0].producer_type, requests.len);
        const parser_and_copy_limit = std.math.mul(
            usize,
            response_limit,
            invocation_response_resident_multiplier - 1,
        ) catch return error.InferenceEncodedBytesExceeded;
        var allocator_limit = std.math.add(usize, fixed, parser_and_copy_limit) catch
            return error.InferenceEncodedBytesExceeded;
        const response_peak = std.math.mul(
            usize,
            response_limit,
            invocation_response_resident_multiplier,
        ) catch return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, response_peak) catch return error.InferenceEncodedBytesExceeded;

        // The arithmetic above sizes a caller-side JSON adapter's parsing and
        // response-copy overhead; it has no notion of a document-extraction
        // model's own qualified length contract (GLINER25.md's long-document
        // LengthContract admits documents up to
        // extraction_qualified_document_bound_bytes, windowed into dozens of
        // sub-requests inside the executor). For the LOCAL/embedded
        // extraction path -- allocator_owner == .executor, meaning the
        // executor is admitted against the embedded node's own host/scratch
        // budget (see standalone/inference_provider.zig's
        // createEmbeddedInferenceNode, tens of GiB by default) rather than
        // being purely a JSON transport -- floor the allocator ceiling well
        // above what the generic response-envelope formula happens to
        // produce, so a single document at or under the qualified bound is
        // admitted instead of rejected by a constant sized for a small
        // adapter. This is a small, fixed fraction of the embedded node's own
        // budget, not a per-document scaling that could itself be exhausted
        // by one oversized document.
        if (requests[0].producer_type == .extractor and allocator_owner == .executor) {
            allocator_limit = @max(allocator_limit, extraction_qualified_document_allocator_floor_bytes);
            fixed = @max(fixed, allocator_limit);
        }
        return .{
            .attachment_transport = transport,
            .fixed_bytes = fixed,
            .allocator_limit_bytes = allocator_limit,
            .allocator_owner = allocator_owner,
            .max_result_bytes_per_item = result_per_item,
            .max_result_bytes = results,
        };
    }

    fn responseLimitForTask(
        self: *const Runtime,
        producer_type: asset_producer.ProducerType,
        item_count: usize,
    ) usize {
        const result_bytes = self.configuredResultLimit(producer_type, item_count) catch
            std.math.maxInt(usize);
        const encoded_results = std.math.mul(
            usize,
            result_bytes,
            provider_json_result_wire_multiplier,
        ) catch std.math.maxInt(usize);
        const envelope = std.math.add(
            usize,
            encoded_results,
            self.provider_response_envelope_bytes,
        ) catch std.math.maxInt(usize);
        return self.execution.boundedResponseBytes(
            @min(self.http.maxResponseSize(), @min(self.max_provider_response_bytes, envelope)),
        );
    }

    fn configuredResultLimit(
        self: *const Runtime,
        producer_type: asset_producer.ProducerType,
        item_count: usize,
    ) !usize {
        return std.math.mul(
            usize,
            @max(item_count, 1),
            self.result_limits.forProducer(producer_type),
        ) catch error.InferenceEncodedBytesExceeded;
    }

    fn remoteLogicalResultLimit(
        self: *const Runtime,
        producer_type: asset_producer.ProducerType,
        item_count: usize,
    ) usize {
        const configured = self.configuredResultLimit(producer_type, item_count) catch
            std.math.maxInt(usize);
        const response_limit = self.responseLimitForTask(producer_type, item_count);
        const wire_capacity = response_limit -| self.provider_response_envelope_bytes;
        return @min(configured, wire_capacity / provider_json_result_wire_multiplier);
    }

    fn requestForegroundBounded(self: *Runtime, alloc: Allocator, request: asset_producer.Request) !bool {
        return switch (request.producer_type) {
            // These routes never enter an external callback. Unsupported
            // document extraction also fails synchronously in produceOne.
            .copy, .document_extraction, .vector_labels, .media_output => true,
            .decision => blk: {
                var spec = try @import("functions/materialization.zig").parse(alloc, request.config_json);
                defer spec.deinit();
                if (spec.value.decider.embedder) |name| {
                    var dependencies = try @import("functions/materialization.zig").registry(alloc, spec.value);
                    defer dependencies.deinit();
                    const embedder = try dependencies.getEmbedderConfig(name);
                    if (embedder.provider != .antfly or managed_embedder.hasRemoteAntflyEndpoint(embedder, self.inference_api_url)) break :blk true;
                    const local = self.antfly_provider orelse break :blk true;
                    break :blk local.embed_dense_texts_with_context != null;
                }
                if (spec.value.decider.generator) |generator| {
                    if (generator.provider == .apple) break :blk false;
                    if (generator.provider != .antfly or generator.url.len != 0) break :blk true;
                    const local = self.antfly_provider orelse break :blk true;
                    break :blk local.generate_json != null;
                }
                break :blk true;
            },
            .generator => blk: {
                var parsed = try parseGeneratorProducerConfig(alloc, request.config_json);
                defer parsed.deinit(alloc);
                try self.routeGeneratorConfig(alloc, &parsed.generator);
                if (parsed.generator.provider == .apple) break :blk false;
                const local = self.antfly_provider orelse break :blk true;
                if (parsed.generator.provider != .antfly or parsed.generator.url.len != 0)
                    break :blk true;
                if (request.require_complete_generation) break :blk local.generate_json != null;
                if (request.media.len > 0)
                    break :blk local.generate_messages_with_attachments_with_context != null;
                break :blk local.generate_messages_with_context != null or
                    (request.source_parts_json == null and local.generate_text_with_context != null);
            },
            .reader => blk: {
                var parsed = try record_reader.parseFromSlice(readers.Config, alloc, request.config_json, .{
                    .allocate = .alloc_always,
                    .ignore_unknown_fields = true,
                });
                defer parsed.deinit();
                const cfg = self.routedReaderConfig(parsed.value);
                // Vision cancellation is cooperative; retain the background invocation
                // until native work returns instead of promising a hard deadline.
                if (cfg.provider == .apple) break :blk false;
                if (cfg.model) |model| if ((try inference_config.InferenceModelReference.parse(model)) != null) break :blk true;
                const local = self.antfly_provider orelse break :blk true;
                if (!isLocalReaderProvider(cfg.provider, cfg.resolvedUrl())) break :blk true;
                break :blk if (request.media.len > 0)
                    local.read_encoded_images_reported_with_context != null or
                        local.read_encoded_images_with_context != null
                else
                    local.read_images_with_context != null;
            },
            .transcriber => blk: {
                var parsed = try parseTranscriberConfigAlloc(alloc, request.config_json);
                defer parsed.deinit();
                const cfg = self.routedTranscriberConfig(parsed.value);
                if (cfg.provider == .apple) break :blk false;
                if (cfg.model) |model| if ((try inference_config.InferenceModelReference.parse(model)) != null) break :blk true;
                const local = self.antfly_provider orelse break :blk true;
                if (!isLocalTranscriberProvider(cfg.provider, cfg.resolvedUrl())) break :blk true;
                break :blk local.transcribe_audio_with_context != null;
            },
            .extractor => blk: {
                if (try generated_extractor.isGenerated(alloc, request.config_json)) break :blk true;
                var parsed = try self.parseExtractorConfig(alloc, request.config_json, null, true);
                defer parsed.deinit(alloc);
                const local = self.antfly_provider orelse break :blk true;
                if (!isLocalExtractionProvider(parsed.provider, parsed.resolvedUrl())) break :blk true;
                break :blk local.extract_with_context != null;
            },
        };
    }

    fn deinitProducer(ptr: *anyopaque, alloc: Allocator) void {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        self.deinit();
        alloc.destroy(self);
    }

    fn produce(ptr: *anyopaque, alloc: Allocator, request: asset_producer.Request) ![]u8 {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        return try self.produceOne(alloc, request);
    }

    const RuntimeInvocationCancellation = struct {
        configured: CancellationToken,
        invocation: CancellationToken,

        fn isCancelled(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.configured.isCancelled() or self.invocation.isCancelled();
        }
    };

    fn invocationRuntime(
        ptr: *anyopaque,
        context: asset_producer.InvocationContext,
        cancellation: *RuntimeInvocationCancellation,
    ) Runtime {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        var scoped = self.*;
        // A copied Runtime must never operate on its copied cache mutex. Bind
        // every scoped call to the original synchronized cache explicitly.
        scoped.execution.capability_cache = self.capabilityCache();
        scoped.borrowed_google_credentials = self.googleCredentialManager();
        scoped.execution.io = context.io orelse self.execution.io;
        scoped.execution.deadline_ns = if (context.deadline_ns) |invocation_deadline|
            if (self.execution.deadline_ns) |configured_deadline| @min(invocation_deadline, configured_deadline) else invocation_deadline
        else
            self.execution.deadline_ns;
        cancellation.* = .{
            .configured = self.execution.cancellation,
            .invocation = context.cancellation,
        };
        scoped.execution.cancellation = .{
            .ptr = cancellation,
            .is_cancelled_fn = RuntimeInvocationCancellation.isCancelled,
        };
        scoped.execution.max_response_bytes = if (context.max_response_bytes) |requested|
            if (self.execution.max_response_bytes) |configured| @min(requested, configured) else requested
        else
            self.execution.max_response_bytes;
        scoped.retry_after_ms = context.retry_after_ms;
        scoped.request_progress = context.progress orelse self.request_progress;
        scoped.document_checkpoints = context.document_checkpoints orelse self.document_checkpoints;
        return scoped;
    }

    fn produceWithContext(ptr: *anyopaque, alloc: Allocator, request: asset_producer.Request, context: asset_producer.InvocationContext) ![]u8 {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        const output = try scoped.produceOne(alloc, request);
        errdefer alloc.free(output);
        try scoped.execution.check(platform.time.monotonicNs());
        return output;
    }

    fn produceBatchWithContext(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request, context: asset_producer.InvocationContext) ![][]u8 {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        const outputs = try produceBatch(&scoped, alloc, requests);
        errdefer {
            for (outputs) |output| if (output.len > 0) alloc.free(output);
            alloc.free(outputs);
        }
        try scoped.execution.check(platform.time.monotonicNs());
        return outputs;
    }

    fn produceBatchReportedWithContext(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request, context: asset_producer.InvocationContext) !asset_producer.ProducedBatch {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        var identity: ModelExecutionIdentity = .{ .expected = context.expected_model_revision };
        scoped.model_execution_identity = &identity;
        var batch = try produceBatchReported(&scoped, alloc, requests);
        // General batches may contain compatibility work whose adapter cannot
        // report identity. Only the singleton reader/generator invocation used
        // for speculative OCR has one authoritative execution binding.
        identity.finish(&batch, requests);
        errdefer batch.deinit(alloc);
        try scoped.execution.check(platform.time.monotonicNs());
        return batch;
    }

    fn produceBorrowedRasterBatchReportedWithContext(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
        rasters: []const readers.RasterImage,
        context: asset_producer.InvocationContext,
    ) !asset_producer.ProducedBatch {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        var identity: ModelExecutionIdentity = .{ .expected = context.expected_model_revision };
        scoped.model_execution_identity = &identity;
        var batch = try produceBorrowedRasterBatchReported(&scoped, alloc, requests, rasters);
        // General batches may contain compatibility work whose adapter cannot
        // report identity. Only the singleton reader/generator invocation used
        // for speculative OCR has one authoritative execution binding.
        identity.finish(&batch, requests);
        errdefer batch.deinit(alloc);
        try scoped.execution.check(platform.time.monotonicNs());
        return batch;
    }

    fn borrowedRasterBatchAvailableWithContext(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
        context: asset_producer.InvocationContext,
    ) !bool {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        const available = try borrowedRasterBatchAvailable(&scoped, alloc, requests);
        try scoped.execution.check(platform.time.monotonicNs());
        return available;
    }

    fn batchModeWithContext(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request, context: asset_producer.InvocationContext) !inference_work.BatchMode {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        if (scoped.document_checkpoints != null and try requestsUseDocumentCheckpoints(alloc, requests)) {
            try scoped.execution.check(platform.time.monotonicNs());
            return .none;
        }
        const mode = try batchMode(&scoped, alloc, requests);
        try scoped.execution.check(platform.time.monotonicNs());
        return mode;
    }

    fn capabilitiesForRequestsWithContext(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request, context: asset_producer.InvocationContext) !?inference_work.InferenceCapabilities {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        const capabilities = try capabilitiesForRequests(&scoped, alloc, requests);
        try scoped.execution.check(platform.time.monotonicNs());
        return capabilities;
    }

    fn invocationMemoryForRequestsWithContext(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request, context: asset_producer.InvocationContext) !inference_work.InvocationMemoryPlan {
        var cancellation: RuntimeInvocationCancellation = undefined;
        var scoped = invocationRuntime(ptr, context, &cancellation);
        try scoped.execution.check(platform.time.monotonicNs());
        const plan = try invocationMemoryForRequests(&scoped, alloc, requests);
        try scoped.execution.check(platform.time.monotonicNs());
        return plan;
    }

    fn canProduceBatch(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request) !bool {
        return try batchMode(ptr, alloc, requests) != .none;
    }

    fn capabilitiesForRequests(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request) !?inference_work.InferenceCapabilities {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0 or !requestsShareRoute(requests)) return null;
        if (try privacyRequestsEmpty(alloc, requests)) return null;
        return switch (requests[0].producer_type) {
            .reader => blk: {
                var cfg = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
                    .allocate = .alloc_always,
                    .ignore_unknown_fields = true,
                });
                defer cfg.deinit();
                break :blk try self.readerCapabilities(alloc, cfg.value);
            },
            .transcriber => blk: {
                var cfg = try parseTranscriberConfigAlloc(alloc, requests[0].config_json);
                defer cfg.deinit();
                break :blk try self.transcriberCapabilities(alloc, cfg.value);
            },
            .decision => blk: {
                const raw = requests[0].config_json;
                if (std.mem.indexOf(u8, raw, "decision_revision_probe") != null or std.mem.indexOfScalar(u8, raw, '\\') != null) {
                    const envelope = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
                    defer envelope.deinit();
                    if (envelope.value == .object) if (envelope.value.object.get("decision_revision_probe")) |probe|
                        break :blk try self.proxyDecisionRevisionCapabilities(alloc, probe);
                }
                var parsed = try @import("functions/materialization.zig").parse(alloc, raw);
                defer parsed.deinit();
                if (parsed.value.decider.decision_method != .generated) break :blk null;
                try self.routeGeneratorConfig(alloc, &parsed.value.decider.generator.?);
                break :blk try self.constrainedProducerCapabilities(alloc, &parsed.value.decider.generator.?, parsed.value.decider.output, parsed.value.decider.probabilities, parsed.value.decider.batch, .generate, null);
            },
            .generator => blk: {
                var parsed = try parseGeneratorProducerConfig(alloc, requests[0].config_json);
                defer parsed.deinit(alloc);
                try self.routeGeneratorConfig(alloc, &parsed.generator);
                if (parsed.output_schema != null) {
                    var arena = std.heap.ArenaAllocator.init(alloc);
                    defer arena.deinit();
                    const a = arena.allocator();
                    var generator = parsed.generator;
                    const connection = try self.resolveGeneratorConnection(a, &generator, .generate);
                    var scoped_http = try self.inferenceConnectionHttp(a, connection, generator.url, .generate);
                    defer if (scoped_http) |*client| client.deinit();
                    break :blk try self.constrainedProducerCapabilities(a, &generator, parsed.output, null, parsed.batch, .generate, if (scoped_http) |*client| client else null);
                }
                break :blk try self.generatorCapabilities(alloc, parsed.generator, requests);
            },
            .extractor => blk: {
                // The route now includes splitting and optionally a second
                // model. The extractor's native limits do not describe it.
                if (try hasUnits(alloc, requests[0].config_json)) break :blk null;
                if (try generated_extractor.isGenerated(alloc, requests[0].config_json)) {
                    var parsed = try generated_extractor.parse(alloc, requests[0].config_json);
                    defer parsed.deinit();
                    var arena = std.heap.ArenaAllocator.init(alloc);
                    defer arena.deinit();
                    const a = arena.allocator();
                    var generator = parsed.value.generator;
                    const connection = try self.resolveGeneratorConnection(a, &generator, .extract);
                    try self.routeGeneratorConfig(a, &generator);
                    var scoped_http = try self.inferenceConnectionHttp(a, connection, generator.url, .extract);
                    defer if (scoped_http) |*client| client.deinit();
                    break :blk try self.constrainedProducerCapabilities(a, &generator, parsed.value.output, parsed.value.probabilities, parsed.value.batch, .extract, if (scoped_http) |*client| client else null);
                }
                var connection_arena = std.heap.ArenaAllocator.init(alloc);
                defer connection_arena.deinit();
                var context: ExtractorConnectionContext = .{ .arena = connection_arena.allocator() };
                var cfg = try self.parseExtractorConfig(alloc, requests[0].config_json, &context, true);
                defer cfg.deinit(alloc);
                var scoped = try ScopedExtractorTransport.init(self, context.arena, context.connection, cfg.url);
                defer scoped.deinit();
                const transport = scoped.view(self);
                break :blk try self.extractorCapabilitiesForRequests(alloc, &cfg, requests, transport);
            },
            else => null,
        };
    }

    fn batchMode(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request) !inference_work.BatchMode {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0) return .native;
        if (try privacyRequestsEmpty(alloc, requests)) return .native;
        for (requests) |request| if (try @import("privacy/document.zig").isManaged(alloc, request.config_json)) {
            if (requests.len < 2 or !requestsShareRoute(requests)) return .serial_compatibility;
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const privacy = @import("privacy/document.zig");
            const tree = try std.json.parseFromSlice(std.json.Value, a, request.config_json, .{});
            const policy = try record_reader.parseFromValue(privacy.contract.Policy, a, tree.value.object.get(privacy.config_key).?, .{});
            const detector = try privacy.resolve(a, policy.value, false);
            const raw = try std.json.Stringify.valueAlloc(a, detector.config, .{});
            const inner = try a.alloc(asset_producer.Request, requests.len);
            for (requests, inner) |original, *item| item.* = .{ .producer_type = if (detector.type == .extractor) .extractor else .generator, .config_json = raw, .source_text = original.source_text, .content_type = "application/json" };
            return batchMode(ptr, a, inner);
        };
        const first = requests[0];
        for (requests) |request| {
            if (request.producer_type != first.producer_type) return .none;
        }
        return switch (first.producer_type) {
            .copy => .native,
            .document_extraction, .vector_labels, .media_output => .none,
            .decision => blk: {
                if (requestsShareRoute(requests)) {
                    var spec = try @import("functions/materialization.zig").parse(alloc, first.config_json);
                    defer spec.deinit();
                    if (spec.value.decider.embedder != null) break :blk .native;
                    // A cascade can batch generated stages even when its typed
                    // stages use serial provider calls. It has no single model
                    // capability record, so advertise the composite explicitly.
                    if (spec.value.decider.decision_method == .cascade) break :blk .serial_compatibility;
                }
                const capabilities = (try capabilitiesForRequests(ptr, alloc, requests)) orelse break :blk .none;
                break :blk capabilities.batch.mode;
            },
            .reader => blk: {
                if (!try self.canReadBatch(alloc, requests)) break :blk .none;
                var cfg = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
                    .allocate = .alloc_always,
                    .ignore_unknown_fields = true,
                });
                defer cfg.deinit();
                const capabilities = (try self.readerCapabilities(alloc, cfg.value)) orelse break :blk .none;
                break :blk capabilities.batch.mode;
            },
            // The HTTP endpoint and embedded boundary accept independent
            // multimodal requests but currently serialize projector/session
            // use for thread safety. Report that honestly until the resolved
            // model advertises a native multimodal generation batch.
            .generator => blk: {
                if (!try self.canGenerateBatch(alloc, requests)) break :blk .none;
                var parsed = try parseGeneratorProducerConfig(alloc, requests[0].config_json);
                defer parsed.deinit(alloc);
                try self.routeGeneratorConfig(alloc, &parsed.generator);
                if (parsed.output_schema != null) break :blk if (parsed.batch.max_items_per_call > 1) .native else .serial_compatibility;
                // The embedded callback is one invocation per item today.
                if (parsed.generator.url.len == 0) break :blk .serial_compatibility;
                const capabilities = (try capabilitiesForRequests(ptr, alloc, requests)) orelse
                    break :blk .serial_compatibility;
                break :blk if (capabilities.batch.mode == .none) .serial_compatibility else capabilities.batch.mode;
            },
            // Transcription has one input per provider call. The compatibility
            // batch preserves result order with bounded concurrency: 8 calls
            // for remote routes, `local_transcriber_width` for the in-process
            // model, whose runs serialise on its execution gate.
            .transcriber => .serial_compatibility,
            .extractor => blk: {
                if (try hasUnits(alloc, first.config_json)) break :blk .serial_compatibility;
                if (try generated_extractor.isGenerated(alloc, requests[0].config_json)) break :blk .native;
                break :blk try self.extractorBatchMode(alloc, requests);
            },
        };
    }

    fn requestsShareRoute(requests: []const asset_producer.Request) bool {
        for (requests[1..]) |request| {
            if (request.producer_type != requests[0].producer_type or request.require_complete_generation != requests[0].require_complete_generation) return false;
            if (!std.mem.eql(u8, request.config_json, requests[0].config_json)) return false;
        }
        return true;
    }

    fn borrowedRasterBatchAvailable(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
    ) !bool {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0 or !requestsShareRoute(requests)) return false;
        for (requests) |request| {
            if (request.producer_type != .reader or request.media.len != 0 or
                !request.inline_media_trusted) return false;
        }
        var parsed = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        });
        defer parsed.deinit();
        if (parsed.value.model) |model| if ((try inference_config.InferenceModelReference.parse(model)) != null) return false;
        const cfg = self.routedReaderConfig(parsed.value);
        try cfg.validate();
        // Physical locality is checked before the descriptor. A distributed
        // node cannot opt a storage node into an in-process borrowed ABI by
        // publishing a logically valid but physically unusable capability.
        if (!isLocalReaderProvider(cfg.provider, cfg.resolvedUrl())) return false;
        if (cfg.provider == .apple) return readers.apple.enabled and requests.len <= readers.apple.max_images;
        const local = self.antfly_provider orelse return false;
        if (local.read_raster_images_reported == null and
            local.read_raster_images_reported_with_context == null) return false;
        const capabilities = (try self.readerCapabilities(alloc, cfg)) orelse return false;
        return capabilities.borrowed_rasters and
            capabilities.result_cardinality == .one_per_item and
            capabilities.supports(.{ .image = true }) and
            capabilities.batch.acceptsItems(requests.len);
    }

    fn canReadBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !bool {
        if (!requestsShareRoute(requests)) return false;
        const uses_encoded_media = requests[0].media.len > 0;
        if (uses_encoded_media and !requests[0].inline_media_trusted) return false;
        for (requests[1..]) |request| {
            if (request.inline_media_trusted != requests[0].inline_media_trusted) return false;
            if ((request.media.len > 0) != uses_encoded_media) return false;
        }
        var cfg = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        });
        defer cfg.deinit();
        const capabilities = try self.readerCapabilities(alloc, cfg.value);
        if (capabilities == null or capabilities.?.batch.mode == .none or
            capabilities.?.result_cardinality != .one_per_item or
            !capabilities.?.supports(.{ .image = true })) return false;

        var owned_shared_prompt: ?[]u8 = null;
        defer if (owned_shared_prompt) |prompt| alloc.free(prompt);
        var shared_prompt: ?[]const u8 = cfg.value.prompt;
        for (requests, 0..) |request, i| {
            var source = try parseReaderSourceWithMetadataOnly(
                alloc,
                request.source_text,
                request.source_parts_json,
                request.media.len > 0,
            );
            defer source.deinit(alloc);
            if (uses_encoded_media) {
                if (request.media.len != 1) return false;
            } else if (source.images.len != 1) return false;
            const effective_prompt = source.prompt orelse cfg.value.prompt;
            if (i == 0) {
                if (source.prompt) |prompt| {
                    owned_shared_prompt = try alloc.dupe(u8, prompt);
                    shared_prompt = owned_shared_prompt;
                } else {
                    shared_prompt = cfg.value.prompt;
                }
            } else if (!optionalStringsEqual(shared_prompt, effective_prompt)) {
                return false;
            }
        }
        return true;
    }

    const ResolvedReaderConfig = struct {
        config: readers.Config,
        credential: ?[]u8 = null,
        connection: ?ResolvedInferenceConnection = null,
        endpoint: ?[]const u8 = null,
        owned_endpoint: ?[]const u8 = null,
        fn deinit(self: *ResolvedReaderConfig, alloc: Allocator) void {
            if (self.credential) |value| alloc.free(value);
            if (self.owned_endpoint) |value| alloc.free(value);
        }
    };

    // Capability discovery and execution must use the same resolved credential.
    // Keep references in catalogs; resolve only for this invocation so rotation
    // takes effect without persisting a credential value in the producer config.
    fn resolveReaderConfig(self: *Runtime, alloc: Allocator, raw: readers.Config) !ResolvedReaderConfig {
        if (raw.model) |model| if (try inference_config.InferenceModelReference.parse(model)) |reference| {
            const connections = self.inference_connections orelse return error.ConnectionNotFound;
            const connection = try inference_config.resolveInferenceConnection(connections, reference.connection, "models.read");
            if (!std.mem.eql(u8, connection.provider, @tagName(raw.provider))) return error.ModelTaskMismatch;
            if (raw.provider == .apple) return error.UnsupportedReadProvider;
            if (raw.base_url != null or raw.url != null or raw.api_url != null or raw.api_key != null or
                raw.bearer_token != null or raw.account_id != null or raw.gateway_id != null or raw.project_id != null or
                raw.location != null or raw.credentials_path != null or raw.capability_token != null or raw.capability_revision != null)
                return error.InvalidReaderConfig;

            // Readers append /chat/completions to the same OpenAI-compatible
            // base as an inline adapter. The native extractor uses /ai/run.
            const owned_endpoint = if (connection.url == null and raw.provider == .cloudflare)
                try reader_config.cloudflare.baseUrl(alloc, connection.account_id, null)
            else
                null;
            errdefer if (owned_endpoint) |url| alloc.free(url);
            const endpoint = connection.url orelse owned_endpoint orelse readers.defaultRemoteBaseUrl(raw.provider) orelse return error.ConnectionURLMissing;
            if (connection.api_key == null) {
                if (raw.provider == .cloudflare) return error.CloudflareCredentialMissing;
                if (raw.provider == .openai and !std.mem.eql(u8, std.mem.trimEnd(u8, endpoint, "/"), readers.defaultRemoteBaseUrl(.openai).?))
                    return error.MissingReaderCredentials;
            }

            var cfg = raw;
            cfg.model = reference.model;
            cfg.account_id = connection.account_id;
            cfg.gateway_id = connection.gateway_id;
            cfg.project_id = connection.project_id;
            cfg.location = connection.location;
            cfg.credentials_path = connection.credentials_path;
            if (cfg.provider == .antfly) cfg.url = endpoint else cfg.base_url = endpoint;
            try cfg.validate();
            const credential = if (connection.api_key) |key|
                try common_secrets.resolveReferenceOwned(alloc, self.secret_store, key)
            else
                null;
            cfg.api_key = credential;
            return .{ .config = cfg, .credential = credential, .endpoint = endpoint, .owned_endpoint = owned_endpoint, .connection = .{ .reference = reference, .config = connection } };
        };
        var cfg = self.routedReaderConfig(raw);
        if (cfg.provider != .antfly or isLocalReaderProvider(cfg.provider, cfg.resolvedUrl()))
            return .{ .config = cfg };
        const reference = cfg.bearer_token orelse cfg.api_key orelse
            self.defaultInferenceCredentialReference(cfg.resolvedUrl());
        var secret = try common_secrets.SecretValue.initConfigOrEnv(alloc, reference, "ANTFLY_INFERENCE_API_KEY");
        defer secret.deinit(alloc);
        const credential = try secret.resolveOwned(alloc, self.secret_store);
        cfg.api_key = credential;
        cfg.bearer_token = null;
        return .{ .config = cfg, .credential = credential };
    }

    const ResolvedTranscriberConfig = struct {
        config: transcribing.Config,
        credential: ?[]u8 = null,
        connection: ?ResolvedInferenceConnection = null,
        endpoint: ?[]u8 = null,
        fn deinit(self: *ResolvedTranscriberConfig, alloc: Allocator) void {
            if (self.credential) |value| alloc.free(value);
            if (self.endpoint) |value| alloc.free(value);
        }
    };

    // Durable recipes retain references. Resolve once per invocation before
    // discovery and execution, without lending a node credential to other URLs.
    fn resolveTranscriberConfig(self: *Runtime, alloc: Allocator, raw: transcribing.Config) !ResolvedTranscriberConfig {
        if (raw.model) |model| if (try inference_config.InferenceModelReference.parse(model)) |reference| {
            const connections = self.inference_connections orelse return error.ConnectionNotFound;
            const connection = try inference_config.resolveInferenceConnection(connections, reference.connection, "models.transcribe");
            if (!std.mem.eql(u8, connection.provider, @tagName(raw.provider))) return error.ModelTaskMismatch;
            if (raw.provider == .apple) return error.UnsupportedTranscriberProvider;
            if (raw.base_url != null or raw.url != null or raw.api_url != null or raw.api_key != null or
                raw.bearer_token != null or raw.account_id != null or raw.gateway_id != null or raw.project_id != null or
                raw.location != null or raw.credentials_path != null or raw.capability_token != null or raw.capability_revision != null)
                return error.InvalidTranscribingConfig;

            var cfg = raw;
            cfg.model = reference.model;
            cfg.base_url = connection.url;
            cfg.account_id = connection.account_id;
            cfg.gateway_id = connection.gateway_id;
            cfg.project_id = connection.project_id;
            cfg.location = connection.location;
            cfg.credentials_path = connection.credentials_path;
            if (cfg.provider == .antfly) {
                cfg.url = connection.url orelse return error.ConnectionURLMissing;
                cfg.base_url = null;
            }
            if (connection.api_key == null and cfg.provider == .cloudflare) return error.CloudflareCredentialMissing;
            try cfg.validate();
            const endpoint = (try cfg.effectiveEndpointAlloc(alloc)) orelse return error.ConnectionURLMissing;
            errdefer alloc.free(endpoint);
            if (cfg.provider == .openai and connection.api_key == null and
                !std.mem.eql(u8, endpoint, "https://api.openai.com/v1"))
                return error.MissingTranscriberCredentials;
            const credential = if (connection.api_key) |key|
                try common_secrets.resolveReferenceOwned(alloc, self.secret_store, key)
            else
                null;
            cfg.api_key = credential;
            return .{ .config = cfg, .credential = credential, .endpoint = endpoint, .connection = .{ .reference = reference, .config = connection } };
        };
        var cfg = self.routedTranscriberConfig(raw);
        if (isLocalTranscriberProvider(cfg.provider, cfg.resolvedUrl())) return .{ .config = cfg };
        const reference = cfg.bearer_token orelse cfg.api_key orelse
            (if (cfg.provider == .antfly) self.defaultInferenceCredentialReference(cfg.resolvedUrl()) else null);
        var secret = if (cfg.provider == .cloudflare)
            try common_secrets.SecretValue.initConfigOrEnv(alloc, reference, "CLOUDFLARE_API_TOKEN")
        else
            (try common_secrets.SecretValue.initConfig(alloc, reference)) orelse return .{ .config = cfg };
        defer secret.deinit(alloc);
        const credential = try secret.resolveOwned(alloc, self.secret_store);
        if (cfg.provider == .cloudflare and credential == null) return error.CloudflareCredentialMissing;
        cfg.api_key = credential;
        cfg.bearer_token = null;
        return .{ .config = cfg, .credential = credential };
    }

    fn readerCapabilities(
        self: *Runtime,
        alloc: Allocator,
        raw_cfg: readers.Config,
    ) !?inference_work.InferenceCapabilities {
        var resolved_reader = try self.resolveReaderConfig(alloc, raw_cfg);
        defer resolved_reader.deinit(alloc);
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved_reader.connection, resolved_reader.endpoint orelse "", .read);
        defer if (scoped) |*client| client.deinit();
        const http = if (scoped) |*client| client else self.http;
        // Keep private capability leases and refreshes within this transport's lifetime.
        var scoped_cache = remote_capabilities.Cache.init(std.heap.smp_allocator, http.io);
        defer scoped_cache.deinit();
        const capability_cache = if (scoped != null) &scoped_cache else self.capabilityCache();
        const cfg = resolved_reader.config;
        try cfg.validate();
        if (cfg.provider == .apple) return try readers.apple.capabilities();
        if (!isLocalReaderProvider(cfg.provider, cfg.resolvedUrl())) {
            if (cfg.provider != .antfly) return null;
            const endpoint = cfg.resolvedUrl() orelse return null;
            var auth_value: ?[]u8 = null;
            defer if (auth_value) |value| alloc.free(value);
            var header_storage: [2][2][]const u8 = undefined;
            var header_count: usize = 0;
            if (cfg.bearer_token orelse cfg.api_key) |token| {
                auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
                header_storage[header_count] = .{ "Authorization", auth_value.? };
                header_count += 1;
            }
            header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
            const headers = header_storage[0..header_count];
            const lease = capability_cache.getOrDiscoverLeaseWithContext(
                http,
                endpoint,
                cfg.model orelse "",
                .read,
                headers,
                self.execution.waitContext(),
            ) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            };
            return readerPlanningCapabilities(lease);
        }
        const local = self.antfly_provider orelse return null;
        const capabilities = (try self.linkedModelCapabilities(alloc, local, cfg.model orelse "", .read)) orelse return null;
        try capabilities.validate();
        if (capabilities.task != .read) return error.InvalidInferenceCapabilities;
        if (!local.checks_reader_publication and !immutableAntflyModel(cfg.model))
            return readerPlanningCapabilities(.{ .capabilities = capabilities });
        return capabilities;
    }

    fn transcriberCapabilities(self: *Runtime, alloc: Allocator, raw_cfg: transcribing.Config) !?inference_work.InferenceCapabilities {
        var resolved = try self.resolveTranscriberConfig(alloc, raw_cfg);
        defer resolved.deinit(alloc);
        const cfg = resolved.config;
        try cfg.validate();
        if (cfg.provider != .antfly) return null;
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved.connection, resolved.endpoint orelse "", .transcribe);
        defer if (scoped) |*client| client.deinit();
        const http = if (scoped) |*client| client else self.http;
        // Keep private capability leases and refreshes within this transport's lifetime.
        var scoped_cache = remote_capabilities.Cache.init(std.heap.smp_allocator, http.io);
        defer scoped_cache.deinit();
        const capability_cache = if (scoped != null) &scoped_cache else self.capabilityCache();
        const model = try requiredAntflyTranscriberModel(cfg);
        if (isLocalTranscriberProvider(cfg.provider, cfg.resolvedUrl())) {
            const local = self.antfly_provider orelse return null;
            const capabilities = (try self.linkedModelCapabilities(alloc, local, model, .transcribe)) orelse return null;
            try capabilities.validate();
            if (capabilities.task != .transcribe) return error.InvalidInferenceCapabilities;
            return capabilities;
        }
        var auth: ?[]u8 = null;
        defer if (auth) |value| alloc.free(value);
        var storage: [2][2][]const u8 = undefined;
        var count: usize = 0;
        if (cfg.bearer_token orelse cfg.api_key) |token| {
            auth = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
            storage[count] = .{ "Authorization", auth.? };
            count += 1;
        }
        count = try self.execution.routing.appendHeaders(&storage, count);
        return capability_cache.getOrDiscoverWithContext(http, cfg.resolvedUrl().?, model, .transcribe, storage[0..count], self.execution.waitContext()) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        };
    }

    fn canGenerateBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !bool {
        if (!requestsShareRoute(requests)) return false;
        var parsed = try parseGeneratorProducerConfig(alloc, requests[0].config_json);
        defer parsed.deinit(alloc);
        try self.routeGeneratorConfig(alloc, &parsed.generator);
        return self.canGenerateBatchWithConfig(parsed, requests);
    }

    // Planning already owns a parsed, routed configuration. Reuse it so the
    // bounded contract resolver need not retain a second JSON/config tree.
    fn canGenerateBatchWithConfig(self: *Runtime, parsed: GeneratorProducerConfig, requests: []const asset_producer.Request) bool {
        if (parsed.output_schema != null) {
            for (requests) |request| if (request.media.len > 0) return false;
            return true;
        }
        if (parsed.generator.provider == .apple) {
            for (requests) |request| if (request.media.len > 0) return false;
            return parsed.tool_output == .content;
        }
        var all_have_media = true;
        for (requests) |request| {
            if (request.media.len > 0 and !request.inline_media_trusted) return false;
            all_have_media = all_have_media and request.media.len > 0;
        }
        const cfg = parsed.generator;
        const local_serial = all_have_media and cfg.provider == .antfly and cfg.url.len == 0 and
            self.antfly_provider != null and
            (self.antfly_provider.?.generate_messages_with_attachments_with_context != null or
                self.antfly_provider.?.generate_messages_with_attachments != null);
        const remote_batch = cfg.provider == .antfly and cfg.url.len > 0;
        return (local_serial or remote_batch) and
            (remote_batch or cfg.api_key == null) and
            cfg.project_id == null and
            cfg.location == null and
            cfg.credentials_path == null and
            cfg.tools_json == null and
            cfg.tool_choice_json == null and
            parsed.tool_output == .content;
    }

    fn generatorCapabilities(self: *Runtime, alloc: Allocator, cfg: generating_runtime.GeneratorConfig, requests: []const asset_producer.Request) !?inference_work.InferenceCapabilities {
        if (cfg.provider != .antfly) return null;
        if (cfg.url.len == 0) {
            const local = self.antfly_provider orelse return null;
            const caps = try self.linkedModelCapabilities(alloc, local, cfg.model, .generate);
            if (immutableAntflyModel(cfg.model)) return caps;
            return readerPlanningCapabilities(.{ .capabilities = caps });
        }
        var secret = try common_secrets.SecretValue.initConfigOrEnv(alloc, cfg.api_key, "ANTFLY_INFERENCE_API_KEY");
        defer secret.deinit(alloc);
        const token = secret.resolveOwned(alloc, self.secret_store) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        defer if (token) |value| alloc.free(value);
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (token) |value| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{value});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        var shape = try homogeneousDiscoveryShape(alloc, requests);
        shape.output_tokens = discoveryOutputTokens(cfg.max_tokens);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        while (true) {
            const headers = try placement.withShape(header_storage[0..header_count], shape);
            const lease = self.capabilityCache().getOrDiscoverLeaseWithContext(
                self.http,
                cfg.url,
                cfg.model,
                .generate_batch,
                headers,
                self.execution.waitContext(),
            ) catch |err| switch (err) {
                error.OutOfMemory => return err,
                error.InferenceDiscoveryTooManyItems => if (shape.items > 1) {
                    shape.items /= 2;
                    continue;
                } else return null,
                else => return null,
            };
            return readerPlanningCapabilities(lease);
        }
    }

    fn extractorBatchMode(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !inference_work.BatchMode {
        if (!requestsShareRoute(requests)) return .none;
        if (try privacyRequestsEmpty(alloc, requests)) return .none;
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var context: ExtractorConnectionContext = .{ .arena = connection_arena.allocator() };
        var cfg = try self.parseExtractorConfig(alloc, requests[0].config_json, &context, true);
        defer cfg.deinit(alloc);
        var scoped = try ScopedExtractorTransport.init(self, context.arena, context.connection, cfg.url);
        defer scoped.deinit();
        const transport = scoped.view(self);
        if (cfg.provider == .antfly and cfg.resolvedUrl() != null) {
            var mode: inference_work.BatchMode = .serial_compatibility;
            var start: usize = 0;
            while (start < requests.len) {
                const run = try homogeneousDiscoveryShape(alloc, requests[start..]);
                var window = run;
                const caps = (try self.bindExtractorWindow(alloc, &cfg, &window, transport)) orelse return .none;
                if (caps.batch.mode != .none) {
                    validateExtractorBatchPlan(alloc, caps, extractorAttachmentTransport(cfg), requests[start .. start + run.items]) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        return .none;
                    };
                    if (caps.batch.mode == .native) mode = .native;
                }
                start += run.items;
            }
            return mode;
        }
        const caps = (try self.extractorCapabilitiesForRequests(alloc, &cfg, requests, transport)) orelse return .none;
        validateExtractorBatchPlan(alloc, caps, extractorAttachmentTransport(cfg), requests) catch |err| {
            if (err == error.OutOfMemory) return err;
            return .none;
        };
        return caps.batch.mode;
    }

    fn extractorCapabilitiesForRequests(self: *Runtime, alloc: Allocator, cfg: *extracting.Config, requests: []const asset_producer.Request, transport: ExtractorTransport) !?inference_work.InferenceCapabilities {
        if (cfg.provider != .antfly or cfg.resolvedUrl() == null)
            return self.extractorCapabilities(alloc, cfg.*);
        var shape = try homogeneousDiscoveryShape(alloc, requests);
        // Report the backend contract. The sampled window is an invocation
        // shape, and can be a singleton prototype used to size later batches.
        return self.bindExtractorWindow(alloc, cfg, &shape, transport);
    }

    fn bindExtractorWindow(self: *Runtime, alloc: Allocator, cfg: *extracting.Config, shape: *remote_capabilities.DiscoveryShape, transport: ExtractorTransport) !?inference_work.InferenceCapabilities {
        while (true) {
            return self.bindExtractorCapabilityLease(alloc, cfg, shape.*, transport) catch |err| {
                if (err != error.InferenceDiscoveryTooManyItems or shape.items <= 1) return err;
                shape.items /= 2;
                continue;
            };
        }
    }

    fn extractorCapabilities(
        self: *Runtime,
        alloc: Allocator,
        cfg: extracting.Config,
    ) !?inference_work.InferenceCapabilities {
        const endpoint = if (cfg.provider == .antfly)
            self.execution.resolveAntflyEndpoint(cfg.resolvedUrl(), self.linkedExtractorAvailable())
        else
            cfg.resolvedUrl();
        if (isLocalExtractionProvider(cfg.provider, endpoint)) {
            const local = self.antfly_provider orelse return null;
            if (local.extract == null and local.extract_with_context == null) return null;
            const capabilities = (try self.linkedModelCapabilities(alloc, local, cfg.model, .extract)) orelse return null;
            try capabilities.validate();
            if (capabilities.task != .extract) return error.InvalidInferenceCapabilities;
            return capabilities;
        }
        if (cfg.provider != .antfly) return null;
        const remote_endpoint = endpoint orelse return null;
        // Planning may see a config that was not routed yet; discovery must
        // still authenticate exactly like the routed invocation.
        const default_token = if (cfg.bearer_token == null and cfg.api_key == null)
            try self.resolveDefaultInferenceCredential(alloc, remote_endpoint)
        else
            null;
        defer if (default_token) |token| alloc.free(token);
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (cfg.bearer_token orelse cfg.api_key orelse default_token) |token| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        const headers = header_storage[0..header_count];
        return self.capabilityCache().getOrDiscoverWithContext(
            self.http,
            remote_endpoint,
            cfg.model,
            .extract,
            headers,
            self.execution.waitContext(),
        ) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        };
    }

    fn bindExtractorCapabilityLease(self: *Runtime, alloc: Allocator, cfg: *extracting.Config, shape: remote_capabilities.DiscoveryShape, transport: ExtractorTransport) !?inference_work.InferenceCapabilities {
        if (cfg.provider != .antfly or cfg.resolvedUrl() == null) return null;
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (cfg.bearer_token orelse cfg.api_key) |token| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const headers = try placement.withShape(header_storage[0..header_count], shape);
        const lease = try transport.cache.getOrDiscoverLeaseWithContext(
            transport.http,
            cfg.resolvedUrl().?,
            cfg.model,
            .extract,
            headers,
            self.execution.waitContext(),
        );
        try replaceCapabilityLeaseFields(alloc, cfg, lease);
        cfg.framed_attachments = lease.capabilities != null and lease.capabilities.?.framed_attachments;
        return lease.capabilities;
    }

    fn invalidateExtractorCapabilityLease(self: *Runtime, alloc: Allocator, cfg: extracting.Config, shape: remote_capabilities.DiscoveryShape, transport: ExtractorTransport) !void {
        if (cfg.provider != .antfly or cfg.resolvedUrl() == null) return;
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (cfg.bearer_token orelse cfg.api_key) |token| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const headers = try placement.withShape(header_storage[0..header_count], shape);
        try transport.cache.invalidateLease(cfg.resolvedUrl().?, cfg.model, .extract, headers, try remote_capabilities.LeaseIdentity.init(cfg.capability_token, cfg.capability_revision));
    }

    fn validateDecisionInput(alloc: Allocator, request: asset_producer.Request) !void {
        if (request.media.len > 0) return error.InvalidDecisionSpecification;
        if (request.source_parts_json) |raw_parts| {
            // Templates always carry content parts, including plain text.
            // Validate the text-only contract without silently dropping an
            // unsupported or malformed part. source_text is the enrichment
            // runtime's canonical rendered text, including neighbor context.
            const parts = std.json.parseFromSlice(std.json.Value, alloc, raw_parts, .{}) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidDecisionSpecification,
            };
            defer parts.deinit();
            if (parts.value != .array) return error.InvalidDecisionSpecification;
            for (parts.value.array.items) |part| {
                if (part != .object) return error.InvalidDecisionSpecification;
                const kind = part.object.get("type") orelse return error.InvalidDecisionSpecification;
                const text = part.object.get("text") orelse return error.InvalidDecisionSpecification;
                if (kind != .string or !std.mem.eql(u8, kind.string, "text") or text != .string) return error.InvalidDecisionSpecification;
            }
        }
    }

    fn tryDecideBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        var batch = try self.decideBatch(alloc, requests);
        defer batch.deinit(alloc);
        return batch.intoOutputs(alloc);
    }

    fn constrainedExecution(report: constrained.Report, requested: usize) inference_work.ExecutionReport {
        return .{ .requested_items = requested, .native_batches = report.native_batches, .native_items = report.native_items, .serial_items = report.serial_items, .rejected_items = report.rejected_items };
    }

    fn decideBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        if (!requestsShareRoute(requests)) return error.BatchIncompatible;
        const d = @import("functions/decisions.zig");
        const materialization = @import("functions/materialization.zig");
        var parsed = try materialization.parse(alloc, requests[0].config_json);
        defer parsed.deinit();
        // Cascades batch so that escalating items share each stage's call.
        if (parsed.value.decider.decision_method != .generated and parsed.value.decider.decision_method != .cascade and parsed.value.decider.embedder == null) return error.BatchIncompatible;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var registry = try materialization.registry(a, parsed.value);
        defer registry.deinit();
        const inputs = try a.alloc(d.Request, requests.len);
        for (inputs, requests) |*input, request| {
            try validateDecisionInput(a, request);
            input.* = .{ .decider = "materialized", .questions = parsed.value.questions, .input = .{ .text = request.source_text } };
        }
        var execution: @import("functions/runtime.zig").Runtime = .{
            .registry = &registry,
            .provider_runtime = self.provider_runtime,
            .http = self.http,
            .io = self.http.io,
            .limits = self.limits,
            .context = self.requestContext(),
            .secret_store = self.secret_store,
            .antfly_provider = self.antfly_provider,
            .antfly_url = self.inference_api_url,
            .source_table = self.execution.routing.source_table,
            .inference_connections = self.inference_connections,
            .attribution_principal = self.attribution_principal,
            .attribution_metadata_json = self.attribution_metadata_json,
            .enable_index_attribution = self.enable_index_attribution,
        };
        defer execution.deinit();
        var report = inference_work.ExecutionReport{ .requested_items = requests.len, .serial_items = requests.len };
        const results: @import("functions/runtime.zig").Runtime.PartialBatch = if (parsed.value.decider.decision_method == .generated) generated: {
            const generated = try execution.evaluateGeneratedPartial(a, "materialized", inputs);
            report = constrainedExecution(generated.execution, requests.len);
            break :generated .{ .values = generated.values, .failures = generated.failures };
        } else try execution.evaluatePartial(a, inputs);
        const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |item| if (item.result == .value) alloc.free(item.result.value);
            alloc.free(items);
        }
        for (items, results.values, results.failures, requests) |*item, value, failure, request| {
            var response = value;
            if (response) |*answer| {
                const definition = if (parsed.value.decider.decision_method == .cascade) &(try registry.getCascade("materialized")).definition else null;
                var info = try materialization.provenanceWithDefinition(a, parsed.value, request.source_fingerprint, answer.object.get("model_revision"), definition);
                try d.put(a, &info, "model", answer.object.get("model").?);
                try d.put(a, answer, "provenance", info);
            }
            item.* = .{ .identity = .{ .item_id = request.item_id, .source_fingerprint = request.source_fingerprint, .page_number = request.page_number }, .result = if (response) |answer| .{ .value = try std.json.Stringify.valueAlloc(alloc, answer, .{}) } else .{ .item_error = .{ .cause = failure orelse error.InvalidDecisionOutput, .code = .generation_failed } } };
            initialized += 1;
        }
        return .{ .items = items, .execution = report };
    }

    fn decide(self: *Runtime, alloc: Allocator, request: asset_producer.Request) ![]u8 {
        const d = @import("functions/decisions.zig");
        const materialization = @import("functions/materialization.zig");
        const parsed = try materialization.parse(alloc, request.config_json);
        defer parsed.deinit();
        try validateDecisionInput(alloc, request);
        var registry = try materialization.registry(alloc, parsed.value);
        defer registry.deinit();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var execution: @import("functions/runtime.zig").Runtime = .{
            .registry = &registry,
            .provider_runtime = self.provider_runtime,
            .http = self.http,
            .io = self.http.io,
            .limits = self.limits,
            .context = self.requestContext(),
            .secret_store = self.secret_store,
            .antfly_provider = self.antfly_provider,
            .antfly_url = self.inference_api_url,
            .source_table = self.execution.routing.source_table,
            .inference_connections = self.inference_connections,
            .attribution_principal = self.attribution_principal,
            .attribution_metadata_json = self.attribution_metadata_json,
            .enable_index_attribution = self.enable_index_attribution,
        };
        defer execution.deinit();
        const results = try execution.provider().evaluateBatch(arena.allocator(), &.{.{ .decider = "materialized", .questions = parsed.value.questions, .input = .{ .text = request.source_text } }});
        var response = results[0];
        const definition = if (parsed.value.decider.decision_method == .cascade) &(try registry.getCascade("materialized")).definition else null;
        var info = try materialization.provenanceWithDefinition(arena.allocator(), parsed.value, request.source_fingerprint, response.object.get("model_revision"), definition);
        try d.put(arena.allocator(), &info, "model", response.object.get("model").?);
        try d.put(arena.allocator(), &response, "provenance", info);
        return std.json.Stringify.valueAlloc(alloc, response, .{});
    }

    fn produceOne(self: *Runtime, alloc: Allocator, request: asset_producer.Request) anyerror![]u8 {
        const privacy = @import("privacy/document.zig");
        if (try privacy.isManaged(alloc, request.config_json)) {
            var batch = try self.producePrivacyBatchReported(alloc, &.{request});
            defer batch.deinit(alloc);
            const outputs = try batch.intoOutputs(alloc);
            defer alloc.free(outputs);
            return outputs[0];
        }
        return switch (request.producer_type) {
            .copy => try alloc.dupe(u8, request.source_text),
            .document_extraction, .vector_labels, .media_output => error.UnsupportedAssetProducer,
            .generator => try self.generate(alloc, request),
            .decision => try self.decide(alloc, request),
            .reader => try self.read(alloc, request),
            .transcriber => try self.transcribe(alloc, request),
            .extractor => try self.extract(alloc, request),
        };
    }

    /// Batch compatible short-document inspections before composing each
    /// document's independently validated receipt. Window batches remain owned
    /// by the native extractor. Incompatible routes retain the explicit
    /// compatibility path; each field and document keeps its own evidence.
    fn producePrivacyBatchReported(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        const privacy = @import("privacy/document.zig");
        if (!requestsShareRoute(requests)) {
            const outputs = try self.produceBatchSequential(alloc, requests);
            return asset_producer.producedBatchFromOutputs(alloc, requests, outputs, inference_work.ExecutionReport.serial(requests.len));
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const inspector = try privacy.Inspector.init(a, requests[0].config_json);
        const policy = inspector.policy;
        const resolved = inspector.producer;
        const config = try std.json.Stringify.valueAlloc(a, resolved.config, .{});
        const field_count = policy.fields.len;
        const cells = try std.math.mul(usize, requests.len, field_count);
        const cached = try a.alloc(?[]const u8, cells);
        @memset(cached, null);
        const field_errors = try a.alloc(?inference_work.ItemFailure, cells);
        @memset(field_errors, null);
        const invalid = try a.alloc(?anyerror, requests.len);
        @memset(invalid, null);
        const native_seen = try a.alloc(bool, requests.len);
        const serial_seen = try a.alloc(bool, requests.len);
        @memset(native_seen, false);
        @memset(serial_seen, false);
        var inputs: std.ArrayList(asset_producer.Request) = .empty;
        var owners: std.ArrayList(usize) = .empty;
        for (requests, 0..) |request, index| {
            const texts = privacy.selectedTexts(a, request.source_text, policy.fields) catch |err| {
                if (err == error.OutOfMemory) return err;
                invalid[index] = err;
                continue;
            };
            for (texts, 0..) |text, ordinal| {
                if (text.len == 0) continue;
                try inputs.append(a, .{ .producer_type = if (resolved.type == .extractor) .extractor else .generator, .config_json = config, .source_text = text, .content_type = "application/json" });
                try owners.append(a, index * field_count + ordinal);
            }
        }
        const retained_bytes = try a.alloc(usize, requests.len);
        @memset(retained_bytes, 0);
        // Retry one field from its first batched response, then invoke the
        // ordinary producer for any subsequent evidence-validation attempt.
        const Adapter = struct {
            runtime: *Runtime,
            first: ?[]const u8 = null,
            fn check(ptr: *anyopaque) !void {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                try ctx.runtime.execution.check(platform.time.monotonicNs());
            }
            fn produce(ptr: *anyopaque, out: Allocator, detector: privacy.contract.Producer, text: []const u8) anyerror![]u8 {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                if (ctx.first) |value| {
                    ctx.first = null;
                    return out.dupe(u8, value);
                }
                const raw = try std.json.Stringify.valueAlloc(out, detector.config, .{});
                defer out.free(raw);
                return ctx.runtime.producer().produce(out, .{ .producer_type = if (detector.type == .extractor) .extractor else .generator, .config_json = raw, .source_text = text, .content_type = "application/json" });
            }
        };
        var report = inference_work.ExecutionReport.serial(requests.len);
        var offset: usize = 0;
        while (offset < inputs.items.len) {
            const end = @min(inputs.items.len, offset + policy.execution.batch_items);
            // Enter normal admission with the actual selected text, not a
            // whole-document request or a detector-window surrogate.
            var batch_backing = inference_work.ReclaimingInvocationAllocator.init(alloc);
            var batch_arena = std.heap.ArenaAllocator.init(batch_backing.allocator());
            defer batch_arena.deinit();
            const batch_alloc = batch_arena.allocator();
            var batch = self.producer().produceBatchReported(batch_alloc, inputs.items[offset..end]) catch |err| {
                if (err == error.OutOfMemory or err == error.Canceled or err == error.Cancelled or err == error.Timeout or err == error.DeadlineExceeded) return err;
                for (owners.items[offset..end]) |owner| {
                    field_errors[owner] = .{ .cause = err, .code = .upstream_failure, .retryable = true };
                    serial_seen[owner / field_count] = true;
                }
                offset = end;
                continue;
            };
            defer batch.deinit(batch_alloc);
            const native = batch.execution.native_items == batch.items.len and batch.items.len > 1;
            for (batch.items, owners.items[offset..end], inputs.items[offset..end]) |item, owner, input| {
                const document_index = owner / field_count;
                if (native) native_seen[document_index] = true else serial_seen[document_index] = true;
                if (invalid[document_index] != null) continue;
                switch (item.result) {
                    .value => |value| {
                        var adapter = Adapter{ .runtime = self, .first = value };
                        const normalized = inspector.inspect(a, policy.fields[owner % field_count], input.source_text, .{ .ptr = &adapter, .produce = Adapter.produce, .check = Adapter.check }) catch |err| {
                            if (err == error.OutOfMemory or err == error.Canceled or err == error.Cancelled or err == error.Timeout or err == error.DeadlineExceeded) return err;
                            field_errors[owner] = .{ .cause = err, .code = .generation_failed };
                            continue;
                        };
                        retained_bytes[document_index] +|= normalized.len;
                        if (retained_bytes[document_index] > try privacy.normalizedLimit(requests[document_index].source_text.len, self.result_limits.forProducer(requests[document_index].producer_type))) {
                            invalid[document_index] = error.InferenceResultTooLarge;
                            continue;
                        }
                        cached[owner] = normalized;
                    },
                    .item_error => |failure| field_errors[owner] = failure,
                }
            }
            offset = end;
        }
        report = .{ .requested_items = requests.len };
        for (invalid, native_seen, serial_seen) |problem, native, serial| {
            if (problem != null) report.rejected_items += 1 else if (native and !serial) report.native_items += 1 else report.serial_items += 1;
        }
        // This envelope counts logical documents. Physical field/window batch
        // telemetry is reported by the nested invocation in its own domain.
        report.native_batches = if (report.native_items != 0) 1 else 0;
        const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |item| if (item.result == .value) alloc.free(item.result.value);
            alloc.free(items);
        }
        for (requests, invalid, items, 0..) |request, problem, *item, index| {
            try self.execution.check(platform.time.monotonicNs());
            var failure: ?inference_work.ItemFailure = if (problem) |cause| .{ .cause = cause, .code = .invalid_request } else null;
            for (field_errors[index * field_count ..][0..field_count]) |field_failure| if (field_failure) |value| {
                failure = value;
                break;
            };
            if (failure) |value| {
                item.* = .{ .identity = .{ .item_id = request.item_id, .source_fingerprint = request.source_fingerprint, .page_number = request.page_number }, .result = .{ .item_error = value } };
            } else {
                const fields = try a.alloc([]const u8, field_count);
                for (policy.fields, cached[index * field_count ..][0..field_count], fields) |name, normalized, *field| {
                    var adapter = Adapter{ .runtime = self };
                    field.* = normalized orelse try inspector.inspect(a, name, "", .{ .ptr = &adapter, .produce = Adapter.produce, .check = Adapter.check });
                }
                const output = try inspector.compose(alloc, request.source_text, fields);
                item.* = .{ .identity = .{ .item_id = request.item_id, .source_fingerprint = request.source_fingerprint, .page_number = request.page_number }, .result = .{ .value = output } };
            }
            initialized += 1;
        }
        return .{ .items = items, .execution = report };
    }

    fn produceBatch(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0) return try alloc.alloc([]u8, 0);
        for (requests) |request| if (try @import("privacy/document.zig").isManaged(alloc, request.config_json)) {
            var batch = try self.producePrivacyBatchReported(alloc, requests);
            defer batch.deinit(alloc);
            return batch.intoOutputs(alloc);
        };

        const first_type = requests[0].producer_type;
        for (requests) |request| {
            if (request.producer_type != first_type) return try self.produceBatchSequential(alloc, requests);
        }

        const batch_result = switch (first_type) {
            .copy => self.produceCopyBatch(alloc, requests),
            .reader => self.tryReadBatch(alloc, requests),
            .generator => self.tryGenerateBatch(alloc, requests),
            .extractor => self.tryExtractBatch(alloc, requests),
            .transcriber => self.tryTranscribeBatch(alloc, requests),
            .decision => self.tryDecideBatch(alloc, requests),
            .document_extraction, .vector_labels, .media_output => error.BatchIncompatible,
        };
        if (batch_result) |items| {
            return items;
        } else |err| switch (err) {
            error.BatchIncompatible => {},
            else => return err,
        }
        return try self.produceBatchSequential(alloc, requests);
    }

    fn produceBatchReported(ptr: *anyopaque, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0) return .{
            .items = try alloc.alloc(asset_producer.ProducedItem, 0),
            .execution = inference_work.ExecutionReport.serial(0),
        };
        for (requests) |request| if (try @import("privacy/document.zig").isManaged(alloc, request.config_json)) {
            return self.producePrivacyBatchReported(alloc, requests);
        };
        const first_type = requests[0].producer_type;
        for (requests) |request| if (request.producer_type != first_type) {
            const outputs = try self.produceBatchSequential(alloc, requests);
            return try asset_producer.producedBatchFromOutputs(
                alloc,
                requests,
                outputs,
                inference_work.ExecutionReport.fallback(requests.len, "mixed_producer_types"),
            );
        };
        if (first_type == .decision) return self.decideBatch(alloc, requests) catch |err| switch (err) {
            error.BatchIncompatible => {
                const outputs = try self.produceBatchSequential(alloc, requests);
                return asset_producer.producedBatchFromOutputs(alloc, requests, outputs, inference_work.ExecutionReport.serial(requests.len));
            },
            else => return err,
        };
        if (first_type == .reader) return self.tryReadBatchReported(alloc, requests) catch |err| switch (err) {
            error.BatchIncompatible => blk: {
                const outputs = try self.produceBatchSequential(alloc, requests);
                break :blk try asset_producer.producedBatchFromOutputs(
                    alloc,
                    requests,
                    outputs,
                    inference_work.ExecutionReport.fallback(requests.len, "batch_incompatible"),
                );
            },
            else => return err,
        };
        if (first_type == .generator) return self.tryGenerateBatchReported(alloc, requests) catch |err| switch (err) {
            error.BatchIncompatible => blk: {
                const outputs = try self.produceBatchSequential(alloc, requests);
                break :blk try asset_producer.producedBatchFromOutputs(
                    alloc,
                    requests,
                    outputs,
                    inference_work.ExecutionReport.fallback(requests.len, "capabilities_unavailable"),
                );
            },
            else => return err,
        };
        if (first_type == .extractor) return self.tryExtractBatchReported(alloc, requests) catch |err| switch (err) {
            error.BatchIncompatible => blk: {
                const outputs = try self.produceBatchSequential(alloc, requests);
                break :blk try asset_producer.producedBatchFromOutputs(
                    alloc,
                    requests,
                    outputs,
                    inference_work.ExecutionReport.fallback(requests.len, "capabilities_unavailable"),
                );
            },
            else => return err,
        };

        const mode = try batchMode(ptr, alloc, requests);
        const items = try produceBatch(self, alloc, requests);
        return try asset_producer.producedBatchFromOutputs(
            alloc,
            requests,
            items,
            switch (mode) {
                .native => inference_work.ExecutionReport.native(requests.len),
                .serial_compatibility, .none => inference_work.ExecutionReport.serial(requests.len),
            },
        );
    }

    fn produceBorrowedRasterBatchReported(
        ptr: *anyopaque,
        alloc: Allocator,
        requests: []const asset_producer.Request,
        rasters: []const readers.RasterImage,
    ) !asset_producer.ProducedBatch {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (requests.len == 0 or requests.len != rasters.len)
            return error.InvalidBorrowedRasterCardinality;
        if (!requestsShareRoute(requests)) return error.BatchIncompatible;
        for (requests) |request| {
            if (request.producer_type != .reader or request.media.len != 0)
                return error.BatchIncompatible;
            if (!request.inline_media_trusted) return error.UntrustedInlineMedia;
        }

        var cfg_parsed = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        });
        defer cfg_parsed.deinit();
        const execution_cfg = self.routedReaderConfig(cfg_parsed.value);
        if (!isLocalReaderProvider(execution_cfg.provider, execution_cfg.resolvedUrl()))
            return error.BorrowedRasterUnsupported;
        const capabilities = (try self.readerCapabilities(alloc, cfg_parsed.value)) orelse
            return error.BorrowedRasterUnsupported;
        if (!capabilities.borrowed_rasters or capabilities.result_cardinality != .one_per_item or
            !capabilities.supports(.{ .image = true })) return error.BorrowedRasterUnsupported;

        var owned_shared_prompt: ?[]u8 = null;
        defer if (owned_shared_prompt) |prompt| alloc.free(prompt);
        var shared_prompt: ?[]const u8 = cfg_parsed.value.prompt;
        for (requests, 0..) |request, i| {
            var source = try parseReaderSourceWithMetadataOnly(
                alloc,
                request.source_text,
                request.source_parts_json,
                true,
            );
            defer source.deinit(alloc);
            const effective_prompt = source.prompt orelse cfg_parsed.value.prompt;
            if (i == 0) {
                if (source.prompt) |prompt| {
                    owned_shared_prompt = try alloc.dupe(u8, prompt);
                    shared_prompt = owned_shared_prompt;
                }
            } else if (!optionalStringsEqual(shared_prompt, effective_prompt)) {
                return error.BatchIncompatible;
            }
        }

        var batch = try self.readRasterImagesWithConfigReported(alloc, execution_cfg, .{
            .images = rasters,
            .prompt = shared_prompt,
            .max_tokens = execution_cfg.max_tokens,
            .source_fingerprint = requests[0].source_fingerprint,
            .max_response_bytes = self.responseLimitForTask(.reader, requests.len),
        });
        defer batch.deinit(alloc);
        if (batch.items.len != requests.len) return error.InvalidReaderResponse;
        try batch.execution.validate(batch.items.len);

        for (batch.items, rasters) |result, raster| {
            if (!readerResultMatchesRasterIdentity(result, raster))
                return error.InvalidReaderResponseIdentity;
        }
        const execution = inference_work.ExecutionReport{
            .requested_items = batch.execution.requested_items,
            .native_items = batch.execution.native_items,
            .serial_items = batch.execution.serial_items,
            .fallback_items = batch.execution.fallback_items,
            .native_batches = batch.execution.native_batches,
            .fallback_reason = batch.execution.fallback_reason,
        };
        return encodeReaderPageBatch(alloc, requests, batch.items, execution);
    }

    fn produceCopyBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        _ = self;
        const out = try alloc.alloc([]u8, requests.len);
        errdefer {
            for (out) |item| {
                if (item.len > 0) alloc.free(item);
            }
            alloc.free(out);
        }
        for (out) |*item| item.* = "";
        for (requests, 0..) |request, i| {
            out[i] = try alloc.dupe(u8, request.source_text);
        }
        return out;
    }

    fn produceBatchSequential(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        const out = try alloc.alloc([]u8, requests.len);
        errdefer {
            for (out) |item| {
                if (item.len > 0) alloc.free(item);
            }
            alloc.free(out);
        }
        for (out) |*item| item.* = "";
        for (requests, 0..) |request, i| {
            try self.execution.check(platform.time.monotonicNs());
            out[i] = try self.produceOne(alloc, request);
        }
        return out;
    }

    /// Execute independent remote items through a bounded ordered window. Task
    /// outputs use the process thread-safe allocator while workers are active,
    /// then transfer to the caller allocator after the join. This keeps caller
    /// allocator thread-safety out of the executor contract and bounds retained
    /// response memory even when a provider route fans out across nodes.
    fn produceRemoteCompatibilityBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        return self.produceCompatibilityBatchWithWidth(alloc, requests, 8);
    }

    /// Runs `requests` one provider call at a time but up to `max_width`
    /// calls concurrently, preserving result order. Remote routes use 8;
    /// the in-process transcriber uses `local_transcriber_width`.
    fn produceCompatibilityBatchWithWidth(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request, max_width: usize) ![][]u8 {
        if (requests.len == 0) return try alloc.alloc([]u8, 0);
        if (max_width <= 1) return self.produceBatchSequential(alloc, requests);
        const io = self.execution.io orelse return self.produceBatchSequential(alloc, requests);
        const per_item_response_bytes = @max(
            @as(usize, 1),
            try self.configuredResultLimit(requests[0].producer_type, 1),
        );
        const response_budget: usize = 64 << 20;
        const width = @max(
            @as(usize, 1),
            @min(
                max_width,
                @min(requests.len, response_budget / @min(per_item_response_bytes, response_budget)),
            ),
        );

        const Task = struct {
            runtime: *Runtime,
            request: asset_producer.Request,
            output: ?[]u8 = null,
            failure: ?anyerror = null,

            fn run(task: *@This()) std.Io.Cancelable!void {
                task.runtime.execution.check(platform.time.monotonicNs()) catch |err| {
                    task.failure = err;
                    return;
                };
                task.output = task.runtime.produceOne(std.heap.smp_allocator, task.request) catch |err| {
                    task.failure = err;
                    return;
                };
                task.runtime.execution.check(platform.time.monotonicNs()) catch |err| {
                    std.heap.smp_allocator.free(task.output.?);
                    task.output = null;
                    task.failure = err;
                };
            }
        };

        const tasks = try alloc.alloc(Task, requests.len);
        defer alloc.free(tasks);
        for (tasks, requests) |*task, request| task.* = .{ .runtime = self, .request = request };
        errdefer for (tasks) |*task| if (task.output) |output| std.heap.smp_allocator.free(output);

        const out = try alloc.alloc([]u8, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |output| alloc.free(output);
            alloc.free(out);
        }

        var start: usize = 0;
        while (start < tasks.len) : (start += width) {
            const end = @min(start + width, tasks.len);
            var group: std.Io.Group = .init;
            for (tasks[start..end]) |*task| group.async(io, Task.run, .{task});
            try group.await(io);
            // A concurrent wave can exceed the inference node's admission
            // budget; such items are retried one at a time rather than
            // failing the whole batch.
            for (tasks[start..end]) |*task| {
                const failure = task.failure orelse continue;
                if (failure == error.QueueFull and task.output == null) {
                    task.failure = null;
                    try Task.run(task);
                }
            }
            for (tasks[start..end]) |task| if (task.failure) |err| return err;

            // Transfer and release this wave before admitting the next one.
            // Final caller-owned results necessarily scale with item count, but
            // the thread-safe compatibility copies stay bounded by `width`
            // instead of accumulating a second complete result set.
            for (tasks[start..end], out[start..end]) |*task, *output| {
                const temporary = task.output orelse return error.MissingAssetProducerOutput;
                output.* = try alloc.dupe(u8, temporary);
                initialized += 1;
                std.heap.smp_allocator.free(temporary);
                task.output = null;
            }
        }
        return out;
    }

    fn tryExtractBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        var batch = try self.tryExtractBatchReported(alloc, requests);
        defer batch.deinit(alloc);
        return try batch.intoOutputs(alloc);
    }

    fn tryExtractBatchReported(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        if (requests.len == 0 or !requestsShareRoute(requests)) return error.BatchIncompatible;
        if (try hasUnits(alloc, requests[0].config_json)) return error.BatchIncompatible;
        if (try generated_extractor.isGenerated(alloc, requests[0].config_json)) return self.extractGenerated(alloc, requests);
        for (requests) |request| {
            if (request.producer_type != .extractor) return error.BatchIncompatible;
            if (!std.mem.eql(u8, request.config_json, requests[0].config_json)) return error.BatchIncompatible;
        }

        var transport_arena = std.heap.ArenaAllocator.init(alloc);
        defer transport_arena.deinit();
        var connection_context: ExtractorConnectionContext = .{ .arena = transport_arena.allocator() };
        var cfg = try self.parseExtractorConfig(alloc, requests[0].config_json, &connection_context, true);
        defer cfg.deinit(alloc);
        var scoped = try ScopedExtractorTransport.init(self, connection_context.arena, connection_context.connection, cfg.url);
        defer scoped.deinit();
        const transport = scoped.view(self);
        const remote = cfg.provider == .antfly and cfg.resolvedUrl() != null;
        const local_capabilities = if (remote) null else (try self.extractorCapabilities(alloc, cfg)) orelse return error.BatchIncompatible;
        if (local_capabilities) |caps| try validateExtractorBatchCompatibility(alloc, caps, extractorAttachmentTransport(cfg), requests);
        var item_limit = if (local_capabilities) |caps| caps.batch.max_items else requests.len;
        var previous_shape: ?remote_capabilities.DiscoveryShape = null;
        const outputs = try alloc.alloc([]u8, requests.len);
        var outputs_owned = true;
        errdefer if (outputs_owned) {
            for (outputs) |output| if (output.len > 0) alloc.free(output);
            alloc.free(outputs);
        };
        for (outputs) |*output| output.* = &.{};
        var execution: inference_work.ExecutionReport = .{ .requested_items = requests.len };
        var start: usize = 0;
        while (start < requests.len) {
            var active: inference_work.InferenceCapabilities = undefined;
            const first_shape = if (remote) try producerItemDiscovery(alloc, requests[start]) else ProducerItemDiscovery{ .shape = .{ .items = 1 } };
            if (remote and (previous_shape == null or !sameDiscoveryModalities(previous_shape.?, first_shape.shape))) item_limit = requests.len;
            previous_shape = first_shape.shape;
            var end = @min(start +| item_limit, requests.len);
            if (end <= start) return error.InvalidInferenceCapabilities;
            var shape = if (remote) try extendDiscoveryShape(alloc, first_shape, requests[start + 1 .. end]) else remote_capabilities.DiscoveryShape{ .items = end - start };
            end = start + shape.items;
            while (true) {
                if (remote) {
                    shape.items = end - start;
                    active = (try self.bindExtractorWindow(alloc, &cfg, &shape, transport)) orelse return error.InvalidInferenceCapabilities;
                    if (shape.items < end - start) item_limit = @min(item_limit, shape.items);
                    end = start + shape.items;
                    item_limit = @min(item_limit, active.batch.max_items);
                } else active = local_capabilities.?;
                if (!remote and active.batch.mode == .none) return error.BatchIncompatible;
                const attachment_transport = extractorAttachmentTransport(cfg);
                const fitting = try extractorBatchEnd(alloc, active, attachment_transport, requests[0..end], start);
                if (fitting <= start) return error.InvalidInferenceCapabilities;
                if (fitting < end and remote) {
                    end = fitting;
                    continue;
                }
                end = fitting;
                if (remote and active.batch.mode != .none)
                    try validateExtractorBatchCompatibility(alloc, active, attachment_transport, requests[start..end]);
                try validateExtractorInvocation(alloc, active, attachment_transport, requests[start..end]);
                break;
            }
            const chunk_outputs = try self.tryExtractBatchChunk(alloc, requests[start..end], cfg, shape, transport);
            defer alloc.free(chunk_outputs);
            if (chunk_outputs.len != end - start) {
                for (chunk_outputs) |output| if (output.len > 0) alloc.free(output);
                return error.InvalidProducedBatchCardinality;
            }
            for (chunk_outputs, 0..) |output, i| outputs[start + i] = output;
            if (active.batch.mode == .native) {
                execution.native_batches += 1;
                execution.native_items += end - start;
            } else execution.serial_items += end - start;
            start = end;
        }
        outputs_owned = false;
        return try asset_producer.producedBatchFromOutputs(alloc, requests, outputs, execution);
    }

    fn tryExtractBatchChunk(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request, cfg: extracting.Config, discovery_shape: remote_capabilities.DiscoveryShape, transport: ExtractorTransport) ![][]u8 {
        const inputs = try alloc.alloc(extracting.Input, requests.len);
        var inputs_filled: usize = 0;
        defer {
            for (inputs[0..inputs_filled]) |input| alloc.free(input.content_json);
            alloc.free(inputs);
        }
        const input_ids = try alloc.alloc([]u8, requests.len);
        var input_ids_filled: usize = 0;
        defer {
            for (input_ids[0..input_ids_filled]) |id| alloc.free(id);
            alloc.free(input_ids);
        }
        const output_ids = try alloc.alloc([]const u8, requests.len);
        defer alloc.free(output_ids);

        var attachment_count: usize = 0;
        for (requests) |request| attachment_count = try std.math.add(usize, attachment_count, request.media.len);
        const attachments = try alloc.alloc(extracting.Attachment, attachment_count);
        defer alloc.free(attachments);
        var attachment_index: usize = 0;

        for (requests, 0..) |request, i| {
            // The wire identifier is invocation-local demultiplexing state,
            // never the caller's durable identity. Distinct documents may
            // legitimately reuse page-local item IDs such as page:000001.
            input_ids[i] = try std.fmt.allocPrint(alloc, "antfly-batch-item-{d}", .{i});
            input_ids_filled += 1;
            output_ids[i] = request.item_id;
            inputs[i] = .{
                .id = input_ids[i],
                .content_json = try extractionContentJsonAlloc(alloc, request.source_text, request.source_parts_json),
            };
            inputs_filled += 1;
            for (request.media) |media| {
                try validateEncodedMedia(media);
                attachments[attachment_index] = .{
                    .input_index = i,
                    .bytes = media.bytes,
                    .mime_type = media.mime_type,
                };
                attachment_index += 1;
            }
        }

        const extract_request = extracting.Request{
            .inputs = inputs,
            // `extracting.Request.schema_version` is `?u32`; leaving this an
            // implicit-default `cfg.schema_version` (always a concrete `u32`,
            // never itself null) would silently wrap it into `Some(1)`,
            // erasing exactly the explicit-vs-defaulted distinction
            // `schema_version_explicit` exists to preserve. `extract()`'s
            // HTTP transport (`HttpExtractorState.extract` in
            // lib/extracting/src/mod.zig) reads this same field back via
            // `req.schema_version orelse ...` to decide whether to enforce
            // the response's schema_version -- an always-concrete `Some(1)`
            // here would make that check fire unconditionally regardless of
            // whether the caller ever asked for v1, defeating the fix there.
            .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null,
            .schema_json = cfg.schema_json,
            .options_json = cfg.options_json,
            .attachments = attachments,
            .max_response_bytes = self.responseLimitForTask(.extractor, requests.len),
        };
        var response = if (isLocalExtractionProvider(cfg.provider, cfg.resolvedUrl())) blk: {
            const local = self.antfly_provider orelse return error.BatchIncompatible;
            break :blk if (local.extract_with_context) |extract_fn|
                try managed_embedder.AntflyProviderBoundary.call(
                    "extract_with_context",
                    local.boundary_dispatch,
                    extract_fn,
                    .{ local.ptr, alloc, cfg.model, extract_request, self.requestContext() },
                )
            else if (local.extract) |extract_fn|
                try managed_embedder.AntflyProviderBoundary.call(
                    "extract",
                    local.boundary_dispatch,
                    extract_fn,
                    .{ local.ptr, alloc, cfg.model, extract_request },
                )
            else
                return error.BatchIncompatible;
        } else extracting.extractWithConfigAndOptions(alloc, transport.http, cfg, extract_request, .{
            .source_table = self.execution.routing.source_table,
            .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
            .cancellation = httpx.CancellationToken.fromCallback(
                self.execution.cancellation.ptr,
                self.execution.cancellation.is_cancelled_fn,
            ),
        }) catch |err| {
            if (err == error.InferenceCapabilitiesStale)
                try self.invalidateExtractorCapabilityLease(alloc, cfg, discovery_shape, transport);
            if (err == error.InvalidExtractionResponse) return error.InvalidExtractorResponse;
            return err;
        };
        defer response.deinit();

        return try extractionResultsJsonAllocExpected(alloc, response.json, .{
            .model = cfg.model,
            .item_count = input_ids.len,
            // See the single-item extract() call site's comment: only pin
            // the response to a specific schema_version when the caller's
            // config asked for one explicitly, so a boundary model's
            // provider-side auto-upgrade to v2 is not rejected as a mismatch
            // when nothing pinned the request to v1.
            .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null,
            .max_response_bytes = extract_request.max_response_bytes,
        }, input_ids, output_ids);
    }

    fn tryGenerateBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        var batch = try self.tryGenerateBatchReported(alloc, requests);
        defer batch.deinit(alloc);
        return try batch.intoOutputs(alloc);
    }

    fn tryGenerateBatchReported(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        for (requests) |request| {
            if (request.producer_type != .generator) return error.BatchIncompatible;
            if (!std.mem.eql(u8, request.config_json, requests[0].config_json)) return error.BatchIncompatible;
            if (request.media.len > 0 and !request.inline_media_trusted) return error.UntrustedInlineMedia;
            for (request.media) |media| try validateEncodedMedia(media);
        }

        var parsed_cfg = try parseGeneratorProducerConfig(alloc, requests[0].config_json);
        defer parsed_cfg.deinit(alloc);
        try self.routeGeneratorConfig(alloc, &parsed_cfg.generator);
        if (parsed_cfg.output_schema != null) return self.generateConstrained(alloc, &parsed_cfg, requests);
        const cfg = parsed_cfg.generator;
        try generating_runtime.validateGenerationOutputTokenBudget(cfg, requests.len);
        const generation_policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
        if (generation_policy.tokens_per_minute != 0) for (requests) |request| {
            if (request.media.len > 0) return error.UnsupportedMediaTokenBudget;
            if (request.source_parts_json) |raw_parts| {
                const content_parts = try parseGeneratorContentParts(alloc, request.source_text, raw_parts, &.{}, false);
                defer freeGeneratorContentParts(alloc, content_parts);
                for (content_parts) |part| if (part != .text) return error.UnsupportedMediaTokenBudget;
            }
        };
        if (cfg.provider == .apple) {
            const outputs = try self.produceBatchSequential(alloc, requests);
            return asset_producer.producedBatchFromOutputs(alloc, requests, outputs, inference_work.ExecutionReport.serial(requests.len));
        }
        if (cfg.provider != .antfly) return error.BatchIncompatible;
        if (cfg.project_id != null or cfg.location != null or cfg.credentials_path != null) return error.BatchIncompatible;
        if (cfg.tools_json != null or cfg.tool_choice_json != null or parsed_cfg.tool_output != .content) return error.BatchIncompatible;
        if (cfg.url.len == 0) {
            const local = self.antfly_provider orelse return error.BatchIncompatible;
            if (local.generate_messages_with_attachments == null and
                local.generate_messages_with_attachments_with_context == null) return error.BatchIncompatible;
            const outputs = try self.produceBatchSequential(alloc, requests);
            return try asset_producer.producedBatchFromOutputs(
                alloc,
                requests,
                outputs,
                inference_work.ExecutionReport.serial(requests.len),
            );
        }

        var capabilities: ?inference_work.InferenceCapabilities = null;
        const batch_url = try antflyGenerateBatchUrlAlloc(alloc, cfg.url);
        defer alloc.free(batch_url);
        var secret = try common_secrets.SecretValue.initConfigOrEnv(
            alloc,
            cfg.api_key,
            "ANTFLY_INFERENCE_API_KEY",
        );
        defer secret.deinit(alloc);
        const token = try secret.resolveOwned(alloc, self.secret_store);
        defer if (token) |value| alloc.free(value);
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [4][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (token) |value| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{value});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        const auth_headers = header_storage[0..header_count];
        var quota = try generating_runtime.acquireGenerationQuota(alloc, cfg, .{
            .limits = self.limits,
        });
        defer quota.release();

        const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |item| switch (item.result) {
                .value => |value| if (value.len > 0) alloc.free(value),
                .item_error => {},
            };
            alloc.free(items);
        }
        var native_batches: usize = 0;
        var native_items: usize = 0;
        var serial_items: usize = 0;
        var rejected_items: usize = 0;
        var fallback_items: usize = 0;
        var discovery_item_limit: usize = std.math.maxInt(usize);
        var previous_shape: ?remote_capabilities.DiscoveryShape = null;
        var start: usize = 0;
        while (start < requests.len) {
            try self.execution.check(platform.time.monotonicNs());
            const first_shape = try producerItemDiscovery(alloc, requests[start]);
            if (previous_shape == null or !sameDiscoveryModalities(previous_shape.?, first_shape.shape)) {
                capabilities = null;
                discovery_item_limit = std.math.maxInt(usize);
            }
            previous_shape = first_shape.shape;
            var end = @min(start +| @min(if (capabilities) |caps| caps.batch.max_items else requests.len, discovery_item_limit), requests.len);
            if (end <= start) return error.InvalidInferenceCapabilities;
            var shape = try extendDiscoveryShape(alloc, first_shape, requests[start + 1 .. end]);
            shape.output_tokens = discoveryOutputTokens(cfg.max_tokens);
            end = start + shape.items;
            var placement: remote_capabilities.DiscoveryHeaders = .{};
            var discovery_headers: []const [2][]const u8 = undefined;
            var capability_lease: remote_capabilities.CapabilityLease = undefined;
            // A different contract may shrink the next window. Rediscover the
            // smaller invocation before using the lease; never widen a window
            // that was already scoped by the planner or a prior contract.
            while (true) {
                shape.items = end - start;
                discovery_headers = try placement.withShape(auth_headers, shape);
                capability_lease = self.capabilityCache().getOrDiscoverLeaseWithContext(
                    self.http,
                    cfg.url,
                    cfg.model,
                    .generate_batch,
                    discovery_headers,
                    self.execution.waitContext(),
                ) catch |err| {
                    if (err == error.RemoteCapabilitySelectorAbsent or err == error.RemoteCapabilityDiscoveryUnsupported)
                        return if (start == 0) error.BatchIncompatible else error.InferenceCapabilitiesStale;
                    if (err != error.InferenceDiscoveryTooManyItems or end - start <= 1) return err;
                    discovery_item_limit = (end - start) / 2;
                    end = start + discovery_item_limit;
                    continue;
                };
                const active = capability_lease.capabilities orelse return if (start == 0) error.BatchIncompatible else error.InferenceCapabilitiesStale;
                if (active.task != .generate or active.result_cardinality != .one_per_item) return error.InvalidInferenceCapabilities;
                capabilities = active;
                const fitting_end = try generatorBatchEnd(alloc, active, remoteAttachmentTransport(active, .base64_payload), requests[0..end], start);
                if (fitting_end == end) break;
                end = fitting_end;
            }
            try self.recordLeaseExecution(capability_lease);
            var execution_header_count = header_count;
            if (capability_lease.routing_token) |*value| {
                header_storage[execution_header_count] = .{ remote_capabilities.capability_token_header, value.slice() };
                execution_header_count += 1;
            }
            if (capability_lease.descriptor_revision) |*value| {
                header_storage[execution_header_count] = .{ remote_capabilities.capability_revision_header, value.slice() };
                execution_header_count += 1;
            }
            const headers = header_storage[0..execution_header_count];
            const attachment_transport = remoteAttachmentTransport(capabilities, .base64_payload);
            const chunk = requests[start..end];
            try validateGeneratorInvocation(alloc, capabilities.?, attachment_transport, chunk);
            var body = try antflyGenerateBatchRequestAlloc(alloc, cfg, chunk, attachment_transport);
            defer body.deinit(alloc);
            var request_options = httpx.RequestOptions{
                .follow_redirects = false,
                .attempt_observer = quota.limiter().observer(
                    try generating_runtime.generationOutputTokenBudget(cfg, chunk.len),
                ),
                .headers = headers,
                .timeout_ms = try self.execution.remainingTimeoutMs(
                    platform.time.monotonicNs(),
                    max_asset_provider_timeout_ms,
                ),
                .max_response_size = self.responseLimitForTask(.generator, chunk.len),
                .cancellation = httpx.CancellationToken.fromCallback(
                    self.execution.cancellation.ptr,
                    self.execution.cancellation.is_cancelled_fn,
                ),
            };
            var framed_headers: [5][2][]const u8 = undefined;
            if (attachment_transport == .segmented_framed_binary) {
                if (headers.len >= framed_headers.len) return error.InvalidGeneratorConfig;
                @memcpy(framed_headers[0..headers.len], headers);
                framed_headers[headers.len] = .{ "Content-Type", httpx.attachment_envelope.content_type };
                request_options.headers = framed_headers[0 .. headers.len + 1];
                request_options.borrowed_body_segments = body.envelope.?.segments;
            } else {
                request_options.json = body.metadata_or_json;
            }
            var resp = try self.http.post(batch_url, request_options);
            defer resp.deinit();
            if (!resp.ok()) {
                const stale_value = resp.headers.get(remote_capabilities.capability_stale_header);
                if (resp.status.code == 409 and stale_value != null and
                    std.ascii.eqlIgnoreCase(std.mem.trim(u8, stale_value.?, " \t"), "true"))
                {
                    try self.capabilityCache().invalidateLease(cfg.url, cfg.model, .generate_batch, discovery_headers, .{
                        .routing_token = capability_lease.routing_token,
                        .descriptor_revision = capability_lease.descriptor_revision,
                    });
                    return error.InferenceCapabilitiesStale;
                }
                return mapAntflyGenerateBatchStatus(resp.status.code);
            }
            const payload = resp.body orelse return error.EmptyGenerateBatchResponse;
            const chunk_response = try parseAntflyGenerateBatchResponseAlloc(alloc, payload, chunk);
            defer alloc.free(chunk_response.items);
            for (chunk_response.items) |item| {
                items[initialized] = item;
                initialized += 1;
            }
            native_batches += chunk_response.execution.native_batches;
            native_items += chunk_response.execution.native_items;
            serial_items += chunk_response.execution.serial_items;
            rejected_items += chunk_response.execution.rejected_items;
            fallback_items += chunk_response.execution.fallback_items;
            start = end;
        }
        return .{
            .items = items,
            .execution = .{
                .requested_items = requests.len,
                .native_batches = native_batches,
                .native_items = native_items,
                .serial_items = serial_items,
                .rejected_items = rejected_items,
                .fallback_items = fallback_items,
                .fallback_reason = if (fallback_items > 0) "remote_generator_fallback" else null,
            },
        };
    }

    fn mapAntflyGenerateBatchStatus(status: u16) anyerror {
        return switch (status) {
            408, 409, 425, 429 => error.GenerateBatchTransientFailure,
            else => if (status >= 500 and status <= 599) error.GenerateBatchTransientFailure else error.GenerateBatchRequestFailed,
        };
    }

    fn bindGeneratorCapabilityLease(
        self: *Runtime,
        alloc: Allocator,
        cfg: *generating_runtime.GeneratorConfig,
        shape: remote_capabilities.DiscoveryShape,
    ) !?inference_work.InferenceCapabilities {
        if (cfg.provider != .antfly or cfg.url.len == 0) return null;
        var secret = try common_secrets.SecretValue.initConfigOrEnv(
            alloc,
            cfg.api_key,
            "ANTFLY_INFERENCE_API_KEY",
        );
        defer secret.deinit(alloc);
        const secret_value = try secret.resolveOwned(alloc, self.secret_store);
        defer if (secret_value) |value| alloc.free(value);
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (secret_value) |value| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{value});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const headers = try placement.withShape(header_storage[0..header_count], shape);
        const lease = try self.capabilityCache().getOrDiscoverLeaseWithContext(
            self.http,
            cfg.url,
            cfg.model,
            .generate,
            headers,
            self.execution.waitContext(),
        );
        try replaceCapabilityLeaseFields(alloc, cfg, lease);
        try self.recordLeaseExecution(lease);
        return lease.capabilities;
    }

    fn invalidateGeneratorCapabilityLease(
        self: *Runtime,
        alloc: Allocator,
        cfg: generating_runtime.GeneratorConfig,
        shape: remote_capabilities.DiscoveryShape,
    ) !void {
        if (cfg.provider != .antfly or cfg.url.len == 0) return;
        var secret = try common_secrets.SecretValue.initConfigOrEnv(
            alloc,
            cfg.api_key,
            "ANTFLY_INFERENCE_API_KEY",
        );
        defer secret.deinit(alloc);
        const secret_value = try secret.resolveOwned(alloc, self.secret_store);
        defer if (secret_value) |value| alloc.free(value);
        var auth_value: ?[]u8 = null;
        defer if (auth_value) |value| alloc.free(value);
        var header_storage: [2][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (secret_value) |value| {
            auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{value});
            header_storage[header_count] = .{ "Authorization", auth_value.? };
            header_count += 1;
        }
        header_count = try self.execution.routing.appendHeaders(&header_storage, header_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const headers = try placement.withShape(header_storage[0..header_count], shape);
        try self.capabilityCache().invalidateLease(cfg.url, cfg.model, .generate, headers, try remote_capabilities.LeaseIdentity.init(cfg.capability_token, cfg.capability_revision));
    }

    fn tryTranscribeBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        for (requests) |request| {
            if (request.producer_type != .transcriber) return error.BatchIncompatible;
            if (!std.mem.eql(u8, request.config_json, requests[0].config_json)) return error.BatchIncompatible;
        }

        var cfg_parsed = try parseTranscriberConfigAlloc(alloc, requests[0].config_json);
        defer cfg_parsed.deinit();
        // Transport features are route-leased runtime facts, never trusted
        // from durable user configuration.
        cfg_parsed.value.framed_attachments = false;
        cfg_parsed.value = self.routedTranscriberConfig(cfg_parsed.value);
        if (cfg_parsed.value.provider == .apple) return self.produceBatchSequential(alloc, requests);
        if (cfg_parsed.value.model) |model| if ((try inference_config.InferenceModelReference.parse(model)) != null)
            return self.produceRemoteCompatibilityBatch(alloc, requests);
        if (!isLocalTranscriberProvider(cfg_parsed.value.provider, cfg_parsed.value.resolvedUrl()))
            return self.produceRemoteCompatibilityBatch(alloc, requests);
        const model = requiredAntflyTranscriberModel(cfg_parsed.value) catch return error.BatchIncompatible;
        const local = self.antfly_provider orelse return error.BatchIncompatible;
        // Each recording is one provider call; overlap a bounded number of
        // them so one recording's decode and feature work runs while the
        // model is busy with another.
        if (self.local_transcriber_width > 1 and self.execution.io != null and requests.len > 1) {
            return self.produceCompatibilityBatchWithWidth(alloc, requests, self.local_transcriber_width);
        }

        const out = try alloc.alloc([]u8, requests.len);
        errdefer {
            for (out) |item| {
                if (item.len > 0) alloc.free(item);
            }
            alloc.free(out);
        }
        for (out) |*item| item.* = "";
        for (requests, 0..) |request, i| {
            const inline_audio = try localTranscriberSourceAlloc(alloc, request, cfg_parsed.value.max_download_bytes);
            defer if (inline_audio) |uri| alloc.free(uri);
            const transcribe_request = transcribing.Request{
                .url = inline_audio orelse request.source_text,
                .language = cfg_parsed.value.language_code,
                .timestamps = cfg_parsed.value.timestamps orelse true,
                .diarization = transcribing.configDiarization(cfg_parsed.value),
            };
            var result = if (local.transcribe_audio_with_context) |transcribe_audio|
                try managed_embedder.AntflyProviderBoundary.call(
                    "transcribe_audio_with_context",
                    local.boundary_dispatch,
                    transcribe_audio,
                    .{ local.ptr, alloc, model, transcribe_request, self.requestContext() },
                )
            else if (local.transcribe_audio) |transcribe_audio|
                try managed_embedder.AntflyProviderBoundary.call(
                    "transcribe_audio",
                    local.boundary_dispatch,
                    transcribe_audio,
                    .{ local.ptr, alloc, model, transcribe_request },
                )
            else
                return error.BatchIncompatible;
            defer transcribing.deinitResponse(alloc, &result);
            try transcribing.requireComplete(result);

            // Diarized transcripts keep their speaker turns in the text
            // form too (`SPEAKER_00: ...` lines); JSON carries them as fields.
            out[i] = if (isJsonContentType(request.content_type))
                try std.json.Stringify.valueAlloc(alloc, result, .{})
            else
                try transcribing.speakerAttributedTextAlloc(alloc, &result);
        }
        return out;
    }

    fn tryReadBatch(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) ![][]u8 {
        var batch = try self.tryReadBatchReported(alloc, requests);
        defer batch.deinit(alloc);
        return try batch.intoOutputs(alloc);
    }

    fn tryReadBatchReported(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        const uses_encoded_media = requests[0].media.len > 0;
        for (requests) |request| {
            if (request.producer_type != .reader) return error.BatchIncompatible;
            if (!std.mem.eql(u8, request.config_json, requests[0].config_json)) return error.BatchIncompatible;
            // Never collapse external and internally generated media into one
            // request: trust is intentionally carried at the request boundary.
            if (request.inline_media_trusted != requests[0].inline_media_trusted) return error.BatchIncompatible;
            if ((request.media.len > 0) != uses_encoded_media) return error.BatchIncompatible;
        }
        if (uses_encoded_media and !requests[0].inline_media_trusted) return error.UntrustedInlineMedia;

        var cfg_parsed = try record_reader.parseFromSlice(readers.Config, alloc, requests[0].config_json, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        });
        defer cfg_parsed.deinit();
        // The Antfly reader contract returns one independently addressable
        // result per input image. OpenAI and Vertex accept multiple images in
        // one prompt, but produce one response for the prompt as a whole, so
        // flattening requests across those providers loses the request/result
        // boundary. Let the generic batch path execute them sequentially.
        const qualified = if (cfg_parsed.value.model) |model| (try inference_config.InferenceModelReference.parse(model)) != null else false;
        const routed_reader = self.routedReaderConfig(cfg_parsed.value);
        const local_reader = !qualified and isLocalReaderProvider(routed_reader.provider, routed_reader.resolvedUrl());
        if (!local_reader and routed_reader.provider != .antfly) return error.BatchIncompatible;
        const capabilities = if (local_reader) (try self.readerCapabilities(alloc, cfg_parsed.value)) orelse return error.BatchIncompatible else null;
        if (capabilities) |caps| {
            if (caps.batch.mode == .none or caps.result_cardinality != .one_per_item or !caps.supports(.{ .image = true })) return error.BatchIncompatible;
        }
        const sources = try alloc.alloc(ReaderSource, requests.len);
        var sources_filled: usize = 0;
        defer {
            for (sources[0..sources_filled]) |*source| source.deinit(alloc);
            alloc.free(sources);
        }
        const image_counts = try alloc.alloc(usize, requests.len);
        defer alloc.free(image_counts);
        var flat_images = std.ArrayListUnmanaged([]const u8).empty;
        defer flat_images.deinit(alloc);
        var flat_encoded = std.ArrayListUnmanaged(readers.EncodedImage).empty;
        defer flat_encoded.deinit(alloc);
        var flat_source_fingerprints = std.ArrayListUnmanaged(?[]const u8).empty;
        defer flat_source_fingerprints.deinit(alloc);

        var shared_prompt: ?[]const u8 = cfg_parsed.value.prompt;
        for (requests, 0..) |request, i| {
            sources[i] = try parseReaderSourceWithMetadataOnly(
                alloc,
                request.source_text,
                request.source_parts_json,
                request.media.len > 0,
            );
            sources_filled += 1;
            if (request.reader_task != requests[0].reader_task) return error.BatchIncompatible;
            const effective_prompt = sources[i].prompt orelse cfg_parsed.value.prompt;
            if (!optionalStringsEqual(shared_prompt, effective_prompt)) {
                if (i == 0) shared_prompt = effective_prompt else return error.BatchIncompatible;
            }
            if (uses_encoded_media) {
                image_counts[i] = request.media.len;
                for (request.media) |media| {
                    try flat_encoded.append(alloc, .{
                        .bytes = media.bytes,
                        .mime_type = media.mime_type,
                        .item_id = request.item_id,
                        .source_fingerprint = request.source_fingerprint,
                        .page_number = request.page_number,
                    });
                    try flat_source_fingerprints.append(alloc, request.source_fingerprint);
                }
            } else {
                image_counts[i] = sources[i].images.len;
                try flat_images.appendSlice(alloc, sources[i].images);
                for (sources[i].images) |_| try flat_source_fingerprints.append(alloc, request.source_fingerprint);
            }
            // ProducedBatch is one typed result and one execution item per
            // outer request. A multi-image prompt is a single request whose
            // nested reader result has different cardinality, so it must stay
            // on the compatibility path instead of being flattened into an
            // ambiguous cross-request execution report. PDF preparation emits
            // one page image per request and retains native batching here.
            if (image_counts[i] != 1) return error.BatchIncompatible;
        }
        const total_images = if (uses_encoded_media) flat_encoded.items.len else flat_images.items.len;
        if (total_images == 0) return error.BatchIncompatible;
        std.debug.assert(flat_source_fingerprints.items.len == total_images);

        const results = try alloc.alloc(readers.Result, total_images);
        var results_filled: usize = 0;
        var reader_execution = inference_work.ExecutionReport{};
        var results_errdefer_active = true;
        errdefer if (results_errdefer_active) {
            for (results[0..results_filled]) |*result| readers.deinitResult(alloc, result);
            alloc.free(results);
        };
        var image_offset: usize = 0;
        var reader_chunk_max_images = if (local_reader)
            @min(localReaderBatchMaxImages(), capabilities.?.batch.max_items)
        else
            total_images;
        var remaining_response_bytes = self.responseLimitForTask(.reader, total_images);
        while (image_offset < total_images) {
            if (remaining_response_bytes == 0) return error.ResponseTooLarge;
            // Encoded images carry identity per item, so compatible pages from
            // different documents may share a model batch without losing
            // attribution. URL-only inputs retain the conservative legacy
            // source boundary until their transport also carries per-item
            // identity.
            const image_end = if (uses_encoded_media and local_reader)
                try encodedReaderBatchEnd(
                    flat_encoded.items,
                    image_offset,
                    capabilities.?.batch,
                    .borrowed_binary,
                )
            else if (local_reader)
                readerBatchEnd(flat_source_fingerprints.items, image_offset, reader_chunk_max_images)
            else
                @min(image_offset +| reader_chunk_max_images, total_images);
            var chunk_fingerprint_buffer: [32]u8 = undefined;
            const chunk_source_fingerprint = readerBatchSourceFingerprint(
                flat_source_fingerprints.items[image_offset..image_end],
                &chunk_fingerprint_buffer,
            );
            var chunk_batch = (if (uses_encoded_media)
                self.readReaderWindow(alloc, cfg_parsed.value, readers.EncodedRequest{
                    .images = flat_encoded.items[image_offset..image_end],
                    .require_batch_contract = true,
                    .allow_incomplete = true,
                    .task = if (requests[0].reader_task == .detect) .detect else .read,
                    .prompt = shared_prompt,
                    .max_tokens = cfg_parsed.value.max_tokens,
                    .source_fingerprint = chunk_source_fingerprint,
                    .max_response_bytes = @min(remaining_response_bytes, self.responseLimitForTask(.reader, image_end - image_offset)),
                }, readEncodedImagesWithConfigReported)
            else
                self.readReaderWindow(alloc, cfg_parsed.value, readers.Request{
                    .images = flat_images.items[image_offset..image_end],
                    .require_batch_contract = true,
                    .task = if (requests[0].reader_task == .detect) .detect else .read,
                    .prompt = shared_prompt,
                    .max_tokens = cfg_parsed.value.max_tokens,
                    .inline_content_trust = if (requests[0].inline_media_trusted) .trusted_internal else .untrusted,
                    .source_fingerprint = chunk_source_fingerprint,
                    .max_response_bytes = @min(remaining_response_bytes, self.responseLimitForTask(.reader, image_end - image_offset)),
                }, readImagesWithConfigReported)) catch |err| {
                const attempted = image_end - image_offset;
                if (local_reader) return err;
                reader_chunk_max_images = smallerReaderWindow(err, attempted) orelse return err;
                continue;
            };
            const charged = chunk_batch.responseBytes();
            if (charged > remaining_response_bytes) {
                chunk_batch.deinit(alloc);
                return error.ResponseTooLarge;
            }
            remaining_response_bytes -= charged;
            const chunk_results = chunk_batch.items;
            if (chunk_results.len != image_end - image_offset) {
                for (chunk_results) |*result| readers.deinitResult(alloc, result);
                alloc.free(chunk_results);
                return error.InvalidReaderResponse;
            }
            chunk_batch.execution.validate(chunk_results.len) catch {
                for (chunk_results) |*result| readers.deinitResult(alloc, result);
                alloc.free(chunk_results);
                return error.InvalidReadExecutionReport;
            };
            mergeReaderExecution(&reader_execution, chunk_batch.execution) catch |err| {
                for (chunk_results) |*result| readers.deinitResult(alloc, result);
                alloc.free(chunk_results);
                return err;
            };
            for (chunk_results, 0..) |result, j| {
                if (uses_encoded_media and !readerResultMatchesImageIdentity(result, flat_encoded.items[image_offset + j])) {
                    for (chunk_results) |*item| readers.deinitResult(alloc, item);
                    alloc.free(chunk_results);
                    return error.InvalidReaderResponseIdentity;
                }
                results[image_offset + j] = result;
            }
            results_filled += chunk_results.len;
            alloc.free(chunk_results);
            image_offset = image_end;
        }
        results_errdefer_active = false;
        defer {
            for (results) |*result| readers.deinitResult(alloc, result);
            alloc.free(results);
        }

        return encodeReaderPageBatch(alloc, requests, results, reader_execution);
    }

    fn proxyDecisionRevisionCapabilities(self: *Runtime, a: Allocator, raw: std.json.Value) !?inference_work.InferenceCapabilities {
        const probe = try @import("antfly_resolver").adjudication.Config.parseRevisionRequest(a, raw);
        // This native route exposes a single leaf revision. Composite routes
        // require an authoritative host verifier of the complete dependency set.
        if (probe.version != 1) return error.CapabilityDiscoveryUnavailable;
        const original = try @import("functions/materialization.zig").parse(a, probe.specification);
        defer original.deinit();
        const cfg = original.value.decider;
        if (cfg.provider != .antfly or cfg.decision_method != .typed or !std.mem.eql(u8, cfg.model, probe.model)) return error.CapabilityDiscoveryUnavailable;
        // Match the Decisions executor's route, not generation availability.
        // A local generator callback is not proof that Decisions ran locally.
        if (cfg.url.len == 0) if (self.antfly_provider) |local| if (local.decide_json != null)
            return self.linkedModelCapabilities(a, local, probe.model, .generate);
        // Public gateway aliases and HTTP task routes do not expose an
        // authoritative execution-revision contract here. A /generate lookup
        // on the old leaf is not proof of the current Decisions route, even
        // when unqualified alias and leaf names happen to be equal.
        return error.CapabilityDiscoveryUnavailable;
    }

    fn constrainedProducerCapabilities(self: *Runtime, a: Allocator, generator: *generating_runtime.GeneratorConfig, output: constrained.Output, probabilities: ?constrained.Probabilities, batch: constrained.Batch, task: inference_work.Task, scoped_http: ?*httpx.Client) !inference_work.InferenceCapabilities {
        var engine = self.constrainedRuntimeWithHttp(scoped_http);
        const resolved = try engine.capabilities(a, generator);
        _ = try resolved.select(output, probabilities);
        const revision: ?[32]u8 = if (resolved.model_revision) |value| blk: {
            var digest: [32]u8 = undefined;
            // Execution reports this same 32-byte identity as lowercase hex.
            // Decode it; hashing the hex would invalidate every unchanged receipt.
            if (value.len != 64) return error.InvalidInferenceCapabilities;
            _ = std.fmt.hexToBytes(&digest, value) catch return error.InvalidInferenceCapabilities;
            break :blk digest;
        } else null;
        return .{ .model_revision = revision, .task = task, .input_modalities = .{ .text = true }, .input_granularity = .chunk, .output = if (task == .extract) .extraction else .generated_text, .batch = .{ .mode = if (batch.max_items_per_call > 1) .native else .serial_compatibility, .preferred_items = batch.max_items_per_call, .max_items = batch.max_items_per_call, .per_item_failures = true } };
    }

    fn constrainedRuntime(self: *Runtime) constrained_runtime.Runtime {
        return .{ .http = self.http, .cache = self.capabilityCache(), .options = .{
            .antfly_provider = self.antfly_provider,
            .secret_store = self.secret_store,
            .max_response_bytes = self.max_provider_response_bytes,
            .source_table = self.execution.routing.source_table,
            .execution = self.execution,
            .request_context = self.requestContext(),
            .provider_runtime = self.provider_runtime,
            .limits = self.limits,
        } };
    }

    fn constrainedRuntimeWithHttp(self: *Runtime, scoped_http: ?*httpx.Client) constrained_runtime.Runtime {
        var engine = self.constrainedRuntime();
        if (scoped_http) |client| {
            engine.http = client;
            engine.options.execution.http_client = client;
        }
        return engine;
    }

    fn generateConstrained(self: *Runtime, alloc: Allocator, parsed: *GeneratorProducerConfig, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var cfg = try parsed.generator.clone(a);
        const connection = try self.resolveGeneratorConnection(a, &cfg, .generate);
        var scoped_http = try self.inferenceConnectionHttp(a, connection, cfg.url, .generate);
        defer if (scoped_http) |*client| client.deinit();
        var engine = self.constrainedRuntimeWithHttp(if (scoped_http) |*client| client else null);
        const caps = try engine.capabilitiesForMedia(a, &cfg, false);
        const mode = try caps.select(parsed.output, null);
        const inputs = try a.alloc([]const u8, requests.len);
        for (requests, inputs) |request, *input| {
            if (request.media.len > 0) return error.UnsupportedConstrainedMedia;
            input.* = request.source_text;
        }
        const result = try engine.execute(a, cfg, mode, parsed.output_schema.?, parsed.instructions, parsed.batch, inputs);
        const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |item| if (item.result == .value) alloc.free(item.result.value);
            alloc.free(items);
        }
        for (items, requests, result.values, result.failures) |*item, request, value, failure| {
            item.* = .{ .identity = .{ .item_id = request.item_id, .source_fingerprint = request.source_fingerprint, .page_number = request.page_number }, .result = if (value) |output| .{ .value = try @import("antfly-json").stringifyValueAlloc(alloc, output) } else .{ .item_error = .{ .cause = failure orelse error.InvalidConstrainedOutput, .code = .generation_failed } } };
            initialized += 1;
        }
        return .{ .items = items, .execution = constrainedExecution(result.execution, requests.len) };
    }

    fn generate(self: *Runtime, alloc: Allocator, request: asset_producer.Request) anyerror![]u8 {
        var parsed_cfg = try parseGeneratorProducerConfig(alloc, request.config_json);
        defer parsed_cfg.deinit(alloc);
        try self.routeGeneratorConfig(alloc, &parsed_cfg.generator);
        if (parsed_cfg.output_schema != null) {
            var batch_result = try self.generateConstrained(alloc, &parsed_cfg, &.{request});
            defer batch_result.deinit(alloc);
            const outputs = try batch_result.intoOutputs(alloc);
            defer alloc.free(outputs);
            return outputs[0];
        }
        var cfg = parsed_cfg.generator;
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        const connection = try self.resolveGeneratorConnection(connection_arena.allocator(), &cfg, .generate);
        var scoped_http = try self.inferenceConnectionHttp(connection_arena.allocator(), connection, cfg.url, .generate);
        defer if (scoped_http) |*client| client.deinit();
        const provider_http = if (scoped_http) |*client| client else self.http;
        var execution = self.execution;
        if (scoped_http != null) execution.http_client = provider_http;
        if (request.media.len > 0 and !request.inline_media_trusted) return error.UntrustedInlineMedia;
        for (request.media) |media| try validateEncodedMedia(media);

        // A singleton borrowed-media request must use the same transport as
        // its memory plan, not expand back into data URIs on a serial path.
        if (request.media.len > 0 and cfg.provider == .antfly and cfg.url.len > 0 and
            self.canGenerateBatchWithConfig(parsed_cfg, &.{request}))
        {
            if (try self.generatorCapabilities(alloc, cfg, &.{request}) != null) {
                const outputs = try self.tryGenerateBatch(alloc, &.{request});
                defer alloc.free(outputs);
                return outputs[0];
            }
        }

        const local_attachments = !request.require_complete_generation and cfg.provider == .antfly and cfg.url.len == 0 and
            self.antfly_provider != null and
            (self.antfly_provider.?.generate_messages_with_attachments_with_context != null or
                self.antfly_provider.?.generate_messages_with_attachments != null) and
            request.media.len > 0;
        var parts: ?[]generating_runtime.ContentPart = null;
        defer if (parts) |items| freeGeneratorContentParts(alloc, items);
        const content: generating_runtime.ChatMessageContent = if (request.source_parts_json != null or request.media.len > 0) blk: {
            const raw_parts = request.source_parts_json orelse "[]";
            parts = try parseGeneratorContentParts(alloc, request.source_text, raw_parts, request.media, !local_attachments);
            break :blk .{ .parts = parts.? };
        } else .{ .text = request.source_text };
        const messages = [_]generating_runtime.ChatMessage{.{ .role = .user, .content = content }};
        try generating_runtime.validateGenerationMessagesTokenBudget(cfg, &messages);
        if (local_attachments) {
            if ((try provider_limits.Policy.fromConfig(cfg.rate_limit)).enabled())
                return error.UnsupportedLocalRateLimit;
            const local = self.antfly_provider.?;
            const capabilities = (try self.linkedModelCapabilities(alloc, local, cfg.model, .generate)) orelse
                return error.InvalidInferenceCapabilities;
            if (self.model_execution_identity) |identity| {
                if (immutableAntflyModel(cfg.model) and capabilities.model_revision != null)
                    try identity.record(capabilities.model_revision)
                else
                    try identity.recordSelector(capabilities.model_revision orelse capabilities.observed_model_revision);
            }
            var encoded_bytes: usize = 0;
            var modalities = inference_work.Modalities{ .text = true };
            for (request.media) |media| {
                try capabilities.validateMimeType(media.mime_type);
                encoded_bytes = std.math.add(usize, encoded_bytes, media.bytes.len) catch
                    return error.InferenceEncodedBytesExceeded;
                mergeInferenceModalities(&modalities, try modalityForGeneratorMime(media.mime_type));
            }
            try capabilities.validateInvocation(.generate, .{
                .item_count = 1,
                .modalities = modalities,
                .encoded_media_bytes = encoded_bytes,
                .max_media_parts_per_item = request.media.len,
            });
            const attachments = try alloc.alloc(inference_work.Attachment, request.media.len);
            defer alloc.free(attachments);
            for (request.media, 0..) |media, i| attachments[i] = .{
                .bytes = media.bytes,
                .content_type = media.mime_type,
                .identity = .{
                    .item_id = request.item_id,
                    .source_fingerprint = request.source_fingerprint,
                    .page_number = request.page_number,
                },
            };
            const result = if (local.generate_messages_with_attachments_with_context) |generate_fn|
                try managed_embedder.AntflyProviderBoundary.call(
                    "generate_messages_with_attachments_with_context",
                    local.boundary_dispatch,
                    generate_fn,
                    .{ local.ptr, alloc, cfg.model, &messages, attachments, self.requestContext() },
                )
            else
                try managed_embedder.AntflyProviderBoundary.call(
                    "generate_messages_with_attachments",
                    local.boundary_dispatch,
                    local.generate_messages_with_attachments.?,
                    .{ local.ptr, alloc, cfg.model, &messages, attachments },
                );
            return result;
        }
        const discovery_shape: remote_capabilities.DiscoveryShape = .{
            .items = 1,
            .media = remote_capabilities.generationHasMedia(&messages),
            .modalities = remote_capabilities.generationModalities(&messages),
            .output_tokens = discoveryOutputTokens(cfg.max_tokens),
        };
        if (cfg.provider == .antfly and cfg.url.len > 0) {
            const capabilities = (try self.bindGeneratorCapabilityLease(alloc, &cfg, discovery_shape)) orelse
                return error.InvalidInferenceCapabilities;
            try validateGeneratorInvocation(alloc, capabilities, .base64_payload, &.{request});
            parsed_cfg.generator.capability_token = cfg.capability_token;
            parsed_cfg.generator.capability_revision = cfg.capability_revision;
        }
        const link = generating_runtime.ChainLink{ .generator = cfg };
        var result = generating_runtime.executeChainWithOptions(alloc, provider_http, &.{link}, .{
            .require_completion = request.require_complete_generation,
            .antfly_provider = self.antfly_provider,
            .secret_store = self.secret_store,
            .max_response_bytes = self.responseLimitForTask(.generator, 1),
            .source_table = self.execution.routing.source_table,
            .execution = execution,
            .request_context = self.requestContext(),
            .provider_runtime = self.provider_runtime,
            .limits = self.limits,
        }, &messages) catch |err| {
            if (err == error.InferenceCapabilitiesStale)
                try self.invalidateGeneratorCapabilityLease(alloc, cfg, discovery_shape);
            return err;
        };
        defer result.deinit();
        if (parsed_cfg.tool_output == .arguments) {
            return try toolCallArgumentsOutputAlloc(alloc, result.tool_calls, parsed_cfg.tool_name);
        }
        return try alloc.dupe(u8, result.content);
    }

    fn documentCall(self: *Runtime, a: Allocator, model: []const u8, endpoint: ?[]const u8, api_key: ?[]const u8, bytes: []const u8, is_extract: bool, scoped_http: ?*httpx.Client) ![]u8 {
        const http = scoped_http orelse self.http;
        const binding = try self.document_checkpoints.?.bind(a, bytes, is_extract);
        defer binding.view().release();
        var client = try readers.document_rpc.Client.initBound(a, binding.view(), self.execution.io orelse http.io);
        defer client.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const record = try client.store().load(arena.allocator(), client.id, client.owner);
        if (record.state == .succeeded) return client.store().read(a, record.result orelse return error.InvalidDocumentCheckpoint, self.responseLimitForTask(if (is_extract) .extractor else .reader, 1));
        var context = self.requestContext();
        context.document_store = binding.view();
        const local = self.antfly_provider;
        const resolved = self.execution.resolveAntflyEndpoint(endpoint, local != null and local.?.document_json != null);
        if (resolved == null) {
            const provider = local orelse return error.UnsupportedReadProvider;
            const invoke = provider.document_json orelse return error.UnsupportedVersion;
            return managed_embedder.AntflyProviderBoundary.call("document_json", provider.boundary_dispatch, invoke, .{ provider.ptr, a, bytes, is_extract, context });
        }
        const protocol = readers.document_stream;
        const url = try documentExecuteUrl(a, resolved.?, is_extract);
        defer a.free(url);
        const budget = std.fmt.allocPrint(a, "{d}", .{record.limits.tokens -| record.used.tokens}) catch return error.OutOfMemory;
        defer a.free(budget);
        var headers: [8][2][]const u8 = undefined;
        headers[0] = .{ "Content-Type", protocol.content_type };
        headers[1] = .{ "X-Antfly-Document-Model", model };
        headers[2] = .{ "X-Antfly-Document-Token-Budget", budget };
        var count: usize = 3;
        count = try self.execution.routing.appendHeaders(&headers, count);
        var secret = try common_secrets.SecretValue.initConfigOrEnv(a, api_key, "ANTFLY_API_KEY");
        defer secret.deinit(a);
        const resolved_key = if (scoped_http == null) try secret.resolveOwned(a, self.secret_store) else null;
        defer if (resolved_key) |key| a.free(key);
        const authorization = if (resolved_key orelse (if (scoped_http != null) api_key else null)) |key| try std.fmt.allocPrint(a, "Bearer {s}", .{key}) else null;
        defer if (authorization) |value| a.free(value);
        if (authorization) |value| {
            headers[count] = .{ "Authorization", value };
            count += 1;
        }
        var transport = try protocol.Owner.init(a, http.io, binding.view(), bytes);
        defer transport.deinit();
        transport.retry_after_ms = self.retry_after_ms;
        var response = http.requestToWriter(.POST, url, .{
            .headers = headers[0..count],
            .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
            .response_reserve_ms = 2000,
            .body_stream = transport.upload.stream(),
            .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
            .cancellation = httpx.CancellationToken.fromCallback(self.execution.cancellation.ptr, self.execution.cancellation.is_cancelled_fn),
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        }, &transport, null, null) catch |err| {
            // The framed owner rejects non-protocol replies at response start.
            // Its observed HTTP status still identifies a terminal provider
            // rejection independently of the missing framed final.
            if ((err == error.DocumentStorageNotConfigured or err == error.InferenceTransportUnavailable) and
                transport.status != 0 and (transport.status < 200 or transport.status >= 300)) return documentRemoteStatus(transport.status);
            return readers.document_failure.readTransportError(err);
        };
        defer response.deinit();
        // A deadline can arrive before the duplex RPC opens. Parse the
        // bounded HTTP envelope only after receiving it completely.
        if (readers.document_failure.readTimeout(a, transport.status, transport.refusal_body.items)) |cause| {
            if (cause == error.ReadModelLoadTimeout) readers.recordAdmissionRetryAfter(response, transport.io, self.retry_after_ms);
            return cause;
        }
        if (transport.capacityRefused(self.retry_after_ms)) {
            readers.recordAdmissionRetryAfter(response, transport.io, self.retry_after_ms);
            return error.InferenceCapacityUnavailable;
        }
        // A rejected HTTP request has no framed final. Preserve its status
        // instead of retrying authentication/model errors as transport loss.
        if (response.status.code < 200 or response.status.code >= 300) return documentRemoteStatus(response.status.code);
        const final = transport.final orelse return error.InferenceTransportUnavailable;
        if (!transport.parser.complete()) return error.InvalidDocumentCheckpoint;
        if (final.header.code < 200 or final.header.code >= 300) return documentRemoteError(a, final.header.code, final.body(), self.retry_after_ms);
        if (final.body().len > self.responseLimitForTask(if (is_extract) .extractor else .reader, 1)) return error.ResponseTooLarge;
        return a.dupe(u8, final.body());
    }
    fn readDocumentDurably(self: *Runtime, a: Allocator, request: asset_producer.Request) !?[]u8 {
        var parsed = try record_reader.parseFromSlice(readers.Config, a, request.config_json, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.provider != .antfly or request.media.len != 0) return null;
        const qualified = if (parsed.value.model) |model| (try inference_config.InferenceModelReference.parse(model)) != null else false;
        var resolved = if (qualified)
            try self.resolveReaderConfig(a, parsed.value)
        else
            ResolvedReaderConfig{ .config = parsed.value };
        defer resolved.deinit(a);
        const cfg = resolved.config;
        var connection_arena = std.heap.ArenaAllocator.init(a);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved.connection, resolved.endpoint orelse "", .read);
        defer if (scoped) |*remote| remote.deinit();
        // Explicit document inputs preserve format, page selection and provenance.
        // Otherwise retain the established image-source parser and wire form.
        const input = try self.documentReadBody(a, request, cfg);
        const body = input.body;
        defer a.free(body);
        const result = try self.documentCall(a, cfg.model orelse return error.InvalidReaderConfig, cfg.resolvedUrl(), cfg.api_key, body, false, if (scoped) |*remote| remote else null);
        defer a.free(result);
        const items = if (input.images)
            try readers.documentResults(a, result)
        else
            try readers.checkedDocumentResults(a, result, @import("antfly_documents").tabular.validateReadPage);
        defer {
            for (items) |*item| readers.deinitResult(a, item);
            a.free(items);
        }
        if (input.images) return try encodeImageResults(a, .read, request.content_type, items);
        return try encodeReaderResults(a, request.content_type, items);
    }
    const ReadBody = struct { body: []u8, images: bool = false };
    fn documentReadBody(self: *Runtime, a: Allocator, request: asset_producer.Request, cfg: readers.Config) !ReadBody {
        if (request.source_parts_json) |parts| {
            var parsed = try std.json.parseFromSlice(std.json.Value, a, parts, .{ .parse_numbers = false });
            defer parsed.deinit();
            const value = parsed.value;
            if (value == .object) if (value.object.get("documents")) |documents| return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .model = cfg.model, .documents = documents, .prompt = cfg.prompt, .max_tokens = cfg.max_tokens }, .{ .emit_null_optional_fields = false }) };
            if (try @import("reader_source.zig").parsePartsValue(a, value, false)) |selected| {
                var source = selected;
                defer source.deinit(a);
                return .{ .body = try self.documentImageBody(a, source, cfg), .images = true };
            }
        }
        const input = std.mem.trim(u8, request.source_text, " \t\r\n");
        if (std.mem.startsWith(u8, input, "{")) {
            var parsed = try std.json.parseFromSlice(std.json.Value, a, input, .{ .parse_numbers = false });
            defer parsed.deinit();
            if (parsed.value == .object) if (parsed.value.object.get("documents")) |documents| return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .model = cfg.model, .documents = documents, .prompt = cfg.prompt, .max_tokens = cfg.max_tokens }, .{ .emit_null_optional_fields = false }) };
        }
        if (documentSourceMediaType(input, request.content_type)) |media_type| {
            return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .model = cfg.model, .documents = [_]readers.DocumentSource{.{ .id = "source", .url = input, .media_type = media_type }}, .prompt = cfg.prompt, .max_tokens = cfg.max_tokens }, .{ .emit_null_optional_fields = false }) };
        }
        var source = try @import("reader_source.zig").parseText(a, request.source_text);
        defer source.deinit(a);
        return .{ .body = try self.documentImageBody(a, source, cfg), .images = true };
    }
    fn documentImageBody(_: *Runtime, a: Allocator, source: @import("reader_source.zig").Source, cfg: readers.Config) ![]u8 {
        const Image = struct { url: []const u8 };
        const images = try a.alloc(Image, source.images.len);
        defer a.free(images);
        for (images, source.images) |*image, url| image.* = .{ .url = url };
        return std.json.Stringify.valueAlloc(a, .{ .model = cfg.model, .images = images, .prompt = source.prompt orelse cfg.prompt, .max_tokens = cfg.max_tokens }, .{ .emit_null_optional_fields = false });
    }
    fn extractDocumentDurably(self: *Runtime, a: Allocator, request: asset_producer.Request) !?[]u8 {
        if (try generated_extractor.isGenerated(a, request.config_json)) return null;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var context: ExtractorConnectionContext = .{ .arena = scratch };
        var cfg = try self.parseExtractorConfig(a, request.config_json, &context, false);
        defer cfg.deinit(a);
        if (cfg.provider != .antfly or request.media.len != 0) return null;
        var scoped = try ScopedExtractorTransport.init(self, scratch, context.connection, cfg.url);
        defer scoped.deinit();
        // A checkpoint factory is a capability of the storage owner, not a
        // request to turn ordinary text extraction into a document RPC. Text
        // already commits through the artifact publication/retry protocol.
        const selected = (try extractionDocumentInput(scratch, request)) orelse return null;
        const documents = try selected.materialize(scratch);
        const initial = try extracting.requestJsonAlloc(a, cfg, .{ .inputs = &.{}, .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null, .schema_json = cfg.schema_json, .options_json = cfg.options_json });
        defer a.free(initial);
        var body = try std.json.parseFromSliceLeaky(std.json.Value, scratch, initial, .{ .parse_numbers = false });
        if (documents != .array or documents.array.items.len != 1) return error.InvalidDocumentSource;
        const source = documents.array.items[0];
        if (source != .object) return error.InvalidDocumentSource;
        const id = source.object.get("id") orelse return error.InvalidDocumentSource;
        if (id != .string) return error.InvalidDocumentSource;
        const source_id = id.string;
        _ = body.object.swapRemove("inputs");
        try body.object.put(scratch, "documents", documents);
        const bytes = try std.json.Stringify.valueAlloc(a, body, .{});
        defer a.free(bytes);
        const response = try self.documentCall(a, cfg.model, cfg.resolvedUrl(), cfg.api_key, bytes, true, if (scoped.client) |*http| http else null);
        defer a.free(response);
        return try extractionResultJsonAlloc(a, response, .{ .model = cfg.model, .item_count = 1, .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null, .max_response_bytes = self.responseLimitForTask(.extractor, 1) }, source_id, !(isJsonContentType(request.content_type) or request.content_type.len == 0));
    }

    pub fn read(self: *Runtime, alloc: Allocator, request: asset_producer.Request) ![]u8 {
        if (self.document_checkpoints != null) if (try self.readDocumentDurably(alloc, request)) |output| return output;
        var cfg_parsed = try record_reader.parseFromSlice(readers.Config, alloc, request.config_json, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        });
        defer cfg_parsed.deinit();

        if (request.media.len > 0 and !request.inline_media_trusted) return error.UntrustedInlineMedia;
        var source = try parseReaderSourceWithMetadataOnly(
            alloc,
            request.source_text,
            request.source_parts_json,
            request.media.len > 0,
        );
        defer source.deinit(alloc);

        const results = if (request.media.len > 0) blk: {
            const encoded = try alloc.alloc(readers.EncodedImage, request.media.len);
            defer alloc.free(encoded);
            for (request.media, 0..) |media, i| encoded[i] = .{
                .bytes = media.bytes,
                .mime_type = media.mime_type,
                .item_id = request.item_id,
                .source_fingerprint = request.source_fingerprint,
                .page_number = request.page_number,
            };
            break :blk try self.readEncodedImagesWithConfig(alloc, cfg_parsed.value, .{
                .images = encoded,
                .task = if (request.reader_task == .detect) .detect else .read,
                .prompt = source.prompt orelse cfg_parsed.value.prompt,
                .max_tokens = cfg_parsed.value.max_tokens,
                .source_fingerprint = request.source_fingerprint,
                .max_response_bytes = self.responseLimitForTask(.reader, @max(request.media.len, 1)),
            });
        } else try self.readImagesWithConfig(alloc, cfg_parsed.value, .{
            .images = source.images,
            .task = if (request.reader_task == .detect) .detect else .read,
            .prompt = source.prompt orelse cfg_parsed.value.prompt,
            .max_tokens = cfg_parsed.value.max_tokens,
            .inline_content_trust = if (request.inline_media_trusted) .trusted_internal else .untrusted,
            .source_fingerprint = request.source_fingerprint,
            .max_response_bytes = self.responseLimitForTask(.reader, @max(source.images.len, 1)),
        });
        defer {
            for (results) |*result| readers.deinitResult(alloc, result);
            alloc.free(results);
        }
        if (cfg_parsed.value.provider == .apple and isJsonContentType(request.content_type))
            return encodeAppleAsset(alloc, results);
        return try encodeImageResults(alloc, if (request.reader_task == .detect) .detect else .read, request.content_type, results);
    }

    fn leaseExecutionRevision(lease: remote_capabilities.CapabilityLease) ?[32]u8 {
        if (lease.routing_token == null or lease.descriptor_revision == null) return null;
        return (lease.capabilities orelse return null).model_revision;
    }

    fn readerPlanningCapabilities(lease: remote_capabilities.CapabilityLease) ?inference_work.InferenceCapabilities {
        var capabilities = lease.capabilities orelse return null;
        // A direct endpoint may advertise an observation without promising
        // to enforce it. Compare it on handoff, never issue it as a pin.
        if (leaseExecutionRevision(lease) == null) {
            capabilities.observed_model_revision = capabilities.model_revision orelse capabilities.observed_model_revision;
            capabilities.model_revision = null;
        }
        return capabilities;
    }

    fn recordLeaseExecution(self: *Runtime, lease: remote_capabilities.CapabilityLease) !void {
        const identity = self.model_execution_identity orelse return;
        if (leaseExecutionRevision(lease)) |revision| return identity.record(revision);
        try identity.recordSelector(if (lease.capabilities) |c| c.model_revision orelse c.observed_model_revision else null);
    }

    fn appleReaderOptions(self: *Runtime) !readers.RemoteOptions {
        return .{
            .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
            .cancellation = httpx.CancellationToken.fromCallback(self.execution.cancellation.ptr, self.execution.cancellation.is_cancelled_fn),
        };
    }

    fn smallerReaderWindow(err: anyerror, items: usize) ?usize {
        if (items <= 1) return null;
        return switch (err) {
            error.InferenceDiscoveryTooManyItems,
            error.ReaderRequestTooLarge,
            error.ImageTooLarge,
            error.ImageBatchTooLarge,
            error.DocumentSourceLimitExceeded,
            error.DocumentOutputTooLarge,
            error.DocumentPixelLimitExceeded,
            => items / 2,
            else => null,
        };
    }

    fn readReaderWindow(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: anytype, comptime readOnce: anytype) !readers.BatchResult {
        const identity_before = if (self.model_execution_identity) |identity| identity.* else null;
        return readOnce(self, alloc, cfg, request) catch |err| {
            const named = if (cfg.model) |model| (try inference_config.InferenceModelReference.parse(model)) != null else false;
            if (err != error.InferenceCapabilitiesStale or cfg.provider != .antfly or (!named and isLocalReaderProvider(cfg.provider, self.routedReaderConfig(cfg).resolvedUrl()))) return err;
            if (self.model_execution_identity) |identity| identity.* = identity_before.?;
            try self.execution.check(platform.time.monotonicNs());
            return readOnce(self, alloc, cfg, request);
        };
    }

    fn readImageWindows(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: anytype, comptime readOnce: anytype) ![]readers.Result {
        var limit: usize = undefined;
        if (self.readReaderWindow(alloc, cfg, request, readOnce)) |batch| {
            return batch.items;
        } else |err| {
            limit = smallerReaderWindow(err, request.images.len) orelse return err;
        }
        const results = try alloc.alloc(readers.Result, request.images.len);
        var filled: usize = 0;
        errdefer {
            for (results[0..filled]) |*item| readers.deinitResult(alloc, item);
            alloc.free(results);
        }
        var remaining_response_bytes = request.max_response_bytes;
        while (filled < request.images.len) {
            if (remaining_response_bytes == 0) return error.ResponseTooLarge;
            var window = request;
            window.max_response_bytes = remaining_response_bytes;
            window.images = request.images[filled..@min(filled +| limit, request.images.len)];
            var batch = self.readReaderWindow(alloc, cfg, window, readOnce) catch |err| {
                limit = smallerReaderWindow(err, window.images.len) orelse return err;
                continue;
            };
            if (batch.items.len != window.images.len) {
                batch.deinit(alloc);
                return error.InvalidReaderResponse;
            }
            if (@TypeOf(request) == readers.EncodedRequest) {
                for (batch.items, window.images) |item, image| {
                    if (!readerResultMatchesImageIdentity(item, image)) {
                        batch.deinit(alloc);
                        return error.InvalidReaderResponseIdentity;
                    }
                }
            }
            if (remaining_response_bytes) |remaining| {
                const charged = batch.responseBytes();
                if (charged > remaining) {
                    batch.deinit(alloc);
                    return error.ResponseTooLarge;
                }
                remaining_response_bytes = remaining - charged;
            }
            @memcpy(results[filled..][0..batch.items.len], batch.items);
            filled += batch.items.len;
            alloc.free(batch.items);
        }
        return results;
    }

    // Colony validates JPEG placement from at most this upload prefix. The
    // native reader may still execute images with larger metadata sections.
    fn readerGeometryVerifiable(bytes: []const u8) bool {
        // The proxy's bounded geometry probe does not inspect TIFF directories.
        if (@import("antfly_image").detectFormat(bytes) == .tiff) return false;
        return !std.mem.startsWith(u8, bytes, "\xff\xd8") or readerJpegPrefixPixels(bytes) != null;
    }

    fn readerJpegPrefixPixels(bytes: []const u8) ?u64 {
        if (!std.mem.startsWith(u8, bytes, "\xff\xd8")) return null;
        const header = bytes[0..@min(bytes.len, 64 << 10)];
        var cursor: usize = 2;
        while (cursor < header.len) {
            if (header[cursor] != 0xff) return null;
            while (cursor < header.len and header[cursor] == 0xff) cursor += 1;
            if (cursor == header.len) return null;
            const marker = header[cursor];
            cursor += 1;
            if (marker == 0 or marker == 0xd9 or marker == 0xda) return null;
            if (marker == 1 or (marker >= 0xd0 and marker <= 0xd7)) continue;
            if (header.len - cursor < 2) return null;
            const len = std.mem.readInt(u16, header[cursor..][0..2], .big);
            if (len < 2) return null;
            if (marker >= 0xc0 and marker <= 0xcf and marker != 0xc4 and marker != 0xc8 and marker != 0xcc) {
                if (len < 8 or header.len - cursor < 8) return null;
                const pixels = @as(u64, std.mem.readInt(u16, header[cursor + 3 ..][0..2], .big)) *
                    std.mem.readInt(u16, header[cursor + 5 ..][0..2], .big);
                return if (pixels != 0) pixels else null;
            }
            cursor += len;
        }
        return null;
    }

    const ReaderMimeShape = struct {
        known: bool = true,
        batch: u8 = 0,
        first: u8 = 0,

        fn add(self: *ReaderMimeShape, mime: []const u8, index: usize) void {
            const essence = std.mem.trim(u8, mime[0 .. std.mem.indexOfScalar(u8, mime, ';') orelse mime.len], " \t");
            // Five-bit wire field implemented by the discovery proxy.
            const names = [_][]const u8{ "image/png", "image/jpeg", "image/gif", "image/bmp", "image/webp" };
            var mask: u8 = 0;
            for (names, 0..) |name, bit| {
                if (std.ascii.eqlIgnoreCase(essence, name)) mask = @as(u8, 1) << @intCast(bit);
            }
            if (std.ascii.eqlIgnoreCase(essence, "image/jpg")) mask = 2;
            if (mask == 0) self.known = false;
            self.batch |= mask;
            if (index == 0) self.first = mask;
        }
    };

    fn readerPrefixPixels(mime: []const u8, prefix: []const u8) !u64 {
        if (std.mem.startsWith(u8, prefix, "\xff\xd8")) {
            const essence = mime[0 .. std.mem.indexOfScalar(u8, mime, ';') orelse mime.len];
            if (std.ascii.eqlIgnoreCase(essence, "image/jpeg") or std.ascii.eqlIgnoreCase(essence, "image/jpg"))
                return readerJpegPrefixPixels(prefix) orelse error.InvalidInferenceMedia;
        }
        return inference_work.encodedImagePrefixPixels(mime, prefix);
    }

    fn readerInlinePixels(uri: []const u8, complete: *bool) u64 {
        var buffer: [65538]u8 = undefined;
        const prefix = (inference_work.inlineImageDiscoveryPrefix(uri, &buffer) catch null) orelse {
            complete.* = false;
            return 0;
        };
        if (!readerGeometryVerifiable(prefix.bytes)) {
            complete.* = false;
            return 0;
        }
        const pixels = readerPrefixPixels(prefix.mime_type, prefix.bytes) catch {
            complete.* = false;
            return 0;
        };
        return pixels;
    }

    fn readerMediaGeometry(request: anytype, complete: *bool, mime_shape: *ReaderMimeShape) !remote_capabilities.DiscoveryMediaGeometry {
        var geometry: remote_capabilities.DiscoveryMediaGeometry = .{};
        for (request.images, 0..) |image, index| {
            const item: remote_capabilities.DiscoveryMediaCost = if (@TypeOf(request) == readers.Request) blk: {
                var small: [96]u8 = undefined;
                const prefix = (try inference_work.inlineImageDiscoveryPrefix(image, &small)) orelse {
                    complete.* = false;
                    mime_shape.known = false;
                    continue;
                };
                mime_shape.add(prefix.mime_type, index);
                const pixels = if (readerGeometryVerifiable(prefix.bytes))
                    readerPrefixPixels(prefix.mime_type, prefix.bytes) catch readerInlinePixels(image, complete)
                else
                    readerInlinePixels(image, complete);
                break :blk .{ .encoded = image.len, .framed = image.len, .pixels = pixels };
            } else blk: {
                mime_shape.add(image.mime_type, index);
                complete.* = complete.* and readerGeometryVerifiable(image.bytes);
                break :blk .{
                    .encoded = try inference_work.AttachmentTransport.data_uri.wireSize(image.bytes.len, image.mime_type.len),
                    .framed = try inference_work.AttachmentTransport.segmented_framed_binary.wireSize(image.bytes.len, image.mime_type.len),
                    .pixels = try inference_work.encodedImagePixels(image.mime_type, image.bytes),
                };
            };
            if (index == 0) geometry.first = item;
            geometry.batch.encoded = std.math.add(usize, geometry.batch.encoded, item.encoded) catch return error.InferenceEncodedBytesExceeded;
            geometry.batch.framed = std.math.add(usize, geometry.batch.framed, item.framed) catch return error.InferenceEncodedBytesExceeded;
            geometry.batch.pixels = std.math.add(u64, geometry.batch.pixels, item.pixels) catch return error.InferenceDecodedPixelsExceeded;
        }
        return geometry;
    }

    fn readerWireNeedsRounding(cost: readers.ReaderWireCost) bool {
        inline for (.{ cost.json_bytes, cost.framed_bytes, cost.metadata_bytes }) |value| {
            if (value != remote_capabilities.roundDiscoveryUpperBound(value)) return true;
        }
        return false;
    }

    fn framedReaderWireFits(caps: inference_work.InferenceCapabilities, wire: readers.ReaderWireCost, items: usize) bool {
        const limits: httpx.attachment_envelope.Limits = .{};
        return wire.framed_bytes <= (caps.remote_framed_max_request_bytes orelse std.math.maxInt(usize)) and
            wire.metadata_bytes <= @min(caps.remote_framed_max_metadata_bytes orelse std.math.maxInt(usize), limits.max_metadata_bytes) and
            wire.mime_bytes <= @min(caps.remote_framed_max_mime_bytes orelse std.math.maxInt(usize), limits.max_mime_bytes) and
            items <= @min(caps.remote_framed_max_attachments orelse std.math.maxInt(usize), limits.max_attachments);
    }

    fn bindReaderPlacement(self: *Runtime, cache: *remote_capabilities.Cache, http: *httpx.Client, endpoint: []const u8, cfg: readers.Config, placement: *remote_capabilities.DiscoveryHeaders, headers: *[]const [2][]const u8, alloc: Allocator, request: anytype, measured: *?remote_capabilities.DiscoveryMediaGeometry, json_size_hint: *?usize, force_json: *bool) !remote_capabilities.CapabilityLease {
        const model = cfg.model orelse "";
        const wait = self.execution.waitContext();
        var complete = request.images.len != 0;
        var mime_shape: ReaderMimeShape = .{};
        const geometry = try readerMediaGeometry(request, &complete, &mime_shape);
        measured.* = geometry;
        const shaped = headers.*;
        var json_only = @TypeOf(request) == readers.Request;
        const batch_wire = try readers.measureReaderWire(alloc, cfg, request);
        json_size_hint.* = batch_wire.json_bytes;
        var framed_failure: ?anyerror = null;
        var first_request = request;
        first_request.images = request.images[0..@min(request.images.len, 1)];
        const first_wire = if (request.images.len > 1) try readers.measureReaderWire(alloc, cfg, first_request) else batch_wire;
        const rounded_geometry = geometry.roundedUp();
        const round_wire = readerWireNeedsRounding(batch_wire) or readerWireNeedsRounding(first_wire);
        var rounded = round_wire or (complete and !std.meta.eql(geometry, rounded_geometry));
        while (true) {
            headers.* = shaped;
            if (complete) headers.* = try placement.withMediaGeometry(headers.*, if (rounded) rounded_geometry else geometry);
            headers.* = try placement.withReaderWire(headers.*, json_only, batch_wire, first_wire, rounded);
            if (mime_shape.known) headers.* = try placement.withReaderMime(headers.*, mime_shape.batch, mime_shape.first);
            if (request.require_batch_contract and request.images.len > 1) headers.* = try placement.withReaderBatchContract(headers.*);
            if (rounded) headers.* = try placement.withRoundedMediaMarker(headers.*);
            const lease = cache.getOrDiscoverLeaseWithContext(http, endpoint, model, .read, headers.*, wait) catch |err| switch (err) {
                error.InferenceDiscoveryRequiresJsonTransport => {
                    if (json_only) return err;
                    json_only = true;
                    continue;
                },
                error.InferenceDiscoveryShapeRejected => {
                    if (framed_failure) |failure| {
                        if (failure == error.InferenceDiscoveryTooManyItems) return failure;
                    }
                    return err;
                },
                error.InferenceDiscoveryRequiresExactGeometry, error.InferenceDiscoveryTooManyItems, error.RemoteCapabilityDiscoveryTransient, error.RemoteCapabilityDiscoveryRejected => {
                    if (rounded) {
                        rounded = false;
                        continue;
                    }
                    if (!json_only) {
                        framed_failure = err;
                        json_only = true;
                        continue;
                    }
                    if (complete and err == error.RemoteCapabilityDiscoveryTransient) {
                        complete = false;
                        continue;
                    }
                    if (framed_failure) |failure| {
                        if (failure == error.InferenceDiscoveryTooManyItems) return failure;
                    }
                    return err;
                },
                else => return err,
            };
            if (request.images.len > 1) {
                if (request.require_batch_contract and !(if (lease.capabilities) |caps| caps.remote_result_cardinality_declared else false)) return error.InferenceDiscoveryTooManyItems;
                if (lease.capabilities) |caps| {
                    if (caps.result_cardinality != .one_per_item) return error.InferenceDiscoveryTooManyItems;
                }
            }
            if (!json_only) {
                if (lease.capabilities) |caps| {
                    if (caps.framed_attachments and !framedReaderWireFits(caps, batch_wire, request.images.len)) {
                        framed_failure = error.InferenceDiscoveryTooManyItems;
                        json_only = true;
                        rounded = false;
                        continue;
                    }
                }
            }
            force_json.* = json_only;
            return validateReaderPlacementGeometry(lease, geometry, request.images.len, !json_only);
        }
    }

    fn validateReaderPlacementGeometry(lease: remote_capabilities.CapabilityLease, geometry: remote_capabilities.DiscoveryMediaGeometry, items: usize, framed_supported: bool) !remote_capabilities.CapabilityLease {
        if (lease.capabilities) |caps| {
            const framed = framed_supported and caps.framed_attachments;
            const wire_limit = if (framed) caps.remote_framed_max_request_bytes else caps.remote_json_max_request_bytes;
            const wire_content_bytes = if (framed) geometry.batch.framed else geometry.batch.encoded;
            const exceeds_wire_lower_bound = if (wire_limit) |limit| wire_content_bytes > limit else false;
            var transport_caps = caps;
            transport_caps.framed_attachments = framed;
            if (items > 1 and (!caps.batch.acceptsItems(items) or !geometry.fits(transport_caps) or exceeds_wire_lower_bound))
                return error.InferenceDiscoveryTooManyItems;
        }
        return lease;
    }

    fn readImagesWithConfig(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: readers.Request) ![]readers.Result {
        return self.readImageWindows(alloc, cfg, request, readImagesWithConfigReported);
    }

    fn readImagesWithConfigReported(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: readers.Request) !readers.BatchResult {
        var resolved_reader = try self.resolveReaderConfig(alloc, cfg);
        defer resolved_reader.deinit(alloc);
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved_reader.connection, resolved_reader.endpoint orelse "", .read);
        defer if (scoped) |*client| client.deinit();
        const http = if (scoped) |*client| client else self.http;
        // Keep private capability leases and refreshes within this transport's lifetime.
        var scoped_cache = remote_capabilities.Cache.init(std.heap.smp_allocator, http.io);
        defer scoped_cache.deinit();
        const capability_cache = if (scoped != null) &scoped_cache else self.capabilityCache();
        var execution_cfg = resolved_reader.config;
        var cloudflare_token: ?[]u8 = null;
        defer if (cloudflare_token) |token| alloc.free(token);
        if (execution_cfg.provider == .cloudflare and resolved_reader.connection == null) {
            var secret = try common_secrets.SecretValue.initConfigOrEnv(alloc, execution_cfg.bearer_token orelse execution_cfg.api_key, "CLOUDFLARE_API_TOKEN");
            defer secret.deinit(alloc);
            cloudflare_token = (try secret.resolveOwned(alloc, self.secret_store)) orelse return error.CloudflareCredentialMissing;
            execution_cfg.api_key = cloudflare_token;
            execution_cfg.bearer_token = null;
        }
        try execution_cfg.validate();
        const local_reader = isLocalReaderProvider(execution_cfg.provider, execution_cfg.resolvedUrl());
        var capability_lease_fields = CapabilityLeaseFields{};
        var capability_auth_value: ?[]u8 = null;
        defer if (capability_auth_value) |value| alloc.free(value);
        var capability_auth_storage: [2][2][]const u8 = undefined;
        var capability_auth_count: usize = 0;
        if (!local_reader and execution_cfg.provider == .antfly and
            (execution_cfg.bearer_token orelse execution_cfg.api_key) != null)
        {
            capability_auth_value = try std.fmt.allocPrint(alloc, "Bearer {s}", .{execution_cfg.bearer_token orelse execution_cfg.api_key.?});
            capability_auth_storage[capability_auth_count] = .{ "Authorization", capability_auth_value.? };
            capability_auth_count += 1;
        }
        capability_auth_count = try self.execution.routing.appendHeaders(&capability_auth_storage, capability_auth_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        var capability_auth_headers = try placement.withShape(capability_auth_storage[0..capability_auth_count], .{ .items = @max(1, request.images.len), .media = request.images.len != 0, .modalities = .{ .image = request.images.len != 0 }, .output_tokens = discoveryOutputTokens(request.max_tokens orelse execution_cfg.max_tokens) });
        var remote_geometry: ?remote_capabilities.DiscoveryMediaGeometry = null;
        var json_size_hint: ?usize = null;
        var force_json = false;
        const discovered_capabilities: ?inference_work.InferenceCapabilities = if (!local_reader and execution_cfg.provider == .antfly) blk: {
            const endpoint = execution_cfg.resolvedUrl() orelse return error.InvalidReaderConfig;
            const lease = try self.bindReaderPlacement(capability_cache, http, endpoint, execution_cfg, &placement, &capability_auth_headers, alloc, request, &remote_geometry, &json_size_hint, &force_json);
            capability_lease_fields = CapabilityLeaseFields.init(lease);
            capability_lease_fields.apply(&execution_cfg);
            try self.recordLeaseExecution(lease);
            break :blk lease.capabilities;
        } else try self.readerCapabilities(alloc, execution_cfg);
        if (discovered_capabilities) |capabilities| {
            const inline_shape = if (remote_geometry) |geometry| blk: {
                for (request.images) |url| {
                    if (remote_capabilities.inlineDiscoveryMime(url)) |mime| try capabilities.validateMimeType(mime);
                }
                break :blk ReaderUriInvocationShape{ .encoded_media_bytes = geometry.batch.encoded, .decoded_pixels = geometry.batch.pixels };
            } else try readerUriInvocationShape(alloc, capabilities, request);
            try capabilities.validateInvocation(.read, .{
                .item_count = request.images.len,
                .modalities = .{ .image = true },
                .text_bytes = if (request.prompt) |prompt| prompt.len else 0,
                .max_text_bytes_per_item = if (request.prompt) |prompt| prompt.len else 0,
                .requested_output_tokens_per_item = if (request.max_tokens) |tokens|
                    if (tokens > 0) std.math.cast(usize, tokens) orelse std.math.maxInt(usize) else 0
                else
                    0,
                .encoded_media_bytes = inline_shape.encoded_media_bytes,
                .decoded_pixels = inline_shape.decoded_pixels,
                .max_media_parts_per_item = if (request.images.len > 0) 1 else 0,
            });
        } else if (local_reader) {
            // Embedded model execution is under Antfly's control and must
            // provide the model contract. Third-party compatibility readers
            // retain their provider-owned validation until they expose one.
            return error.InvalidInferenceCapabilities;
        }
        if (execution_cfg.provider == .apple)
            return readers.readWithConfigReported(alloc, http, execution_cfg, request, try self.appleReaderOptions());
        if (local_reader) {
            const local = self.antfly_provider orelse return error.UnsupportedReaderProvider;
            const read_context = try self.localReadContext(local, execution_cfg.model, discovered_capabilities, local.read_images_with_context != null);
            const items = if (local.read_images_with_context) |read_images|
                try managed_embedder.AntflyProviderBoundary.call(
                    "read_images_with_context",
                    local.boundary_dispatch,
                    read_images,
                    .{ local.ptr, alloc, execution_cfg.model orelse "", request, read_context },
                )
            else if (local.read_images) |read_images|
                try managed_embedder.AntflyProviderBoundary.call(
                    "read_images",
                    local.boundary_dispatch,
                    read_images,
                    .{ local.ptr, alloc, execution_cfg.model orelse "", request },
                )
            else
                return error.UnsupportedReaderProvider;
            return .{ .items = items, .execution = .{ .requested_items = items.len, .serial_items = items.len } };
        }

        return self.dispatchReaderUris(capability_cache, http, alloc, execution_cfg, request, capability_auth_headers, discovered_capabilities, json_size_hint);
    }

    fn dispatchReaderUris(self: *Runtime, capability_cache: *remote_capabilities.Cache, http: *httpx.Client, alloc: Allocator, execution_cfg: readers.Config, request: readers.Request, capability_auth_headers: []const [2][]const u8, caps: ?inference_work.InferenceCapabilities, json_size_hint: ?usize) !readers.BatchResult {
        return readers.readWithConfigReported(alloc, http, execution_cfg, request, .{
            .retry_after_ms = self.retry_after_ms,
            .source_table = self.execution.routing.source_table,
            .max_request_bytes = if (caps) |value| value.remote_json_max_request_bytes else null,
            .json_size_hint = json_size_hint,
            .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
            .cancellation = httpx.CancellationToken.fromCallback(
                self.execution.cancellation.ptr,
                self.execution.cancellation.is_cancelled_fn,
            ),
        }) catch |err| {
            if (err == error.InferenceCapabilitiesStale and execution_cfg.provider == .antfly) {
                const endpoint = execution_cfg.resolvedUrl() orelse return err;
                try capability_cache.invalidateLease(endpoint, execution_cfg.model orelse "", .read, capability_auth_headers, try remote_capabilities.LeaseIdentity.init(execution_cfg.capability_token, execution_cfg.capability_revision));
            }
            return err;
        };
    }

    const ReaderUriInvocationShape = struct {
        encoded_media_bytes: usize = 0,
        decoded_pixels: u64 = 0,
    };

    /// Inspect inline payloads before selecting a local callback or remote
    /// adapter. Network URLs remain provider-owned until download, where the
    /// inference server applies its own byte/MIME limits.
    fn readerUriInvocationShape(
        alloc: Allocator,
        capabilities: inference_work.InferenceCapabilities,
        request: readers.Request,
    ) !ReaderUriInvocationShape {
        var shape = ReaderUriInvocationShape{};
        for (request.images) |url| {
            const parsed = (try inference_work.parseInlineDataUri(url)) orelse continue;
            try capabilities.validateMimeType(parsed.mime_type);
            if (parsed.decoded_size == 0) return error.InvalidDataURI;
            shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, url.len) catch
                return error.InferenceEncodedBytesExceeded;
            if (capabilities.batch.max_encoded_media_bytes) |limit| {
                if (shape.encoded_media_bytes > limit) return error.InferenceEncodedBytesExceeded;
            }
            const pixels = try inlineImagePixelsAlloc(alloc, parsed.mime_type, url);
            shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                return error.InferenceDecodedPixelsExceeded;
        }
        return shape;
    }

    fn readEncodedImagesWithConfig(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: readers.EncodedRequest) ![]readers.Result {
        return self.readImageWindows(alloc, cfg, request, readEncodedImagesWithConfigReported);
    }

    fn readEncodedImagesWithConfigReported(self: *Runtime, alloc: Allocator, cfg: readers.Config, request: readers.EncodedRequest) !readers.BatchResult {
        try readers.validateEncodedRequest(request);
        var resolved_reader = try self.resolveReaderConfig(alloc, cfg);
        defer resolved_reader.deinit(alloc);
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved_reader.connection, resolved_reader.endpoint orelse "", .read);
        defer if (scoped) |*client| client.deinit();
        const http = if (scoped) |*client| client else self.http;
        // Keep private capability leases and refreshes within this transport's lifetime.
        var scoped_cache = remote_capabilities.Cache.init(std.heap.smp_allocator, http.io);
        defer scoped_cache.deinit();
        const capability_cache = if (scoped != null) &scoped_cache else self.capabilityCache();
        var execution_cfg = resolved_reader.config;
        try execution_cfg.validate();
        const local_reader = isLocalReaderProvider(execution_cfg.provider, execution_cfg.resolvedUrl());
        var capability_lease_fields = CapabilityLeaseFields{};
        var capability_auth_value: ?[]u8 = null;
        defer if (capability_auth_value) |value| alloc.free(value);
        var capability_auth_storage: [2][2][]const u8 = undefined;
        var capability_auth_count: usize = 0;
        if (!local_reader and execution_cfg.provider == .antfly and
            (execution_cfg.bearer_token orelse execution_cfg.api_key) != null)
        {
            capability_auth_value = try std.fmt.allocPrint(
                alloc,
                "Bearer {s}",
                .{execution_cfg.bearer_token orelse execution_cfg.api_key.?},
            );
            capability_auth_storage[capability_auth_count] = .{ "Authorization", capability_auth_value.? };
            capability_auth_count += 1;
        }
        capability_auth_count = try self.execution.routing.appendHeaders(
            &capability_auth_storage,
            capability_auth_count,
        );
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        var capability_auth_headers = try placement.withShape(capability_auth_storage[0..capability_auth_count], .{ .items = @max(1, request.images.len), .media = request.images.len != 0, .modalities = .{ .image = request.images.len != 0 }, .output_tokens = discoveryOutputTokens(request.max_tokens orelse execution_cfg.max_tokens) });
        var remote_geometry: ?remote_capabilities.DiscoveryMediaGeometry = null;
        var json_size_hint: ?usize = null;
        var force_json = false;
        const capabilities: ?inference_work.InferenceCapabilities = if (!local_reader and execution_cfg.provider == .antfly) blk: {
            const endpoint = execution_cfg.resolvedUrl() orelse return error.InvalidReaderConfig;
            const lease = try self.bindReaderPlacement(capability_cache, http, endpoint, execution_cfg, &placement, &capability_auth_headers, alloc, request, &remote_geometry, &json_size_hint, &force_json);
            capability_lease_fields = CapabilityLeaseFields.init(lease);
            capability_lease_fields.apply(&execution_cfg);
            try self.recordLeaseExecution(lease);
            break :blk lease.capabilities;
        } else try self.readerCapabilities(alloc, execution_cfg);
        var use_framed_transport = false;
        if (capabilities) |resolved| {
            var encoded_bytes: usize = 0;
            var decoded_pixels: u64 = 0;
            const transport: inference_work.AttachmentTransport = if (local_reader)
                .borrowed_binary
            else if (force_json)
                .data_uri
            else
                remoteAttachmentTransport(resolved, .data_uri);
            use_framed_transport = transport == .segmented_framed_binary;
            for (request.images) |image| try resolved.validateMimeType(image.mime_type);
            if (remote_geometry) |geometry| {
                encoded_bytes = if (use_framed_transport) geometry.batch.framed else geometry.batch.encoded;
                decoded_pixels = geometry.batch.pixels;
            } else {
                for (request.images) |image| {
                    const resident = try transport.wireSize(image.bytes.len, image.mime_type.len);
                    encoded_bytes = std.math.add(usize, encoded_bytes, resident) catch
                        return error.InferenceEncodedBytesExceeded;
                    const pixels = try inference_work.encodedImagePixels(image.mime_type, image.bytes);
                    decoded_pixels = std.math.add(u64, decoded_pixels, pixels) catch
                        return error.InferenceDecodedPixelsExceeded;
                }
            }
            try resolved.validateInvocation(.read, .{
                .item_count = request.images.len,
                .modalities = .{ .image = true },
                .text_bytes = if (request.prompt) |prompt| prompt.len else 0,
                .max_text_bytes_per_item = if (request.prompt) |prompt| prompt.len else 0,
                .requested_output_tokens_per_item = if (request.max_tokens) |tokens|
                    if (tokens > 0) std.math.cast(usize, tokens) orelse std.math.maxInt(usize) else 0
                else
                    0,
                .encoded_media_bytes = encoded_bytes,
                .decoded_pixels = decoded_pixels,
                .max_media_parts_per_item = if (request.images.len > 0) 1 else 0,
            });
        } else if (local_reader) {
            return error.InvalidInferenceCapabilities;
        }
        if (execution_cfg.provider == .apple)
            return readers.readEncodedWithConfigReported(alloc, http, execution_cfg, request, try self.appleReaderOptions());
        if (local_reader) {
            const local = self.antfly_provider orelse return error.UnsupportedReaderProvider;
            const read_context = try self.localReadContext(local, execution_cfg.model, capabilities, local.read_encoded_images_reported_with_context != null or (local.read_encoded_images_reported == null and local.read_encoded_images_with_context != null));
            if (local.read_encoded_images_reported_with_context) |read_reported|
                return try managed_embedder.AntflyProviderBoundary.call(
                    "read_encoded_images_reported_with_context",
                    local.boundary_dispatch,
                    read_reported,
                    .{ local.ptr, alloc, execution_cfg.model orelse "", request, read_context },
                );
            if (local.read_encoded_images_reported) |read_reported|
                return try managed_embedder.AntflyProviderBoundary.call(
                    "read_encoded_images_reported",
                    local.boundary_dispatch,
                    read_reported,
                    .{ local.ptr, alloc, execution_cfg.model orelse "", request },
                );
            if (local.read_encoded_images_with_context != null or local.read_encoded_images != null) {
                const items = if (local.read_encoded_images_with_context) |read_encoded_images|
                    try managed_embedder.AntflyProviderBoundary.call(
                        "read_encoded_images_with_context",
                        local.boundary_dispatch,
                        read_encoded_images,
                        .{ local.ptr, alloc, execution_cfg.model orelse "", request, read_context },
                    )
                else
                    try managed_embedder.AntflyProviderBoundary.call(
                        "read_encoded_images",
                        local.boundary_dispatch,
                        local.read_encoded_images.?,
                        .{ local.ptr, alloc, execution_cfg.model orelse "", request },
                    );
                errdefer {
                    for (items) |*item| readers.deinitResult(alloc, item);
                    alloc.free(items);
                }
                if (items.len != request.images.len) return error.InvalidReaderResponse;
                for (items, request.images) |*item, image| {
                    if (item.item_id.len == 0 and image.item_id.len > 0) item.item_id = try alloc.dupe(u8, image.item_id);
                    if (item.source_fingerprint == null) item.source_fingerprint = if (image.source_fingerprint) |value| try alloc.dupe(u8, value) else null;
                    if (item.page_number == null) item.page_number = image.page_number;
                }
                return .{
                    .items = items,
                    .execution = .{ .requested_items = request.images.len, .serial_items = request.images.len },
                };
            }
        }

        if (use_framed_transport) {
            return readers.readEncodedWithConfigReported(alloc, http, execution_cfg, request, .{
                .retry_after_ms = self.retry_after_ms,
                .source_table = self.execution.routing.source_table,
                .max_request_bytes = capabilities.?.remote_framed_max_request_bytes,
                .max_attachments = capabilities.?.remote_framed_max_attachments,
                .max_metadata_bytes = capabilities.?.remote_framed_max_metadata_bytes,
                .max_mime_bytes = capabilities.?.remote_framed_max_mime_bytes,
                .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
                .cancellation = httpx.CancellationToken.fromCallback(
                    self.execution.cancellation.ptr,
                    self.execution.cancellation.is_cancelled_fn,
                ),
            }) catch |err| {
                if (err == error.InferenceCapabilitiesStale and execution_cfg.provider == .antfly) {
                    const endpoint = execution_cfg.resolvedUrl() orelse return err;
                    try capability_cache.invalidateLease(endpoint, execution_cfg.model orelse "", .read, capability_auth_headers, try remote_capabilities.LeaseIdentity.init(execution_cfg.capability_token, execution_cfg.capability_revision));
                }
                return err;
            };
        }

        // Remote providers and older embedded runtimes retain compatibility by
        // adapting at the transport boundary. The PDF/enrichment path itself
        // never materializes base64 when the local binary callback exists.
        const urls = try alloc.alloc([]const u8, request.images.len);
        var initialized: usize = 0;
        defer {
            for (urls[0..initialized]) |url| alloc.free(@constCast(url));
            alloc.free(urls);
        }
        for (request.images, 0..) |image, i| {
            const encoded_len = std.base64.standard.Encoder.calcSize(image.bytes.len);
            const prefix_len = "data:;base64,".len + image.mime_type.len;
            const url = try alloc.alloc(u8, prefix_len + encoded_len);
            errdefer alloc.free(url);
            const prefix = try std.fmt.bufPrint(url[0..prefix_len], "data:{s};base64,", .{image.mime_type});
            std.debug.assert(prefix.len == prefix_len);
            _ = std.base64.standard.Encoder.encode(url[prefix_len..], image.bytes);
            urls[i] = url;
            initialized += 1;
        }
        const uri_request: readers.Request = .{
            .task = request.task,
            .images = urls,
            .prompt = request.prompt,
            .max_tokens = request.max_tokens,
            .inline_content_trust = .trusted_internal,
            .source_fingerprint = request.source_fingerprint,
            .max_response_bytes = request.max_response_bytes,
        };
        var adapted = if (!local_reader and execution_cfg.provider == .antfly)
            try self.dispatchReaderUris(capability_cache, http, alloc, execution_cfg, uri_request, capability_auth_headers, capabilities, json_size_hint)
        else
            try self.readImagesWithConfigReported(alloc, execution_cfg, uri_request);
        errdefer adapted.deinit(alloc);
        const items = adapted.items;
        if (items.len != request.images.len) return error.InvalidReaderResponse;
        for (items, request.images) |*item, image| {
            if (item.item_id.len == 0 and image.item_id.len > 0) item.item_id = try alloc.dupe(u8, image.item_id);
            if (item.source_fingerprint == null) item.source_fingerprint = if (image.source_fingerprint) |value| try alloc.dupe(u8, value) else null;
            if (item.page_number == null) item.page_number = image.page_number;
        }
        return .{
            .items = items,
            .execution = adapted.execution,
            .usage = adapted.usage,
            .response_body_bytes = adapted.response_body_bytes,
        };
    }

    fn readRasterImagesWithConfigReported(
        self: *Runtime,
        alloc: Allocator,
        cfg: readers.Config,
        request: readers.RasterRequest,
    ) !readers.BatchResult {
        try readers.validateRasterRequest(request);
        const execution_cfg = self.routedReaderConfig(cfg);
        try execution_cfg.validate();
        if (!isLocalReaderProvider(execution_cfg.provider, execution_cfg.resolvedUrl()))
            return error.BorrowedRasterUnsupported;
        const capabilities = (try self.readerCapabilities(alloc, execution_cfg)) orelse
            return error.InvalidInferenceCapabilities;
        if (!capabilities.borrowed_rasters) return error.BorrowedRasterUnsupported;
        if (execution_cfg.provider == .apple)
            return readers.readRasterWithConfigReported(alloc, execution_cfg, request, try self.appleReaderOptions());
        const local = self.antfly_provider orelse return error.UnsupportedReaderProvider;
        const read_context = try self.localReadContext(local, execution_cfg.model, capabilities, local.read_raster_images_reported_with_context != null);
        if (local.read_raster_images_reported == null and
            local.read_raster_images_reported_with_context == null)
            return error.BorrowedRasterUnsupported;

        var decoded_pixels: u64 = 0;
        var raw_bytes: usize = 0;
        for (request.images) |raster| {
            try raster.validate();
            raw_bytes = std.math.add(usize, raw_bytes, raster.bytes.len) catch return error.InferenceEncodedBytesExceeded;
            decoded_pixels = std.math.add(u64, decoded_pixels, try raster.pixels()) catch
                return error.InferenceDecodedPixelsExceeded;
        }
        try capabilities.validateInvocation(.read, .{
            .item_count = request.images.len,
            .modalities = .{ .image = true },
            .text_bytes = if (request.prompt) |prompt| prompt.len else 0,
            .max_text_bytes_per_item = if (request.prompt) |prompt| prompt.len else 0,
            .requested_output_tokens_per_item = if (request.max_tokens) |tokens|
                if (tokens > 0) std.math.cast(usize, tokens) orelse std.math.maxInt(usize) else 0
            else
                0,
            // Raw bytes include stride padding and use a transport-only limit.
            .encoded_media_bytes = 0,
            .raw_media_bytes = raw_bytes,
            .decoded_pixels = decoded_pixels,
            .max_media_parts_per_item = 1,
        });

        var batch = if (local.read_raster_images_reported_with_context) |read_reported|
            try managed_embedder.AntflyProviderBoundary.call(
                "read_raster_images_reported_with_context",
                local.boundary_dispatch,
                read_reported,
                .{ local.ptr, alloc, execution_cfg.model orelse "", request, read_context },
            )
        else
            try managed_embedder.AntflyProviderBoundary.call(
                "read_raster_images_reported",
                local.boundary_dispatch,
                local.read_raster_images_reported.?,
                .{ local.ptr, alloc, execution_cfg.model orelse "", request },
            );
        errdefer batch.deinit(alloc);
        if (batch.items.len != request.images.len) return error.InvalidReaderResponse;
        try batch.execution.validate(batch.items.len);
        for (batch.items, request.images) |result, raster| {
            if (!readerResultMatchesRasterIdentity(result, raster))
                return error.InvalidReaderResponseIdentity;
        }
        return batch;
    }

    fn transcribe(self: *Runtime, alloc: Allocator, request: asset_producer.Request) ![]u8 {
        var cfg_parsed = try parseTranscriberConfigAlloc(alloc, request.config_json);
        defer cfg_parsed.deinit();
        cfg_parsed.value.framed_attachments = false;
        cfg_parsed.value = self.routedTranscriberConfig(cfg_parsed.value);
        cfg_parsed.value.max_response_bytes = self.responseLimitForTask(.transcriber, 1);
        var resolved_transcriber = try self.resolveTranscriberConfig(alloc, cfg_parsed.value);
        defer resolved_transcriber.deinit(alloc);
        cfg_parsed.value = resolved_transcriber.config;
        var connection_arena = std.heap.ArenaAllocator.init(alloc);
        defer connection_arena.deinit();
        var scoped = try self.inferenceConnectionHttp(connection_arena.allocator(), resolved_transcriber.connection, resolved_transcriber.endpoint orelse "", .transcribe);
        defer if (scoped) |*client| client.deinit();
        const http = if (scoped) |*client| client else self.http;
        // Keep private capability leases and refreshes within this transport's lifetime.
        var scoped_cache = remote_capabilities.Cache.init(std.heap.smp_allocator, http.io);
        defer scoped_cache.deinit();
        const capability_cache = if (scoped != null) &scoped_cache else self.capabilityCache();
        if (request.media.len > 0) {
            if (!request.inline_media_trusted) return error.UntrustedInlineMedia;
            if (!cfg_parsed.value.provider.supportsResolvedAudio() or request.media.len != 1) return error.UnsupportedTranscriptionMedia;
            if (request.media[0].bytes.len > transcribing.effectiveMaxDownloadBytes(cfg_parsed.value.max_download_bytes)) return error.ResponseTooLarge;
        }
        const antfly_model = if (cfg_parsed.value.provider == .antfly)
            try requiredAntflyTranscriberModel(cfg_parsed.value)
        else
            null;

        if (isLocalTranscriberProvider(cfg_parsed.value.provider, cfg_parsed.value.resolvedUrl())) {
            const local = self.antfly_provider orelse return error.UnsupportedTranscriberProvider;
            const inline_audio = try localTranscriberSourceAlloc(alloc, request, cfg_parsed.value.max_download_bytes);
            defer if (inline_audio) |uri| alloc.free(uri);
            const transcribe_request = transcribing.Request{
                .url = inline_audio orelse request.source_text,
                .language = cfg_parsed.value.language_code,
                .timestamps = cfg_parsed.value.timestamps orelse true,
                .diarization = transcribing.configDiarization(cfg_parsed.value),
            };
            var result = if (local.transcribe_audio_with_context) |transcribe_audio|
                try managed_embedder.AntflyProviderBoundary.call(
                    "transcribe_audio_with_context",
                    local.boundary_dispatch,
                    transcribe_audio,
                    .{ local.ptr, alloc, antfly_model.?, transcribe_request, self.requestContext() },
                )
            else if (local.transcribe_audio) |transcribe_audio|
                try managed_embedder.AntflyProviderBoundary.call(
                    "transcribe_audio",
                    local.boundary_dispatch,
                    transcribe_audio,
                    .{ local.ptr, alloc, antfly_model.?, transcribe_request },
                )
            else
                return error.UnsupportedTranscriberProvider;
            defer transcribing.deinitResponse(alloc, &result);
            try transcribing.requireComplete(result);

            if (isJsonContentType(request.content_type)) {
                return try std.json.Stringify.valueAlloc(alloc, result, .{});
            }
            return try transcribing.speakerAttributedTextAlloc(alloc, &result);
        }

        var capability_auth_value: ?[]u8 = null;
        defer if (capability_auth_value) |value| alloc.free(value);
        var capability_auth_storage: [2][2][]const u8 = undefined;
        var capability_auth_count: usize = 0;
        var capability_lease_fields = CapabilityLeaseFields{};
        if (cfg_parsed.value.provider == .antfly and
            (cfg_parsed.value.bearer_token orelse cfg_parsed.value.api_key) != null)
        {
            capability_auth_value = try std.fmt.allocPrint(
                alloc,
                "Bearer {s}",
                .{cfg_parsed.value.bearer_token orelse cfg_parsed.value.api_key.?},
            );
            capability_auth_storage[capability_auth_count] = .{ "Authorization", capability_auth_value.? };
            capability_auth_count += 1;
        }
        capability_auth_count = try self.execution.routing.appendHeaders(&capability_auth_storage, capability_auth_count);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const capability_auth_headers = try placement.withShape(capability_auth_storage[0..capability_auth_count], .{ .items = 1, .media = true, .modalities = .{ .audio = true }, .output_tokens = 0 });
        if (cfg_parsed.value.provider == .antfly) {
            const endpoint = cfg_parsed.value.resolvedUrl() orelse return error.InvalidTranscribingConfig;
            const lease = try capability_cache.getOrDiscoverLeaseWithContext(
                http,
                endpoint,
                antfly_model.?,
                .transcribe,
                capability_auth_headers,
                self.execution.waitContext(),
            );
            if (lease.capabilities) |capabilities| {
                try capabilities.validateInvocation(.transcribe, .{
                    .item_count = 1,
                    .modalities = .{ .audio = true },
                    .max_media_parts_per_item = 1,
                });
                cfg_parsed.value.framed_attachments = capabilities.framed_attachments;
            }
            capability_lease_fields = CapabilityLeaseFields.init(lease);
            capability_lease_fields.apply(&cfg_parsed.value);
        }

        const execution_cfg = cfg_parsed.value;
        var result = transcribing.transcribeWithConfig(
            alloc,
            http,
            execution_cfg,
            .{
                .url = request.source_text,
                .timestamps = cfg_parsed.value.timestamps orelse true,
                .diarization = transcribing.configDiarization(cfg_parsed.value),
            },
            .{
                .credential_manager = self.googleCredentialManager(),
                .max_encoded_bytes_per_attachment = request.max_encoded_bytes_per_attachment,
                .resolved_audio = if (request.media.len == 1) request.media[0].bytes else null,
                .resolved_audio_content_type = if (request.media.len == 1) request.media[0].mime_type else null,
                .source_table = self.execution.routing.source_table,
                .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
                .cancellation = httpx.CancellationToken.fromCallback(
                    self.execution.cancellation.ptr,
                    self.execution.cancellation.is_cancelled_fn,
                ),
            },
        ) catch |err| {
            if (err == error.InferenceCapabilitiesStale and cfg_parsed.value.provider == .antfly) {
                const endpoint = cfg_parsed.value.resolvedUrl() orelse return err;
                try capability_cache.invalidateLease(
                    endpoint,
                    antfly_model.?,
                    .transcribe,
                    capability_auth_headers,
                    try remote_capabilities.LeaseIdentity.init(execution_cfg.capability_token, execution_cfg.capability_revision),
                );
            }
            return err;
        };
        defer transcribing.deinitResponse(alloc, &result);
        try transcribing.requireComplete(result);

        if (isJsonContentType(request.content_type)) {
            return try std.json.Stringify.valueAlloc(alloc, result, .{});
        }
        return try transcribing.speakerAttributedTextAlloc(alloc, &result);
    }

    const connection_runtime = @import("generating/connection_runtime.zig");
    const ResolvedInferenceConnection = connection_runtime.ResolvedInferenceConnection;

    fn resolveGeneratorConnection(self: *const Runtime, arena: Allocator, generator: *generating_runtime.GeneratorConfig, task: connection_runtime.Task) !?ResolvedInferenceConnection {
        return connection_runtime.resolveGenerator(self.inference_connections, arena, generator, task);
    }

    fn inferenceConnectionHttp(self: *Runtime, arena: Allocator, connection: ?ResolvedInferenceConnection, effective_url: []const u8, task: connection_runtime.Task) !?httpx.Client {
        const resolved = connection orelse return null;
        return try connection_runtime.client(arena, arena, self.http.io, resolved, effective_url, @tagName(task), .{
            .principal = self.attribution_principal,
            .metadata_json = self.attribution_metadata_json,
            .workload = if (self.enable_index_attribution) .{
                .operation = switch (task) {
                    .generate => .index_generate,
                    .extract => .index_extract,
                    .decide => .index_decide,
                    .transcribe => .index_transcribe,
                    .read => .index_read,
                },
                .physical_table = self.execution.routing.source_table,
            } else null,
            .secret_store = self.secret_store,
            .max_response_bytes = self.max_provider_response_bytes,
        });
    }

    fn extractGenerated(self: *Runtime, alloc: Allocator, requests: []const asset_producer.Request) !asset_producer.ProducedBatch {
        if (!requestsShareRoute(requests)) return error.BatchIncompatible;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var parsed = try generated_extractor.parse(a, requests[0].config_json);
        defer parsed.deinit();
        var config = parsed.value;
        const connection = try self.resolveGeneratorConnection(a, &config.generator, .extract);
        try self.routeGeneratorConfig(a, &config.generator);
        var scoped_http = try self.inferenceConnectionHttp(a, connection, config.generator.url, .extract);
        defer if (scoped_http) |*client| client.deinit();
        var engine = self.constrainedRuntimeWithHttp(if (scoped_http) |*client| client else null);
        const caps = try engine.capabilitiesForMedia(a, &config.generator, false);
        const mode = try caps.select(config.output, config.probabilities);
        config.generator.logprobs = config.probabilities == .token_logprobs;
        const texts = try a.alloc([]const u8, requests.len);
        for (requests, texts) |request, *text| {
            if (request.media.len > 0) return error.UnsupportedGeneratedExtractionMedia;
            if (request.content_type.len > 0 and !isJsonContentType(request.content_type)) return error.UnsupportedGeneratedExtractionContentType;
            text.* = request.source_text;
        }
        const request_context = self.requestContext();
        const TextCheck = struct {
            fn check(ptr: *const anyopaque) !void {
                const context: *const execution_context.RequestContext = @ptrCast(@alignCast(ptr));
                try context.check();
            }
        };
        const text_control: @import("antfly_extracting").text_processing.Checkpoint = .{ .ptr = &request_context, .check_fn = TextCheck.check };
        const planned = try generated_extractor.planWithControl(a, config, texts, text_control);
        const instructions = try std.fmt.allocPrint(a, "Extract only entities and relations grounded in each input text. Use literal source surface forms. Include every occurrence through its surface form. Relations reference entity positions. Set present=false for an absent or unsupported candidate. Never supply offsets or confidence. {s}", .{config.instructions});
        var validation = generated_extractor.Validation{ .config = config };
        engine.semantic_validation = .{ .ptr = &validation, .validate = generated_extractor.Validation.validate };
        const generated = try engine.execute(a, config.generator, mode, try generated_extractor.outputSchema(a, config), instructions, config.batch, planned.inputs);
        const outputs = try generated_extractor.materializeWithControl(a, config, texts, planned, generated, text_control);
        try self.requestContext().check();
        const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
        var initialized: usize = 0;
        errdefer {
            for (items[0..initialized]) |item| if (item.result == .value) alloc.free(item.result.value);
            alloc.free(items);
        }
        for (items, outputs, requests) |*item, output, request| {
            item.* = .{ .identity = .{ .item_id = request.item_id, .source_fingerprint = request.source_fingerprint, .page_number = request.page_number }, .result = switch (output) {
                .value => |value| .{ .value = try std.json.Stringify.valueAlloc(alloc, value, .{}) },
                .failure => |err| .{ .item_error = .{ .cause = err, .code = .generation_failed } },
            } };
            initialized += 1;
        }
        return .{ .items = items, .execution = if (planned.windows.len == requests.len) constrainedExecution(generated.execution, requests.len) else inference_work.ExecutionReport.serial(requests.len) };
    }

    fn hasUnits(alloc: Allocator, raw: []const u8) !bool {
        if (!mayHaveUnits(raw)) return false;
        const parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
        defer parsed.deinit();
        return parsed.value == .object and parsed.value.object.contains("units");
    }

    fn mayHaveUnits(raw: []const u8) bool {
        return std.mem.indexOf(u8, raw, "\"units\"") != null or std.mem.indexOfScalar(u8, raw, '\\') != null;
    }

    pub fn extract(self: *Runtime, alloc: Allocator, request: asset_producer.Request) anyerror![]u8 {
        const units = @import("unit_extraction.zig");
        if (!mayHaveUnits(request.config_json)) return self.extractSingle(alloc, request);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var config = try std.json.parseFromSliceLeaky(std.json.Value, a, request.config_json, .{});
        if (config != .object) return error.InvalidExtractionConfig;
        const value = config.object.get("units") orelse return self.extractSingle(alloc, request);
        const plan = try record_reader.parseFromValueLeaky(units.Plan, a, value, .{});
        _ = config.object.swapRemove("units");
        try validateDecisionInput(a, request);
        const raw = try std.json.Stringify.valueAlloc(a, config, .{});
        const gate_config = if (plan.gate) |gate| blk: {
            if (!(gate.min_probability >= 0 and gate.min_probability <= 1) or gate.model.len == 0) return error.InvalidExtractionConfig;
            break :blk try std.json.Stringify.valueAlloc(a, .{ .version = "1", .decider = .{ .provider = "antfly", .model = gate.model }, .questions = .{gate.question} }, .{});
        } else "";
        var output: units.Output = .{};
        var cursor: usize = 0;
        while (plan.next(request.source_text, &cursor)) |start| {
            try self.execution.check(platform.time.monotonicNs());
            const text = std.mem.trimEnd(u8, request.source_text[start..cursor], " \r\n\t");
            var item = request;
            item.source_text = text;
            item.source_parts_json = null;
            item.source_fingerprint = null;
            if (plan.gate) |gate| {
                var tmp = std.heap.ArenaAllocator.init(alloc);
                defer tmp.deinit();
                item.producer_type = .decision;
                item.config_json = gate_config;
                if (!try gate.accepts(tmp.allocator(), try self.decide(tmp.allocator(), item))) continue;
            }
            item.producer_type = .extractor;
            item.config_json = raw;
            const extracted = try self.extractSingle(alloc, item);
            defer alloc.free(extracted);
            try output.append(a, extracted, start, text.len);
        }
        return std.json.Stringify.valueAlloc(alloc, .{ .offset_unit = "utf8_bytes", .entities = output.entities.items, .relations = output.relations.items }, .{});
    }

    fn extractSingle(self: *Runtime, alloc: Allocator, request: asset_producer.Request) ![]u8 {
        if (self.document_checkpoints != null) if (try self.extractDocumentDurably(alloc, request)) |output| return output;
        if (try generated_extractor.isGenerated(alloc, request.config_json)) {
            var batch = try self.extractGenerated(alloc, &.{request});
            defer batch.deinit(alloc);
            const outputs = try batch.intoOutputs(alloc);
            defer alloc.free(outputs);
            return outputs[0];
        }
        if (request.media.len > 0 and !request.inline_media_trusted) return error.UntrustedInlineMedia;
        for (request.media) |media| try validateEncodedMedia(media);
        var transport_arena = std.heap.ArenaAllocator.init(alloc);
        defer transport_arena.deinit();
        var connection_context: ExtractorConnectionContext = .{ .arena = transport_arena.allocator() };
        var cfg = try self.parseExtractorConfig(alloc, request.config_json, &connection_context, true);
        defer cfg.deinit(alloc);
        var scoped = try ScopedExtractorTransport.init(self, connection_context.arena, connection_context.connection, cfg.url);
        defer scoped.deinit();
        const transport = scoped.view(self);

        const local_extractor = isLocalExtractionProvider(cfg.provider, cfg.resolvedUrl());
        const discovery_shape = try producerDiscoveryShape(alloc, &.{request});
        const capabilities = if (local_extractor)
            try self.extractorCapabilities(alloc, cfg)
        else
            try self.bindExtractorCapabilityLease(alloc, &cfg, discovery_shape, transport);
        if (capabilities) |resolved| {
            try validateExtractorInvocation(
                alloc,
                resolved,
                extractorAttachmentTransport(cfg),
                &.{request},
            );
        }

        const content_json = try extractionContentJsonAlloc(alloc, request.source_text, request.source_parts_json);
        defer alloc.free(content_json);
        const input = extracting.Input{ .content_json = content_json };
        const attachments = try alloc.alloc(extracting.Attachment, request.media.len);
        defer alloc.free(attachments);
        for (request.media, attachments) |media, *attachment| attachment.* = .{
            .input_index = 0,
            .bytes = media.bytes,
            .mime_type = media.mime_type,
        };
        const extract_request = extracting.Request{
            .inputs = &.{input},
            // `extracting.Request.schema_version` is `?u32`; leaving this an
            // implicit-default `cfg.schema_version` (always a concrete `u32`,
            // never itself null) would silently wrap it into `Some(1)`,
            // erasing exactly the explicit-vs-defaulted distinction
            // `schema_version_explicit` exists to preserve. `extract()`'s
            // HTTP transport (`HttpExtractorState.extract` in
            // lib/extracting/src/mod.zig) reads this same field back via
            // `req.schema_version orelse ...` to decide whether to enforce
            // the response's schema_version -- an always-concrete `Some(1)`
            // here would make that check fire unconditionally regardless of
            // whether the caller ever asked for v1, defeating the fix there.
            .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null,
            .schema_json = cfg.schema_json,
            .options_json = cfg.options_json,
            .attachments = attachments,
            .max_response_bytes = self.responseLimitForTask(.extractor, 1),
        };

        var response = if (isLocalExtractionProvider(cfg.provider, cfg.resolvedUrl())) blk: {
            const local = self.antfly_provider orelse return error.UnsupportedExtractionProvider;
            break :blk if (local.extract_with_context) |extract_fn|
                try managed_embedder.AntflyProviderBoundary.call(
                    "extract_with_context",
                    local.boundary_dispatch,
                    extract_fn,
                    .{ local.ptr, alloc, cfg.model, extract_request, self.requestContext() },
                )
            else if (local.extract) |extract_fn|
                try managed_embedder.AntflyProviderBoundary.call(
                    "extract",
                    local.boundary_dispatch,
                    extract_fn,
                    .{ local.ptr, alloc, cfg.model, extract_request },
                )
            else
                return error.UnsupportedExtractionProvider;
        } else extracting.extractWithConfigAndOptions(alloc, transport.http, cfg, extract_request, .{
            .source_table = self.execution.routing.source_table,
            .timeout_ms = try self.execution.remainingTimeoutMs(platform.time.monotonicNs(), max_asset_provider_timeout_ms),
            .cancellation = httpx.CancellationToken.fromCallback(
                self.execution.cancellation.ptr,
                self.execution.cancellation.is_cancelled_fn,
            ),
        }) catch |err| {
            if (err == error.InferenceCapabilitiesStale)
                try self.invalidateExtractorCapabilityLease(alloc, cfg, discovery_shape, transport);
            if (err == error.InvalidExtractionResponse) return error.InvalidExtractorResponse;
            return err;
        };
        defer response.deinit();

        return try extractionResultJsonAlloc(alloc, response.json, .{
            .model = cfg.model,
            .item_count = 1,
            // Only pin the response to a specific schema_version when the
            // producer config asked for one explicitly. A boundary-
            // architecture model (fastino/gliner2.5-base-v1) auto-upgrades a
            // plain, schema-version-less wire request to v2 on the provider
            // side (see zig/pkg/inference's extractWithAdmission); a caller
            // that left schema_version unset -- as
            // examples/antfly-docs-knowledge-base/index_config.go's knowledgeGraphIndexJSON and
            // GRAPH.md's shorthand extractor config both do -- has no basis
            // to reject that upgraded response as a schema_version mismatch.
            // parseExtractionResponse still derives the actual `v2` parsing
            // flag from the response body itself, independent of this
            // expectation, so relations/entities validate correctly either
            // way; this only controls whether an unrequested upgrade is
            // treated as an error. Previously every extraction call against
            // such a model failed downstream with InvalidExtractorResponse
            // (logged as "enrichment request failed ... InvalidExtractorResponse"),
            // silently producing zero relations/edges for graph indexes fed
            // by the extractor asset producer.
            .schema_version = if (cfg.schema_version_explicit) cfg.schema_version else null,
            .max_response_bytes = extract_request.max_response_bytes,
        }, input.id, !(isJsonContentType(request.content_type) or request.content_type.len == 0));
    }

    fn effectiveGeneratorConfig(self: *const Runtime, cfg: generating_runtime.GeneratorConfig) generating_runtime.GeneratorConfig {
        var effective = cfg;
        if (effective.provider == .antfly and effective.url.len == 0 and self.antfly_provider == null) {
            if (self.inference_api_url) |url| effective.url = url;
        }
        return effective;
    }

    fn effectiveReaderConfig(self: *const Runtime, cfg: readers.Config) readers.Config {
        var effective = cfg;
        if (effective.provider == .antfly and effective.resolvedUrl() == null and self.antfly_provider == null) {
            effective.url = self.inference_api_url;
        }
        return effective;
    }

    fn effectiveTranscriberConfig(self: *const Runtime, cfg: transcribing.Config) transcribing.Config {
        var effective = cfg;
        if (effective.provider == .antfly and effective.resolvedUrl() == null and self.antfly_provider == null) {
            effective.url = self.inference_api_url;
        }
        return effective;
    }

    fn effectiveExtractorConfig(self: *const Runtime, cfg: extracting.Config) extracting.Config {
        var effective = cfg;
        if (effective.provider == .antfly and effective.resolvedUrl() == null and self.antfly_provider == null) {
            if (self.inference_api_url) |url| effective.url = url;
        }
        return effective;
    }
};

test "asset producer runtime resolves an inference connection without inline overrides" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"private":{"kind":"inference","capabilities":["models.extract"],"inference":{"provider":"openai","url":"https://gateway.internal/v1","api_key":"${secret:gateway.key}","headers":{"X-Team":"documents"}}},"hosted":{"kind":"inference","capabilities":["models.generate"],"inference":{"provider":"openrouter"}},"aws":{"kind":"inference","capabilities":["models.generate"],"inference":{"provider":"bedrock","region":"eu-west-1"}},"workers":{"kind":"inference","capabilities":["models.extract"],"inference":{"provider":"cloudflare","account_id":"worker-account","gateway_id":"worker-gateway"}},"uncredentialed":{"kind":"inference","capabilities":["models.generate"],"inference":{"provider":"openai","url":"https://uncredentialed.internal/v1"}}}}
    );
    defer config.deinit();
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .inference_connections = &config.connections });
    defer runtime.deinit();
    var requested = try @import("antfly_generating").parseConfigFromSlice(a,
        \\{"provider":"openai","model":"connections/private/models/gpt-4.1"}
    );
    defer requested.deinit(a);
    try std.testing.expectEqualStrings("", requested.url);
    var generator = requested;
    const connection = (try runtime.resolveGeneratorConnection(a, &generator, .extract)).?;
    try std.testing.expectEqualStrings("gpt-4.1", generator.model);
    try std.testing.expectEqualStrings("https://gateway.internal/v1", generator.url);
    try std.testing.expectEqualStrings("${secret:gateway.key}", generator.api_key.?);
    try std.testing.expectEqualStrings("documents", connection.config.headers.get("X-Team").?);

    generator = requested;
    generator.url = "https://another.internal";
    try std.testing.expectError(error.InvalidGeneratedExtractorConfig, runtime.resolveGeneratorConnection(a, &generator, .extract));
    generator = requested;
    generator.provider = .anthropic;
    try std.testing.expectError(error.ModelTaskMismatch, runtime.resolveGeneratorConnection(a, &generator, .extract));

    generator = .{ .provider = .openrouter, .model = "connections/hosted/models/vendor/model", .url = "" };
    _ = (try runtime.resolveGeneratorConnection(a, &generator, .generate)).?;
    try std.testing.expectEqualStrings("vendor/model", generator.model);
    try std.testing.expectEqualStrings(@import("antfly_generating").defaultUrl(.openrouter), generator.url);

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    generator = .{ .provider = .bedrock, .model = "connections/aws/models/amazon.nova-lite-v1:0", .url = "" };
    _ = (try runtime.resolveGeneratorConnection(arena.allocator(), &generator, .generate)).?;
    try std.testing.expectEqualStrings("eu-west-1", generator.region.?);
    try std.testing.expectEqualStrings("https://bedrock-runtime.eu-west-1.amazonaws.com", generator.url);

    var cloudflare = try @import("antfly_generating").parseConfigFromSlice(a,
        \\{"provider":"cloudflare","model":"connections/workers/models/@cf/meta/llama-3.3-70b-instruct-fp8-fast"}
    );
    defer cloudflare.deinit(a);
    generator = cloudflare;
    _ = (try runtime.resolveGeneratorConnection(arena.allocator(), &generator, .extract)).?;
    try generator.validate();
    try std.testing.expectEqualStrings("https://api.cloudflare.com/client/v4/accounts/worker-account/ai/v1", generator.url);
    try std.testing.expectEqualStrings("worker-gateway", generator.gateway_id.?);

    generator = .{ .provider = .openai, .model = "connections/uncredentialed/models/gpt-4.1", .url = "" };
    try std.testing.expectError(error.MissingGeneratorCredentials, runtime.resolveGeneratorConnection(a, &generator, .generate));
}

test "asset producer transcriber resolves a managed provider connection" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"speech":{"kind":"inference","capabilities":["models.transcribe"],"inference":{"provider":"openai","url":"https://speech.internal/v1","api_key":"test-key","allow_private_ips":false,"headers":{"X-Team":"media"}}}}}
    );
    defer config.deinit();
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .inference_connections = &config.connections });
    defer runtime.deinit();
    const requested: transcribing.Config = .{ .provider = .openai, .model = "connections/speech/models/whisper-1" };
    var resolved = try runtime.resolveTranscriberConfig(a, requested);
    defer resolved.deinit(a);
    try std.testing.expectEqualStrings("whisper-1", resolved.config.model.?);
    try std.testing.expectEqualStrings("test-key", resolved.config.api_key.?);
    try std.testing.expectEqualStrings("https://speech.internal/v1", resolved.endpoint.?);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scoped = (try runtime.inferenceConnectionHttp(arena.allocator(), resolved.connection, resolved.endpoint.?, .transcribe)).?;
    defer scoped.deinit();
    try std.testing.expect(scoped.config.address_filter != null);
    try std.testing.expectEqualStrings("media", scoped.config.default_headers.?[0][1]);
    var overridden = requested;
    overridden.api_key = "inline-key";
    try std.testing.expectError(error.InvalidTranscribingConfig, runtime.resolveTranscriberConfig(a, overridden));
}

test "asset producer runtime resolves a managed reader connection" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"image":{"kind":"inference","capabilities":["models.read"],"inference":{"provider":"openai","url":"https://image.internal/v1","api_key":"fixture-key","headers":{"X-Team":"documents"}}}}}
    );
    defer config.deinit();
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .inference_connections = &config.connections });
    defer runtime.deinit();
    const requested: readers.Config = .{ .provider = .openai, .model = "connections/image/models/gpt-4.1" };
    var resolved = try runtime.resolveReaderConfig(a, requested);
    defer resolved.deinit(a);
    try std.testing.expectEqualStrings("gpt-4.1", resolved.config.model.?);
    try std.testing.expectEqualStrings("https://image.internal/v1", resolved.config.base_url.?);
    try std.testing.expectEqualStrings("fixture-key", resolved.config.api_key.?);
    try std.testing.expectEqualStrings("documents", resolved.connection.?.config.headers.get("X-Team").?);
    var overridden = requested;
    overridden.base_url = "https://caller.internal";
    try std.testing.expectError(error.InvalidReaderConfig, runtime.resolveReaderConfig(a, overridden));
}

test "asset producer runtime resolves a managed reader connection for Cloudflare chat after rotation" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"workers":{"kind":"inference","capabilities":["models.read"],"inference":{"provider":"cloudflare","account_id":"worker-account","gateway_id":"worker-gateway","api_key":"fixture-key"}}}}
    );
    defer config.deinit();
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .inference_connections = &config.connections });
    defer runtime.deinit();
    const recipe =
        \\{"type":"reader","config":{"provider":"cloudflare","model":"connections/workers/models/@cf/vendor/old"}}
    ;
    const policy =
        \\{"invocation_model":"connections/workers/models/@cf/mistralai/mistral-small-3.1-24b-instruct"}
    ;
    var invocation = try asset_producer.parseInvocation(a, recipe, policy);
    defer invocation.deinit(a);
    var parsed = try std.json.parseFromSlice(readers.Config, a, invocation.config_json, .{});
    defer parsed.deinit();
    var resolved = try runtime.resolveReaderConfig(a, parsed.value);
    defer resolved.deinit(a);
    try std.testing.expectEqualStrings("@cf/mistralai/mistral-small-3.1-24b-instruct", resolved.config.model.?);
    try std.testing.expectEqualStrings("https://api.cloudflare.com/client/v4/accounts/worker-account/ai/v1", resolved.endpoint.?);
    try std.testing.expectEqualStrings(resolved.endpoint.?, resolved.config.base_url.?);
    try std.testing.expectEqualStrings("fixture-key", resolved.config.api_key.?);
    try std.testing.expectEqualStrings("worker-gateway", resolved.config.gateway_id.?);
}

test "asset producer runtime resolves native extraction through the configured inference connection" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"runtime":{"kind":"inference","capabilities":["models.extract"],"inference":{"provider":"antfly","url":"https://extract.internal/ai/v1","headers":{"X-Team":"runtime-docs"}}},"workers":{"kind":"inference","capabilities":["models.extract"],"inference":{"provider":"cloudflare","account_id":"worker-account","gateway_id":"worker-gateway","url":"https://gateway.internal/extract","api_key":"fixture-token","allow_private_ips":false,"headers":{"X-Team":"documents"},"attribution":{"header":"X-Billing-Team","workloads":{"index_extract/receipts":"receipt-team"}}}}}}
    );
    defer config.deinit();
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .inference_connections = &config.connections });
    defer runtime.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var context: Runtime.ExtractorConnectionContext = .{ .arena = arena.allocator() };
    var cfg = try runtime.parseExtractorConfig(a,
        \\{"provider":"cloudflare","model":"connections/workers/models/@cf/cloudflare/clairic","schema_version":2}
    , &context, true);
    defer cfg.deinit(a);
    try std.testing.expectEqualStrings("@cf/cloudflare/clairic", cfg.model);
    try std.testing.expectEqualStrings("https://gateway.internal/extract", cfg.url);
    try std.testing.expectEqualStrings("worker-account", cfg.account_id.?);
    try std.testing.expectEqualStrings("worker-gateway", cfg.gateway_id.?);
    try std.testing.expectEqualStrings("fixture-token", cfg.api_key.?);
    try std.testing.expectEqual(@as(u32, 2), cfg.schema_version);
    try std.testing.expectEqualStrings("documents", context.connection.?.config.headers.get("X-Team").?);
    try std.testing.expectError(error.InferenceAttributionDenied, runtime.inferenceConnectionHttp(context.arena, context.connection, cfg.url, .extract));
    runtime.enable_index_attribution = true;
    runtime.execution.routing.source_table = "receipts";
    var scoped = (try runtime.inferenceConnectionHttp(context.arena, context.connection, cfg.url, .extract)).?;
    defer scoped.deinit();
    try std.testing.expect(scoped.config.address_filter != null);
    const headers = scoped.config.default_headers.?;
    try std.testing.expectEqualStrings("documents", headers[0][1]);
    try std.testing.expectEqualStrings("receipt-team", headers[1][1]);
    try std.testing.expectError(error.InvalidExtractionConfig, runtime.parseExtractorConfig(a,
        \\{"provider":"cloudflare","model":"connections/workers/models/@cf/cloudflare/clairic","api_url":"https://caller.internal"}
    , null, true));
    try std.testing.expectError(error.ModelTaskMismatch, runtime.parseExtractorConfig(a,
        \\{"provider":"pioneer","model":"connections/workers/models/@cf/cloudflare/clairic"}
    , null, true));
    var antfly_context: Runtime.ExtractorConnectionContext = .{ .arena = arena.allocator() };
    var antfly_cfg = try runtime.parseExtractorConfig(a,
        \\{"provider":"antfly","model":"connections/runtime/models/entities"}
    , &antfly_context, true);
    defer antfly_cfg.deinit(a);
    var antfly_scoped = try Runtime.ScopedExtractorTransport.init(&runtime, antfly_context.arena, antfly_context.connection, antfly_cfg.url);
    defer antfly_scoped.deinit();
    const antfly_transport = antfly_scoped.view(&runtime);
    try std.testing.expect(antfly_transport.cache != runtime.capabilityCache());
    try std.testing.expectEqualStrings("entities", antfly_cfg.model);
    try std.testing.expectEqualStrings("https://extract.internal/ai/v1", antfly_cfg.url);
    try std.testing.expect(antfly_cfg.api_key == null);
    try std.testing.expectEqualStrings("runtime-docs", antfly_transport.http.config.default_headers.?[0][1]);
}

test "asset producer runtime invocation context can only tighten configured controls" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var configured_canceled = std.atomic.Value(bool).init(false);
    var invocation_canceled = std.atomic.Value(bool).init(false);
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    runtime.execution.deadline_ns = 200;
    runtime.execution.cancellation = CancellationToken.fromAtomic(&configured_canceled);
    runtime.execution.max_response_bytes = 1024;

    var cancellation: Runtime.RuntimeInvocationCancellation = undefined;
    const scoped = Runtime.invocationRuntime(&runtime, .{
        .deadline_ns = 300,
        .cancellation = CancellationToken.fromAtomic(&invocation_canceled),
        .max_response_bytes = 2048,
    }, &cancellation);
    try std.testing.expectEqual(@as(?u64, 200), scoped.execution.deadline_ns);
    try std.testing.expectEqual(@as(?usize, 1024), scoped.execution.max_response_bytes);
    try std.testing.expect(!scoped.execution.cancellation.isCancelled());
    invocation_canceled.store(true, .release);
    try std.testing.expect(scoped.execution.cancellation.isCancelled());
    invocation_canceled.store(false, .release);
    configured_canceled.store(true, .release);
    try std.testing.expect(scoped.execution.cancellation.isCancelled());
}

const producer_config = @import("generating/producer_config.zig");
const GeneratorToolOutput = producer_config.ToolOutput;
const GeneratorProducerConfig = producer_config.Config;
const parseGeneratorProducerConfig = producer_config.parse;
const generatorConfigFromValue = producer_config.generatorConfigFromValue;
const forcedToolName = producer_config.forcedToolName;

fn jsonStringField(value: std.json.Value, field: []const u8) ?[]const u8 {
    if (value != .object) return null;
    const found = value.object.get(field) orelse return null;
    return if (found == .string) found.string else null;
}

fn toolCallArgumentsOutputAlloc(alloc: Allocator, calls: []const generating_runtime.ToolCall, expected_name: ?[]const u8) ![]u8 {
    for (calls) |call| {
        if (expected_name) |name| {
            if (!std.mem.eql(u8, call.name, name)) continue;
        }
        return try alloc.dupe(u8, call.arguments);
    }
    return error.MissingToolCall;
}

fn isLocalReaderProvider(provider: readers.Provider, url: ?[]const u8) bool {
    return provider == .apple or (provider == .antfly and url == null);
}

fn isLocalTranscriberProvider(provider: transcribing.Provider, url: ?[]const u8) bool {
    return provider == .antfly and url == null;
}

/// A transcriber's `transcribing.Config` from its stored producer JSON.
fn parseTranscriberConfigAlloc(alloc: Allocator, config_json: []const u8) !std.json.Parsed(transcribing.Config) {
    return record_reader.parseFromSlice(transcribing.Config, alloc, config_json, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
}

// Local callbacks retain their URL contract. Adapt caller-owned recordings at
// this one boundary for single and batched calls; never fetch a private source
// again or accept untrusted media through a batch shortcut.
fn localTranscriberSourceAlloc(alloc: Allocator, request: asset_producer.Request, max_download_bytes: ?usize) !?[]u8 {
    if (request.media.len == 0) return null;
    if (!request.inline_media_trusted) return error.UntrustedInlineMedia;
    if (request.media.len != 1) return error.UnsupportedTranscriptionMedia;
    const media = request.media[0];
    return try transcribing.inlineAudioSourceAlloc(alloc, media.bytes, media.mime_type, max_download_bytes);
}

fn requiredAntflyTranscriberModel(cfg: transcribing.Config) ![]const u8 {
    if (cfg.provider != .antfly) return error.InvalidTranscribingConfig;
    const model = cfg.model orelse return error.InvalidTranscribingConfig;
    const canonical = std.mem.trim(u8, model, " \t\r\n");
    if (canonical.len == 0) return error.InvalidTranscribingConfig;
    return canonical;
}

test "antfly transcription requires an explicit routing model" {
    try std.testing.expectError(
        error.InvalidTranscribingConfig,
        requiredAntflyTranscriberModel(.{ .provider = .antfly }),
    );
    try std.testing.expectError(
        error.InvalidTranscribingConfig,
        requiredAntflyTranscriberModel(.{ .provider = .antfly, .model = " \t" }),
    );
    try std.testing.expectEqualStrings(
        "openai/whisper-tiny",
        try requiredAntflyTranscriberModel(.{ .provider = .antfly, .model = "openai/whisper-tiny" }),
    );
}

test "asset producer runtime routes every remote model family through the distributed default before admission" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.init(alloc, io_impl.io());
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{
        .inference_api_url = "https://inference.example/ai/v1",
        .source_table = "docs",
    });
    defer runtime.deinit();
    const producer = runtime.producer();

    const requests = [_]asset_producer.Request{
        .{ .producer_type = .reader, .config_json = "{\"provider\":\"antfly\",\"model\":\"reader\"}", .source_text = "image" },
        .{ .producer_type = .generator, .config_json = "{\"provider\":\"antfly\",\"model\":\"generator\"}", .source_text = "prompt" },
        .{ .producer_type = .extractor, .config_json = "{\"provider\":\"antfly\",\"model\":\"extractor\"}", .source_text = "content" },
        .{ .producer_type = .transcriber, .config_json = "{\"provider\":\"antfly\",\"model\":\"transcriber\"}", .source_text = "audio" },
    };
    for (requests) |request| {
        const plan = try producer.invocationMemoryForRequests(alloc, &.{request});
        try std.testing.expect(plan.fixed_bytes > 0);
    }
}

fn isLocalExtractionProvider(provider: extracting.Provider, url: ?[]const u8) bool {
    return provider == .antfly and url == null;
}

fn optionalStringsEqual(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

/// Request-owned copies of fixed-size capability lease values. `slice()` on a
/// RoutingToken or CapabilityRevision points into that struct, so assigning a
/// slice captured from a block-local lease would leave an HTTP config pointing
/// at expired stack storage before the request is sent.
const CapabilityLeaseFields = struct {
    token: ?remote_capabilities.RoutingToken = null,
    revision: ?remote_capabilities.CapabilityRevision = null,

    fn init(lease: remote_capabilities.CapabilityLease) CapabilityLeaseFields {
        return .{
            .token = lease.routing_token,
            .revision = lease.descriptor_revision,
        };
    }

    fn apply(self: *const CapabilityLeaseFields, cfg: anytype) void {
        cfg.capability_token = if (self.token) |*value| value.slice() else null;
        cfg.capability_revision = if (self.revision) |*value| value.slice() else null;
    }
};

test "capability lease HTTP fields own storage beyond the lease stack frame" {
    const lease = remote_capabilities.CapabilityLease{
        .capabilities = null,
        .routing_token = try remote_capabilities.RoutingToken.init("route-token"),
        .descriptor_revision = try remote_capabilities.CapabilityRevision.init(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ),
    };
    var fields = CapabilityLeaseFields.init(lease);
    var cfg = readers.Config{ .provider = .antfly };
    fields.apply(&cfg);
    try std.testing.expectEqualStrings("route-token", cfg.capability_token.?);
    try std.testing.expectEqualStrings(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        cfg.capability_revision.?,
    );
    try std.testing.expect(cfg.capability_token.?.ptr != lease.routing_token.?.slice().ptr);
    try std.testing.expect(cfg.capability_revision.?.ptr != lease.descriptor_revision.?.slice().ptr);
}

fn replaceCapabilityLeaseFields(
    alloc: Allocator,
    cfg: anytype,
    lease: remote_capabilities.CapabilityLease,
) !void {
    const new_token = if (lease.routing_token) |token|
        try alloc.dupe(u8, token.slice())
    else
        null;
    errdefer if (new_token) |value| alloc.free(value);
    const new_revision = if (lease.descriptor_revision) |revision|
        try alloc.dupe(u8, revision.slice())
    else
        null;
    errdefer if (new_revision) |value| alloc.free(value);

    if (cfg.capability_token) |value| alloc.free(@constCast(value));
    if (cfg.capability_revision) |value| alloc.free(@constCast(value));
    cfg.capability_token = new_token;
    cfg.capability_revision = new_revision;
}

fn readerResultMatchesImageIdentity(result: readers.Result, image: readers.EncodedImage) bool {
    return std.mem.eql(u8, result.item_id, image.item_id) and
        optionalStringsEqual(result.source_fingerprint, image.source_fingerprint) and
        result.page_number == image.page_number;
}

fn readerResultMatchesRasterIdentity(result: readers.Result, raster: readers.RasterImage) bool {
    return std.mem.eql(u8, result.item_id, raster.item_id) and
        optionalStringsEqual(result.source_fingerprint, raster.source_fingerprint) and
        result.page_number == raster.page_number;
}

/// Mirrors the native Florence chunk policy at the caller boundary. Keeping
/// the exact environment contract here prevents an outer 64-image invocation
/// from being silently repartitioned into differently attributed inner
/// chunks. The server retains the same hard ceiling independently.
fn localReaderBatchMaxImages() usize {
    return reader_config.nativeBatchSize(platform.env.getenvUsize("ANTFLY_INFERENCE_READ_BATCH_SIZE"));
}

fn readerBatchEnd(fingerprints: []const ?[]const u8, start: usize, max_images: usize) usize {
    std.debug.assert(start < fingerprints.len);
    std.debug.assert(max_images > 0);
    const limit = @min(start +| max_images, fingerprints.len);
    var end = start + 1;
    while (end < limit and optionalStringsEqual(fingerprints[start], fingerprints[end])) : (end += 1) {}
    return end;
}

fn encodedReaderBatchEnd(
    images: []const readers.EncodedImage,
    start: usize,
    capabilities: inference_work.BatchCapabilities,
    transport: inference_work.AttachmentTransport,
) !usize {
    const item_end = @min(start +| capabilities.max_items, images.len);
    var end = start;
    var bytes: usize = 0;
    var pixels: u64 = 0;
    while (end < item_end) : (end += 1) {
        const resident = transport.wireSize(
            images[end].bytes.len,
            images[end].mime_type.len,
        ) catch break;
        const next = std.math.add(usize, bytes, resident) catch break;
        const item_pixels = try inference_work.encodedImagePixels(images[end].mime_type, images[end].bytes);
        const next_pixels = std.math.add(u64, pixels, item_pixels) catch break;
        if (capabilities.max_encoded_media_bytes) |limit| {
            if (next > limit and end > start) break;
        }
        if (capabilities.max_decoded_pixels) |limit| {
            if (next_pixels > limit) {
                if (end == start) return error.InferenceDecodedPixelsExceeded;
                break;
            }
        }
        bytes = next;
        pixels = next_pixels;
    }
    return @max(start + 1, end);
}

const GeneratorItemShape = struct {
    modalities: inference_work.Modalities = .{},
    text_bytes: usize = 0,
    encoded_media_bytes: usize = 0,
    decoded_pixels: u64 = 0,
    media_parts: usize = 0,
};

fn mergeInferenceModalities(
    target: *inference_work.Modalities,
    value: inference_work.Modalities,
) void {
    const target_bits: u8 = @bitCast(target.*);
    const value_bits: u8 = @bitCast(value);
    target.* = @bitCast(target_bits | value_bits);
}

fn modalityForGeneratorMime(mime_type: []const u8) !inference_work.Modalities {
    const essence = inference_work.mimeTypeEssence(mime_type) catch
        return error.UnsupportedInferenceMimeType;
    if (std.ascii.startsWithIgnoreCase(essence, "image/")) return .{ .image = true };
    if (std.ascii.startsWithIgnoreCase(essence, "audio/")) return .{ .audio = true };
    if (std.ascii.eqlIgnoreCase(essence, "text/plain")) return .{ .text = true };
    if (std.ascii.eqlIgnoreCase(essence, "application/pdf")) return .{ .document = true };
    return error.UnsupportedInferenceMimeType;
}

fn validateEncodedMedia(media: asset_producer.EncodedMedia) !void {
    if (media.bytes.len == 0) return error.InvalidInferenceMedia;
    _ = inference_work.mimeTypeEssence(media.mime_type) catch
        return error.UnsupportedInferenceMimeType;
}

test "asset producer runtime rejects empty borrowed media" {
    try std.testing.expectError(
        error.InvalidInferenceMedia,
        validateEncodedMedia(.{ .bytes = &.{}, .mime_type = "image/png" }),
    );
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        validateEncodedMedia(.{ .bytes = "png", .mime_type = "" }),
    );
}

fn dataUriMimeType(uri: []const u8) ?[]const u8 {
    const parsed = inference_work.parseInlineDataUri(uri) catch return null;
    return if (parsed) |value| value.mime_type else null;
}

fn dataUriDecodedSize(uri: []const u8) !?usize {
    const parsed = (try inference_work.parseInlineDataUri(uri)) orelse return null;
    return parsed.decoded_size;
}

/// Validate the complete padded standard-base64 representation without
/// allocating its decoded payload. Return the exact decoded size.
fn validateStandardBase64(data: []const u8) !usize {
    return inference_work.validateCanonicalStandardBase64(data);
}

// Admission is defined in terms of the representation resident at the task
// boundary. Inline strings coexist with their decoded buffers, so charge the
// encoded source length after validating it rather than only its decoded size.
fn dataUriResidentSize(uri: []const u8) !?usize {
    const decoded_size = (try dataUriDecodedSize(uri)) orelse return null;
    if (decoded_size == 0) return error.InvalidDataURI;
    return uri.len;
}

fn inlineBase64ResidentSize(data: []const u8) !usize {
    if (try dataUriResidentSize(data)) |bytes| return bytes;
    if (try validateStandardBase64(data) == 0) return error.InvalidDataURI;
    return data.len;
}

fn inlineImagePixelsAlloc(
    alloc: Allocator,
    declared_mime_type: []const u8,
    encoded: []const u8,
) !u64 {
    if (try inference_work.parseInlineDataUri(encoded)) |_| {
        var decoded = try inference_work.decodeInlineDataUriAlloc(alloc, encoded);
        defer decoded.deinit(alloc);
        if (declared_mime_type.len > 0 and !inference_work.mediaTypesCompatible(declared_mime_type, decoded.mime_type))
            return error.InvalidInferenceMedia;
        return try inference_work.encodedImagePixels(decoded.mime_type, decoded.data);
    }
    const decoded_len = std.base64.standard.Decoder.calcSizeForSlice(encoded) catch
        return error.InvalidDataURI;
    if (decoded_len == 0) return error.InvalidDataURI;
    const decoded = try alloc.alloc(u8, decoded_len);
    defer alloc.free(decoded);
    std.base64.standard.Decoder.decode(decoded, encoded) catch return error.InvalidDataURI;
    return try inference_work.encodedImagePixels(declared_mime_type, decoded);
}

const ExtractorPromptDigest = [std.crypto.hash.sha2.Sha256.digest_length]u8;

const ProducerItemDiscovery = struct {
    shape: remote_capabilities.DiscoveryShape,
    media_prompt: ?ExtractorPromptDigest = null,
};

fn producerItemDiscovery(alloc: Allocator, request: asset_producer.Request) !ProducerItemDiscovery {
    const shape = try producerDiscoveryShape(alloc, &.{request});
    return .{
        .shape = shape,
        .media_prompt = if (request.producer_type == .extractor and shape.media)
            try extractorMediaPromptDigest(alloc, request)
        else
            null,
    };
}

fn homogeneousDiscoveryShape(alloc: Allocator, requests: []const asset_producer.Request) !remote_capabilities.DiscoveryShape {
    if (requests.len == 0) return .{ .items = 1, .output_tokens = 0 };
    const first = try producerItemDiscovery(alloc, requests[0]);
    return try extendDiscoveryShape(alloc, first, requests[1..]);
}

fn sameDiscoveryModalities(lhs: remote_capabilities.DiscoveryShape, rhs: remote_capabilities.DiscoveryShape) bool {
    return lhs.media == rhs.media and @as(u8, @bitCast(lhs.modalities)) == @as(u8, @bitCast(rhs.modalities));
}

fn extendDiscoveryShape(alloc: Allocator, first: ProducerItemDiscovery, rest: []const asset_producer.Request) !remote_capabilities.DiscoveryShape {
    var shape = first.shape;
    for (rest) |request| {
        const item = try producerItemDiscovery(alloc, request);
        if (!sameDiscoveryModalities(first.shape, item.shape) or !std.meta.eql(first.media_prompt, item.media_prompt)) break;
        shape.items += 1;
    }
    return shape;
}

fn extractorMediaPromptDigest(alloc: Allocator, request: asset_producer.Request) !ExtractorPromptDigest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    if (request.source_parts_json) |raw| {
        const parts_json = std.mem.trimStart(u8, raw, " \t\r\n");
        if (std.mem.startsWith(u8, parts_json, "[")) {
            const PromptPart = struct { type: ?[]const u8 = null, text: ?[]const u8 = null };
            const parts = try record_reader.parseFromSlice([]const PromptPart, alloc, parts_json, .{ .ignore_unknown_fields = true });
            defer parts.deinit();
            var has_text = false;
            for (parts.value) |part| {
                if (!std.mem.eql(u8, part.type orelse continue, "text")) continue;
                const value = part.text orelse continue;
                if (has_text) hash.update("\n");
                hash.update(value);
                has_text = has_text or value.len != 0;
            }
        } else hash.update(if (raw.len != 0) raw else request.source_text);
    } else hash.update(request.source_text);
    var digest: ExtractorPromptDigest = undefined;
    hash.final(&digest);
    return digest;
}

fn producerDiscoveryShape(alloc: Allocator, requests: []const asset_producer.Request) !remote_capabilities.DiscoveryShape {
    var shape: remote_capabilities.DiscoveryShape = .{ .items = @max(1, requests.len), .output_tokens = 0 };
    const Part = struct {
        type: ?[]const u8 = null,
        mime_type: ?[]const u8 = null,
        url: ?[]const u8 = null,
        data: ?[]const u8 = null,
    };
    for (requests) |request| {
        for (request.media) |media| {
            shape.media = true;
            if (inference_work.modalityForMimeType(media.mime_type)) |modalities|
                mergeInferenceModalities(&shape.modalities, modalities);
        }
        if (request.source_parts_json) |raw| {
            const parts_json = std.mem.trimStart(u8, raw, " \t\r\n");
            if (parts_json.len == 0 or parts_json[0] != '[') {
                const extraction = request.producer_type == .extractor and raw.len != 0;
                shape.modalities.text = shape.modalities.text or
                    (if (extraction) true else request.source_text.len != 0);
                continue;
            }
            var parts = try record_reader.parseFromSlice([]const Part, alloc, parts_json, .{ .ignore_unknown_fields = true });
            defer parts.deinit();
            var has_content = request.media.len != 0;
            for (parts.value) |part| {
                const kind = part.type orelse continue;
                has_content = has_content or !std.mem.eql(u8, kind, "metadata");
                if (std.mem.eql(u8, kind, "text")) {
                    shape.modalities.text = true;
                } else if (std.mem.eql(u8, kind, "image_url")) {
                    shape.media = true;
                    shape.modalities.image = true;
                } else if (std.mem.eql(u8, kind, "media")) {
                    shape.media = true;
                    const mime = part.mime_type orelse remote_capabilities.inlineDiscoveryMime(part.url orelse part.data orelse "");
                    if (mime) |mime_type| {
                        if (inference_work.modalityForMimeType(mime_type)) |modalities|
                            mergeInferenceModalities(&shape.modalities, modalities);
                    }
                }
            }
            if (request.producer_type == .generator and !has_content)
                shape.modalities.text = shape.modalities.text or request.source_text.len != 0;
        } else {
            // OCR metadata prototypes describe an image before any bytes are rendered.
            if (request.producer_type == .extractor and request.media.len == 0 and request.source_text.len == 0) {
                if (inference_work.modalityForMimeType(request.content_type)) |modalities| {
                    mergeInferenceModalities(&shape.modalities, modalities);
                    shape.media = shape.media or @as(u8, @bitCast(modalities)) & ~@as(u8, 1) != 0;
                }
            }
            shape.modalities.text = shape.modalities.text or ((request.producer_type == .extractor or request.media.len == 0) and request.source_text.len != 0);
        }
    }
    return shape;
}

test "asset producer runtime separates extractor media prompts during discovery" {
    const alloc = std.testing.allocator;
    const media = &.{asset_producer.EncodedMedia{ .bytes = "", .mime_type = "image/png" }};
    const first: asset_producer.Request = .{
        .producer_type = .extractor,
        .config_json = "{}",
        .source_text = "read",
        .media = media,
    };
    var same = first;
    same.source_parts_json = "[{\"type\":\"text\",\"text\":\"read\"}]";
    var other = first;
    other.source_text = "describe";
    const window = try homogeneousDiscoveryShape(alloc, &.{ first, same, other });
    try std.testing.expectEqual(@as(usize, 2), window.items);
    try std.testing.expect(window.media and window.modalities.image);
}

test "asset producer runtime discovers inferred media and OCR prototypes" {
    const alloc = std.testing.allocator;
    var request: asset_producer.Request = .{
        .producer_type = .extractor,
        .config_json = "{}",
        .source_text = "",
        .source_parts_json = "[{\"type\":\"text\",\"text\":\"extract\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,AA==\"}]",
    };
    const shape = try producerDiscoveryShape(alloc, &.{request});
    try std.testing.expect(shape.media and shape.modalities.text and shape.modalities.image);
    request.source_parts_json = null;
    request.content_type = "image/png";
    const prototype = try producerDiscoveryShape(alloc, &.{request});
    try std.testing.expect(prototype.media and prototype.modalities.image and !prototype.modalities.text);

    var header: [64]u8 = undefined;
    const unknown = remote_capabilities.DiscoveryShape{ .items = 1, .media = true, .modalities = .{ .text = true }, .output_tokens = 0 };
    try std.testing.expectEqualStrings("4:1:1:0:-", try unknown.formatHeader(&header));
}

test "asset producer runtime discovers structured media without fallback text" {
    const alloc = std.testing.allocator;
    const parts = "[{\"type\":\"image_url\",\"image_url\":{\"url\":\"https://example.test/image\"}}]";
    for ([_]asset_producer.ProducerType{ .generator, .extractor }) |producer_type| {
        const structured: asset_producer.Request = .{
            .producer_type = producer_type,
            .config_json = "{}",
            .source_text = "fallback",
            .source_parts_json = parts,
        };
        var plain = structured;
        plain.source_parts_json = null;
        const media_shape = try homogeneousDiscoveryShape(alloc, &.{ structured, plain, plain });
        try std.testing.expectEqual(@as(usize, 1), media_shape.items);
        try std.testing.expect(media_shape.media and media_shape.modalities.image);
        try std.testing.expect(!media_shape.modalities.text);
        const text_shape = try homogeneousDiscoveryShape(alloc, &.{ plain, plain });
        try std.testing.expectEqual(@as(usize, 2), text_shape.items);
        try std.testing.expect(text_shape.modalities.text and !text_shape.media);
    }
}

fn discoveryOutputTokens(value: ?i64) ?usize {
    return if (value) |tokens| std.math.cast(usize, tokens) else null;
}

fn remoteAttachmentTransport(capabilities: ?inference_work.InferenceCapabilities, fallback: inference_work.AttachmentTransport) inference_work.AttachmentTransport {
    return if (capabilities != null and capabilities.?.framed_attachments) .segmented_framed_binary else fallback;
}

fn extractorAttachmentTransport(cfg: extracting.Config) inference_work.AttachmentTransport {
    return if (isLocalExtractionProvider(cfg.provider, cfg.resolvedUrl()))
        .borrowed_binary
    else if (cfg.provider == .antfly and cfg.framed_attachments)
        .segmented_framed_binary
    else
        .base64_payload;
}

fn generatorRequestShape(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    request: asset_producer.Request,
    encoded_byte_limit: ?usize,
) !GeneratorItemShape {
    var shape = GeneratorItemShape{};
    if (request.source_parts_json) |raw_parts| {
        const parts = try parseGeneratorContentParts(alloc, request.source_text, raw_parts, &.{}, false);
        defer freeGeneratorContentParts(alloc, parts);
        for (parts) |part| switch (part) {
            .text => |text| {
                shape.modalities.text = true;
                shape.text_bytes = std.math.add(usize, shape.text_bytes, text.len) catch
                    return error.InferenceTextBytesExceeded;
                try capabilities.validateMimeType("text/plain");
            },
            .image_url => |image| {
                shape.modalities.image = true;
                shape.media_parts += 1;
                if (dataUriMimeType(image.url)) |mime_type| try capabilities.validateMimeType(mime_type);
                if (try dataUriResidentSize(image.url)) |media_bytes| {
                    shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, media_bytes) catch
                        return error.InferenceEncodedBytesExceeded;
                    if (encoded_byte_limit) |limit| {
                        if (shape.encoded_media_bytes > limit) return error.InferenceEncodedBytesExceeded;
                    }
                    const pixels = try inlineImagePixelsAlloc(alloc, dataUriMimeType(image.url).?, image.url);
                    shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                        return error.InferenceDecodedPixelsExceeded;
                }
            },
            .media => |media| {
                shape.media_parts += 1;
                if (media.mime_type.len == 0) return error.UnsupportedInferenceMimeType;
                try capabilities.validateMimeType(media.mime_type);
                mergeInferenceModalities(&shape.modalities, try modalityForGeneratorMime(media.mime_type));
                const media_bytes = if (media.url) |url|
                    (try dataUriResidentSize(url)) orelse 0
                else
                    try inlineBase64ResidentSize(media.data);
                shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, media_bytes) catch
                    return error.InferenceEncodedBytesExceeded;
                if (encoded_byte_limit) |limit| {
                    if (shape.encoded_media_bytes > limit) return error.InferenceEncodedBytesExceeded;
                }
                const essence = inference_work.mimeTypeEssence(media.mime_type) catch
                    return error.UnsupportedInferenceMimeType;
                if (std.ascii.startsWithIgnoreCase(essence, "image/")) {
                    const inline_value = media.url orelse media.data;
                    if (media.url == null or dataUriMimeType(inline_value) != null) {
                        const pixels = try inlineImagePixelsAlloc(alloc, media.mime_type, inline_value);
                        shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                            return error.InferenceDecodedPixelsExceeded;
                    }
                }
            },
        };
    } else {
        shape.modalities.text = true;
        shape.text_bytes = request.source_text.len;
        try capabilities.validateMimeType("text/plain");
    }
    for (request.media) |media| {
        try validateEncodedMedia(media);
        try capabilities.validateMimeType(media.mime_type);
        mergeInferenceModalities(&shape.modalities, try modalityForGeneratorMime(media.mime_type));
        shape.media_parts += 1;
        const resident = try attachment_transport.wireSize(media.bytes.len, media.mime_type.len);
        shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, resident) catch
            return error.InferenceEncodedBytesExceeded;
        if (encoded_byte_limit) |limit| {
            if (shape.encoded_media_bytes > limit) return error.InferenceEncodedBytesExceeded;
        }
        const essence = inference_work.mimeTypeEssence(media.mime_type) catch
            return error.UnsupportedInferenceMimeType;
        if (std.ascii.startsWithIgnoreCase(essence, "image/")) {
            const pixels = try inference_work.encodedImagePixels(media.mime_type, media.bytes);
            shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                return error.InferenceDecodedPixelsExceeded;
        }
    }
    return shape;
}

fn validateGeneratorInvocation(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
) !void {
    var invocation = inference_work.InvocationShape{ .item_count = requests.len };
    for (requests) |request| {
        const remaining_bytes = if (capabilities.batch.max_encoded_media_bytes) |limit|
            limit -| invocation.encoded_media_bytes
        else
            null;
        const item = try generatorRequestShape(alloc, capabilities, attachment_transport, request, remaining_bytes);
        mergeInferenceModalities(&invocation.modalities, item.modalities);
        invocation.text_bytes = std.math.add(usize, invocation.text_bytes, item.text_bytes) catch
            return error.InferenceTextBytesExceeded;
        invocation.max_text_bytes_per_item = @max(invocation.max_text_bytes_per_item, item.text_bytes);
        invocation.encoded_media_bytes = std.math.add(usize, invocation.encoded_media_bytes, item.encoded_media_bytes) catch
            return error.InferenceEncodedBytesExceeded;
        invocation.decoded_pixels = std.math.add(u64, invocation.decoded_pixels, item.decoded_pixels) catch
            return error.InferenceDecodedPixelsExceeded;
        invocation.max_media_parts_per_item = @max(invocation.max_media_parts_per_item, item.media_parts);
    }
    try capabilities.validateInvocation(.generate, invocation);
}

const ExtractorItemShape = struct {
    modalities: inference_work.Modalities = .{},
    encoded_media_bytes: usize = 0,
    decoded_pixels: u64 = 0,
    media_parts: usize = 0,
    prompt: []u8,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.prompt);
        self.* = undefined;
    }
};

fn addExtractorMediaShape(
    capabilities: inference_work.InferenceCapabilities,
    request: asset_producer.Request,
    shape: *ExtractorItemShape,
    mime_type: ?[]const u8,
    encoded_bytes: ?usize,
    decoded_pixels: ?u64,
    inline_data: bool,
) !void {
    if (inline_data and !request.inline_media_trusted) return error.UntrustedInlineMedia;
    if (mime_type) |mime| {
        if (!std.ascii.startsWithIgnoreCase(mime, "image/")) return error.UnsupportedInferenceMimeType;
        try capabilities.validateMimeType(mime);
    }
    shape.modalities.image = true;
    shape.media_parts = std.math.add(usize, shape.media_parts, 1) catch
        return error.InferenceMediaPartLimitExceeded;
    if (encoded_bytes) |bytes| shape.encoded_media_bytes = std.math.add(
        usize,
        shape.encoded_media_bytes,
        bytes,
    ) catch return error.InferenceEncodedBytesExceeded;
    if (decoded_pixels) |pixels| shape.decoded_pixels = std.math.add(
        u64,
        shape.decoded_pixels,
        pixels,
    ) catch return error.InferenceDecodedPixelsExceeded;
}

fn ensureExtractorEncodedBudget(
    shape: ExtractorItemShape,
    encoded_bytes: ?usize,
    encoded_byte_limit: ?usize,
) !void {
    const bytes = encoded_bytes orelse return;
    const limit = encoded_byte_limit orelse return;
    const next = std.math.add(usize, shape.encoded_media_bytes, bytes) catch
        return error.InferenceEncodedBytesExceeded;
    if (next > limit) return error.InferenceEncodedBytesExceeded;
}

fn extractorRequestShape(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    request: asset_producer.Request,
    encoded_byte_limit: ?usize,
) !ExtractorItemShape {
    var shape = ExtractorItemShape{ .prompt = try alloc.dupe(u8, "") };
    errdefer shape.deinit(alloc);
    var prompt = std.ArrayListUnmanaged(u8).empty;
    defer prompt.deinit(alloc);
    var parsed_parts_array = false;
    var saw_text_part = false;

    if (request.source_parts_json) |raw_parts| parts: {
        if (raw_parts.len == 0) break :parts;
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw_parts, .{});
        defer parsed.deinit();
        if (parsed.value != .array) {
            shape.modalities.text = true;
            try capabilities.validateMimeType("text/plain");
            break :parts;
        }
        parsed_parts_array = true;
        for (parsed.value.array.items) |part| {
            if (part != .object) return error.InvalidExtractionContent;
            const type_value = part.object.get("type") orelse return error.InvalidExtractionContent;
            if (type_value != .string) return error.InvalidExtractionContent;
            if (std.mem.eql(u8, type_value.string, "text")) {
                const text_value = part.object.get("text") orelse return error.InvalidExtractionContent;
                if (text_value != .string) return error.InvalidExtractionContent;
                saw_text_part = true;
                if (prompt.items.len > 0) try prompt.append(alloc, '\n');
                try prompt.appendSlice(alloc, text_value.string);
            } else if (std.mem.eql(u8, type_value.string, "image_url")) {
                const image_value = part.object.get("image_url") orelse return error.InvalidExtractionContent;
                const url = if (image_value == .string)
                    image_value.string
                else if (image_value == .object)
                    if (image_value.object.get("url")) |value|
                        if (value == .string) value.string else return error.InvalidExtractionContent
                    else
                        return error.InvalidExtractionContent
                else
                    return error.InvalidExtractionContent;
                const is_inline = dataUriMimeType(url) != null;
                const mime_type = dataUriMimeType(url);
                const encoded_bytes = try dataUriResidentSize(url);
                try ensureExtractorEncodedBudget(shape, encoded_bytes, encoded_byte_limit);
                try addExtractorMediaShape(
                    capabilities,
                    request,
                    &shape,
                    mime_type,
                    encoded_bytes,
                    if (is_inline) try inlineImagePixelsAlloc(alloc, mime_type.?, url) else null,
                    is_inline,
                );
            } else if (std.mem.eql(u8, type_value.string, "media")) {
                const declared_mime = if (part.object.get("mime_type")) |value|
                    if (value == .string) value.string else return error.InvalidExtractionContent
                else
                    null;
                if (part.object.get("url")) |url_value| {
                    if (url_value != .string) return error.InvalidExtractionContent;
                    const inferred_mime = dataUriMimeType(url_value.string);
                    const effective_mime = declared_mime orelse inferred_mime;
                    const encoded_bytes = try dataUriResidentSize(url_value.string);
                    try ensureExtractorEncodedBudget(shape, encoded_bytes, encoded_byte_limit);
                    try addExtractorMediaShape(
                        capabilities,
                        request,
                        &shape,
                        effective_mime,
                        encoded_bytes,
                        if (inferred_mime != null) try inlineImagePixelsAlloc(alloc, effective_mime.?, url_value.string) else null,
                        inferred_mime != null,
                    );
                } else if (part.object.get("data")) |data_value| {
                    if (data_value != .string) return error.InvalidExtractionContent;
                    const inferred_mime = dataUriMimeType(data_value.string);
                    const effective_mime = declared_mime orelse inferred_mime;
                    const encoded_bytes = try inlineBase64ResidentSize(data_value.string);
                    try ensureExtractorEncodedBudget(shape, encoded_bytes, encoded_byte_limit);
                    try addExtractorMediaShape(
                        capabilities,
                        request,
                        &shape,
                        effective_mime,
                        encoded_bytes,
                        if (effective_mime) |mime| try inlineImagePixelsAlloc(alloc, mime, data_value.string) else null,
                        true,
                    );
                } else return error.InvalidExtractionContent;
            } else if (!std.mem.eql(u8, type_value.string, "metadata")) {
                return error.InvalidExtractionContent;
            }
        }
    } else {
        try prompt.appendSlice(alloc, request.source_text);
    }

    for (request.media) |media| {
        try validateEncodedMedia(media);
        const encoded_bytes = try attachment_transport.wireSize(media.bytes.len, media.mime_type.len);
        try ensureExtractorEncodedBudget(shape, encoded_bytes, encoded_byte_limit);
        try addExtractorMediaShape(
            capabilities,
            request,
            &shape,
            media.mime_type,
            encoded_bytes,
            try inference_work.encodedImagePixels(media.mime_type, media.bytes),
            true,
        );
    }

    if (shape.media_parts == 0) {
        if (parsed_parts_array and (!saw_text_part or prompt.items.len == 0)) return error.InvalidExtractionContent;
        shape.modalities.text = true;
        try capabilities.validateMimeType("text/plain");
    } else {
        const owned_prompt = try prompt.toOwnedSlice(alloc);
        alloc.free(shape.prompt);
        shape.prompt = owned_prompt;
    }
    return shape;
}

fn validateExtractorInvocation(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
) !void {
    if (capabilities.task != .extract or capabilities.result_cardinality != .one_per_item)
        return error.InvalidInferenceCapabilities;
    var invocation = inference_work.InvocationShape{ .item_count = requests.len };
    var uses_media: ?bool = null;
    for (requests) |request| {
        const remaining_bytes = if (capabilities.batch.max_encoded_media_bytes) |limit|
            limit -| invocation.encoded_media_bytes
        else
            null;
        var item = try extractorRequestShape(alloc, capabilities, attachment_transport, request, remaining_bytes);
        defer item.deinit(alloc);
        const item_uses_media = item.media_parts > 0;
        if (uses_media) |expected| {
            if (expected != item_uses_media) return error.BatchIncompatible;
        } else uses_media = item_uses_media;
        mergeInferenceModalities(&invocation.modalities, item.modalities);
        invocation.text_bytes = std.math.add(usize, invocation.text_bytes, item.prompt.len) catch
            return error.InferenceTextBytesExceeded;
        invocation.max_text_bytes_per_item = @max(invocation.max_text_bytes_per_item, item.prompt.len);
        invocation.schema_bytes = @max(invocation.schema_bytes, request.config_json.len);
        invocation.max_media_parts_per_item = @max(invocation.max_media_parts_per_item, item.media_parts);
        invocation.encoded_media_bytes = std.math.add(usize, invocation.encoded_media_bytes, item.encoded_media_bytes) catch
            return error.InferenceEncodedBytesExceeded;
        invocation.decoded_pixels = std.math.add(u64, invocation.decoded_pixels, item.decoded_pixels) catch
            return error.InferenceDecodedPixelsExceeded;
    }
    try capabilities.validateInvocation(.extract, invocation);
}

fn validateExtractorBatchCompatibility(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
) !void {
    if (capabilities.task != .extract or capabilities.result_cardinality != .one_per_item)
        return error.InvalidInferenceCapabilities;
    // An executor that advertises no batching (the GLiNER boundary contract:
    // mode = .none, max_items = 1 -- see resolvedExecutorBatchImplementation
    // in zig/pkg/inference/src/server/server.zig) is not a malformed
    // capability, it is simply not batchable. `extractorBatchMode` already
    // treats this as "return false, use sequential production" without
    // erroring; this gate must classify it the same way its caller
    // (`produceBatch`'s `error.BatchIncompatible => {}` fallback) expects, so
    // a direct `produceBatch`/`produceBatchReported` call against a
    // one-item-at-a-time executor degrades to sequential instead of
    // surfacing a hard failure.
    if (capabilities.batch.mode == .none) return error.BatchIncompatible;
    var uses_media: ?bool = null;
    var media_prompt: ?[]u8 = null;
    defer if (media_prompt) |prompt| alloc.free(prompt);
    for (requests) |request| {
        if (request.content_type.len > 0 and !isJsonContentType(request.content_type)) return error.BatchIncompatible;
        var item = try extractorRequestShape(alloc, capabilities, attachment_transport, request, capabilities.batch.max_encoded_media_bytes);
        defer item.deinit(alloc);
        const item_uses_media = item.media_parts > 0;
        if (uses_media) |expected| {
            if (expected != item_uses_media) return error.BatchIncompatible;
        } else uses_media = item_uses_media;
        if (item_uses_media) {
            if (media_prompt) |expected| {
                if (!std.mem.eql(u8, expected, item.prompt)) return error.BatchIncompatible;
            } else {
                media_prompt = try alloc.dupe(u8, item.prompt);
            }
        }
    }
}

fn validateExtractorBatchPlan(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
) !void {
    try validateExtractorBatchCompatibility(alloc, capabilities, attachment_transport, requests);
    var start: usize = 0;
    while (start < requests.len) {
        const end = try extractorBatchEnd(alloc, capabilities, attachment_transport, requests, start);
        try validateExtractorInvocation(alloc, capabilities, attachment_transport, requests[start..end]);
        start = end;
    }
}

test "asset producer runtime generator admission accepts PDF only for document-capable models" {
    const capabilities = inference_work.InferenceCapabilities{
        .task = .generate,
        .input_modalities = .{ .text = true, .document = true },
        .accepted_mime_types = .{ .text_plain = true, .application_pdf = true },
        .input_granularity = .document,
        .batch = .{ .mode = .serial_compatibility, .preferred_items = 1, .max_items = 2, .max_encoded_media_bytes = 16, .max_media_parts_per_item = 1 },
        .output = .generated_text,
    };
    const pdf = [_]u8{ '%', 'P', 'D', 'F' };
    const requests = [_]asset_producer.Request{.{
        .producer_type = .generator,
        .config_json = "{}",
        .source_text = "ocr",
        .media = &.{.{ .bytes = &pdf, .mime_type = "application/pdf" }},
    }};
    try validateGeneratorInvocation(std.testing.allocator, capabilities, .borrowed_binary, &requests);

    var image_only = capabilities;
    image_only.input_modalities = .{ .text = true, .image = true };
    image_only.accepted_mime_types = .{ .text_plain = true, .image_png = true };
    image_only.input_granularity = .page;
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        validateGeneratorInvocation(std.testing.allocator, image_only, .borrowed_binary, &requests),
    );
}

test "asset producer runtime generator admission accounts for resident inline media" {
    const data_uri = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    const capabilities = inference_work.InferenceCapabilities{
        .task = .generate,
        .input_modalities = .{ .text = true, .image = true },
        .accepted_mime_types = .{ .text_plain = true, .image_png = true },
        .input_granularity = .page,
        .batch = .{ .mode = .serial_compatibility, .preferred_items = 2, .max_items = 2, .max_encoded_media_bytes = data_uri.len + 1, .max_media_parts_per_item = 1 },
        .output = .generated_text,
    };
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "", .source_parts_json = "[{\"type\":\"text\",\"text\":\"ocr\"},{\"type\":\"image_url\",\"image_url\":{\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}}]" },
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "", .source_parts_json = "[{\"type\":\"text\",\"text\":\"ocr\"},{\"type\":\"image_url\",\"image_url\":{\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}}]" },
    };
    try std.testing.expectEqual(@as(usize, 1), try generatorBatchEnd(std.testing.allocator, capabilities, .base64_payload, &requests, 0));
    try validateGeneratorInvocation(std.testing.allocator, capabilities, .base64_payload, requests[0..1]);
    try std.testing.expectError(
        error.InferenceEncodedBytesExceeded,
        validateGeneratorInvocation(std.testing.allocator, capabilities, .base64_payload, &requests),
    );
    var pixel_limited = capabilities;
    pixel_limited.batch.max_encoded_media_bytes = null;
    pixel_limited.batch.max_decoded_pixels = 6;
    try std.testing.expectEqual(@as(usize, 1), try generatorBatchEnd(std.testing.allocator, pixel_limited, .base64_payload, &requests, 0));
    try std.testing.expectError(
        error.InferenceDecodedPixelsExceeded,
        validateGeneratorInvocation(std.testing.allocator, pixel_limited, .base64_payload, &requests),
    );
}

test "asset producer runtime media accounting follows attachment transport" {
    var bytes = @as([24]u8, @splat(0));
    @memcpy(bytes[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(bytes[12..16], "IHDR");
    std.mem.writeInt(u32, bytes[16..20], 2, .big);
    std.mem.writeInt(u32, bytes[20..24], 3, .big);
    const request = asset_producer.Request{
        .producer_type = .generator,
        .config_json = "{}",
        .source_text = "",
        .media = &.{.{ .bytes = &bytes, .mime_type = "image/png" }},
    };
    const capabilities = inference_work.InferenceCapabilities{
        .task = .generate,
        .input_modalities = .{ .text = true, .image = true },
        .accepted_mime_types = .{ .text_plain = true, .image_png = true },
        .input_granularity = .page,
        .batch = .{ .mode = .serial_compatibility, .preferred_items = 1, .max_items = 2, .max_encoded_media_bytes = 32, .max_media_parts_per_item = 1 },
        .output = .generated_text,
        .borrowed_attachments = false,
    };
    const encoded = try generatorRequestShape(std.testing.allocator, capabilities, .base64_payload, request, capabilities.batch.max_encoded_media_bytes);
    try std.testing.expectEqual(@as(usize, 32), encoded.encoded_media_bytes);

    const borrowed = try generatorRequestShape(std.testing.allocator, capabilities, .borrowed_binary, request, capabilities.batch.max_encoded_media_bytes);
    try std.testing.expectEqual(@as(usize, 24), borrowed.encoded_media_bytes);

    const extractor_request = asset_producer.Request{
        .producer_type = .extractor,
        .config_json = "{}",
        .source_text = "ocr",
        .inline_media_trusted = true,
        .media = request.media,
    };
    var extractor_capabilities = capabilities;
    extractor_capabilities.task = .extract;
    extractor_capabilities.input_modalities = .{ .image = true };
    extractor_capabilities.accepted_mime_types = .{ .image_png = true };
    extractor_capabilities.output = .extraction;
    extractor_capabilities.result_cardinality = .one_per_item;

    var extractor_borrowed = try extractorRequestShape(std.testing.allocator, extractor_capabilities, .borrowed_binary, extractor_request, extractor_capabilities.batch.max_encoded_media_bytes);
    defer extractor_borrowed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 24), extractor_borrowed.encoded_media_bytes);
    var extractor_encoded = try extractorRequestShape(std.testing.allocator, extractor_capabilities, .base64_payload, extractor_request, extractor_capabilities.batch.max_encoded_media_bytes);
    defer extractor_encoded.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 32), extractor_encoded.encoded_media_bytes);
}

test "asset producer runtime reserves remote fallback transport while enabling framed execution" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    for ([_]bool{ false, true }) |framed| {
        inline for (.{ .reader, .generator, .extractor }) |kind| {
            const group = switch (kind) {
                .reader => "readers",
                .generator => "generators",
                .extractor => "extractors",
                else => unreachable,
            };
            const task = switch (kind) {
                .reader => "read",
                .generator => "generate",
                .extractor => "extract",
                else => unreachable,
            };
            const output = switch (kind) {
                .reader => "read_result",
                .generator => "generated_text",
                .extractor => "extraction",
                else => unreachable,
            };
            const descriptor = try std.json.Stringify.valueAlloc(alloc, .{
                .inputs = [_][]const u8{ "text", "image" },
                .inference_capabilities = .{
                    .version = 4,
                    .task = task,
                    .input_modalities = [_][]const u8{ "text", "image" },
                    .accepted_mime_types = [_][]const u8{ "text/plain", "image/png" },
                    .input_granularity = "page",
                    .output = output,
                    .result_cardinality = "one_per_item",
                    .prompt_policy = "explicit",
                    .borrowed_attachments = false,
                    .framed_attachments = framed,
                    .task_limits = .{ .max_text_bytes_per_item = null, .max_input_tokens_per_item = null, .max_output_tokens_per_item = null, .max_candidates_per_request = null, .max_schema_bytes = null },
                    .batch = .{ .mode = "native", .preferred_items = 4, .max_items = 8, .max_encoded_media_bytes = 1048576, .max_decoded_pixels = 16777216, .max_media_parts_per_item = 1, .per_item_failures = true },
                },
            }, .{});
            defer alloc.free(descriptor);
            const catalog = try std.fmt.allocPrint(alloc, "{{\"{s}\":{{\"vision\":{s}}}}}", .{ group, descriptor });
            defer alloc.free(catalog);
            const Assert = struct {
                fn binary(req: httpx.testing_mod.RequestInfo) !void {
                    var envelope = try httpx.attachment_envelope.parseAlloc(std.testing.allocator, req.body, .{});
                    defer envelope.deinit();
                }
                fn json(req: httpx.testing_mod.RequestInfo) !void {
                    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
                    defer parsed.deinit();
                }
            };
            var server = try httpx.TestServer.start(alloc, io_impl.io(), &.{
                .{ .method = .GET, .path = "/ai/v1/models", .respond = .{ .body = catalog } },
                .{ .method = .POST, .path = "/generate/batch", .assert_request = if (framed) Assert.binary else Assert.json, .respond = .{ .body =
                \\{"object":"generate.batch","data":[{"custom_id":"0","index":0,"response":{"id":"gen-0","object":"chat.completion","created":1,"model":"vision","choices":[{"index":0,"message":{"role":"assistant","content":"generated"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}}],"summary":{"total":1,"succeeded":1,"failed":0},"execution":{"requested_items":1,"native_batches":0,"native_items":0,"serial_items":1,"fallback_items":0}}
                } },
            });
            defer server.deinit();
            var server_error: ?anyerror = null;
            var server_group = std.Io.Group.init;
            const Serve = struct {
                fn run(s: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
                    while (true) s.handleOne() catch |err| {
                        if (err != error.Canceled) failure.* = err;
                        return;
                    };
                }
            };
            try server_group.concurrent(io_impl.io(), Serve.run, .{ &server, &server_error });
            defer server_group.cancel(io_impl.io());
            var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
            defer client.deinit();
            var runtime = Runtime.init(alloc, &client);
            defer runtime.deinit();
            const config = try std.fmt.allocPrint(alloc, "{{\"provider\":\"antfly\",\"model\":\"vision\",\"url\":\"{s}\"}}", .{server.baseUrl()});
            defer alloc.free(config);
            var png = @as([24]u8, @splat(0));
            @memcpy(png[0..8], "\x89PNG\r\n\x1a\n");
            @memcpy(png[12..16], "IHDR");
            std.mem.writeInt(u32, png[16..20], 2, .big);
            std.mem.writeInt(u32, png[20..24], 3, .big);
            const request = asset_producer.Request{ .producer_type = kind, .config_json = config, .source_text = "", .inline_media_trusted = true, .media = &.{.{ .bytes = &png, .mime_type = "image/png" }} };
            // The test HTTP server is explicitly driven; prime discovery on
            // a worker, then prove repeated planner lookups use that snapshot.
            var discovery_error: ?anyerror = null;
            var discovery = std.Io.Group.init;
            const Discover = struct {
                fn run(r: *Runtime, req: asset_producer.Request, failure: *?anyerror) std.Io.Cancelable!void {
                    _ = r.producer().capabilitiesForRequests(r.alloc, &.{req}) catch |err| {
                        failure.* = err;
                        return;
                    };
                }
            };
            try discovery.concurrent(io_impl.io(), Discover.run, .{ &runtime, request, &discovery_error });
            try discovery.await(io_impl.io());
            if (discovery_error) |err| return err;
            const caps = (try runtime.producer().capabilitiesForRequests(alloc, &.{request})).?;
            try std.testing.expectEqual(framed, caps.framed_attachments);
            const plan = try runtime.producer().invocationMemoryForRequests(alloc, &.{request});
            const fallback: inference_work.AttachmentTransport = if (kind == .extractor) .base64_payload else .data_uri;
            try std.testing.expectEqual(fallback, plan.attachment_transport);
            if (kind == .generator) try std.testing.expect(plan.fixed_bytes < client.maxResponseSize());
            if (kind == .generator) {
                var generated: ?[]u8 = null;
                var generation_error: ?anyerror = null;
                var generation_group = std.Io.Group.init;
                const Generate = struct {
                    fn run(r: *Runtime, req: asset_producer.Request, result: *?[]u8, failure: *?anyerror) std.Io.Cancelable!void {
                        result.* = r.producer().produce(r.alloc, req) catch |err| {
                            failure.* = err;
                            return;
                        };
                    }
                };
                try generation_group.concurrent(io_impl.io(), Generate.run, .{ &runtime, request, &generated, &generation_error });
                try generation_group.await(io_impl.io());
                if (generation_error) |err| return err;
                defer alloc.free(generated.?);
                try std.testing.expectEqualStrings("generated", generated.?);
            }
            server_group.cancel(io_impl.io());
            if (server_error) |err| return err;
        }
    }
}

test "asset producer runtime validates the complete base64 representation" {
    try std.testing.expectEqual(@as(usize, 3), try validateStandardBase64("AQID"));
    try std.testing.expectEqual(@as(usize, 1), try validateStandardBase64("YQ=="));
    try std.testing.expectEqual(@as(usize, 2), try validateStandardBase64("YWI="));
    try std.testing.expectError(error.InvalidDataURI, validateStandardBase64("!!!!"));
    try std.testing.expectError(error.InvalidDataURI, validateStandardBase64("YQ=A"));
    try std.testing.expectError(error.InvalidDataURI, validateStandardBase64("YR=="));
    try std.testing.expectError(error.InvalidDataURI, dataUriResidentSize("data:image/png;base64,!!!!"));
    try std.testing.expectError(error.InvalidDataURI, dataUriResidentSize("data:image/png;base64,"));
    try std.testing.expectError(error.InvalidDataURI, inlineBase64ResidentSize(""));
    try std.testing.expectEqual(
        @as(?usize, "data:image/png,%89PNG".len),
        try dataUriResidentSize("data:image/png,%89PNG"),
    );
    try std.testing.expectEqualStrings(
        "image/png;charset=binary",
        dataUriMimeType("data:image/png;charset=binary;base64,AQID").?,
    );
}

test "asset producer runtime reader URI admission measures data payloads before execution" {
    const request = readers.Request{
        .images = &.{"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD"},
        .inline_content_trust = .trusted_internal,
    };
    var capabilities = inference_work.InferenceCapabilities{
        .task = .read,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{ .mode = .native, .preferred_items = 2, .max_items = 2, .max_encoded_media_bytes = request.images[0].len, .max_decoded_pixels = 6, .max_media_parts_per_item = 1 },
        .output = .read_result,
    };
    const shape = try Runtime.readerUriInvocationShape(std.testing.allocator, capabilities, request);
    try std.testing.expectEqual(request.images[0].len, shape.encoded_media_bytes);
    try std.testing.expectEqual(@as(u64, 6), shape.decoded_pixels);
    capabilities.batch.max_encoded_media_bytes = 2;
    try std.testing.expectError(
        error.InferenceEncodedBytesExceeded,
        Runtime.readerUriInvocationShape(std.testing.allocator, capabilities, request),
    );
    capabilities.batch.max_encoded_media_bytes = request.images[0].len;
    try std.testing.expectError(
        error.InvalidDataURI,
        Runtime.readerUriInvocationShape(std.testing.allocator, capabilities, .{
            .images = &.{"data:image/png;base64,"},
            .inline_content_trust = .trusted_internal,
        }),
    );
}

fn generatorBatchEnd(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
    start: usize,
) !usize {
    const item_end = @min(start +| capabilities.batch.max_items, requests.len);
    if (capabilities.batch.max_encoded_media_bytes == null and capabilities.batch.max_decoded_pixels == null)
        return item_end;
    var end = start;
    var bytes: usize = 0;
    var pixels: u64 = 0;
    while (end < item_end) : (end += 1) {
        const remaining_bytes = if (capabilities.batch.max_encoded_media_bytes) |limit|
            limit -| bytes
        else
            null;
        const item = generatorRequestShape(alloc, capabilities, attachment_transport, requests[end], remaining_bytes) catch |err| {
            if (err == error.InferenceEncodedBytesExceeded and end > start) break;
            return err;
        };
        const next = std.math.add(usize, bytes, item.encoded_media_bytes) catch break;
        const next_pixels = std.math.add(u64, pixels, item.decoded_pixels) catch break;
        if (capabilities.batch.max_encoded_media_bytes) |limit| {
            if (next > limit) {
                if (end == start) return error.InferenceEncodedBytesExceeded;
                break;
            }
        }
        if (capabilities.batch.max_decoded_pixels) |limit| {
            if (next_pixels > limit) {
                if (end == start) return error.InferenceDecodedPixelsExceeded;
                break;
            }
        }
        bytes = next;
        pixels = next_pixels;
    }
    return @max(start + 1, end);
}

fn extractorBatchEnd(
    alloc: Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    requests: []const asset_producer.Request,
    start: usize,
) !usize {
    const item_end = @min(start +| capabilities.batch.max_items, requests.len);
    if (capabilities.batch.max_encoded_media_bytes == null and capabilities.batch.max_decoded_pixels == null)
        return item_end;
    var end = start;
    var bytes: usize = 0;
    var pixels: u64 = 0;
    while (end < item_end) : (end += 1) {
        const remaining_bytes = if (capabilities.batch.max_encoded_media_bytes) |limit|
            limit -| bytes
        else
            null;
        var item = extractorRequestShape(alloc, capabilities, attachment_transport, requests[end], remaining_bytes) catch |err| {
            if (err == error.InferenceEncodedBytesExceeded and end > start) break;
            return err;
        };
        defer item.deinit(alloc);
        const next = std.math.add(usize, bytes, item.encoded_media_bytes) catch return error.InferenceEncodedBytesExceeded;
        const next_pixels = std.math.add(u64, pixels, item.decoded_pixels) catch
            return error.InferenceDecodedPixelsExceeded;
        if (capabilities.batch.max_encoded_media_bytes) |limit| {
            if (next > limit) {
                if (end == start) return error.InferenceEncodedBytesExceeded;
                break;
            }
        }
        if (capabilities.batch.max_decoded_pixels) |limit| {
            if (next_pixels > limit) {
                if (end == start) return error.InferenceDecodedPixelsExceeded;
                break;
            }
        }
        bytes = next;
        pixels = next_pixels;
    }
    return @max(start + 1, end);
}

test "asset producer runtime extractor windows obey resolved item and encoded-byte ceilings" {
    var bytes = @as([24]u8, @splat(0));
    @memcpy(bytes[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(bytes[12..16], "IHDR");
    std.mem.writeInt(u32, bytes[16..20], 2, .big);
    std.mem.writeInt(u32, bytes[20..24], 3, .big);
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .extractor, .config_json = "{}", .source_text = "ocr", .inline_media_trusted = true, .media = &.{.{ .bytes = &bytes, .mime_type = "image/png" }} },
        .{ .producer_type = .extractor, .config_json = "{}", .source_text = "ocr", .inline_media_trusted = true, .media = &.{.{ .bytes = &bytes, .mime_type = "image/png" }} },
        .{ .producer_type = .extractor, .config_json = "{}", .source_text = "ocr", .inline_media_trusted = true, .media = &.{.{ .bytes = &bytes, .mime_type = "image/png" }} },
    };
    const capabilities = inference_work.InferenceCapabilities{
        .task = .extract,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{ .mode = .serial_compatibility, .preferred_items = 2, .max_items = 2, .max_encoded_media_bytes = 63, .max_media_parts_per_item = 1 },
        .output = .extraction,
        .prompt_policy = .structured_schema,
    };
    try std.testing.expectEqual(@as(usize, 1), try extractorBatchEnd(std.testing.allocator, capabilities, .base64_payload, &requests, 0));
    try validateExtractorInvocation(std.testing.allocator, capabilities, .base64_payload, requests[0..1]);
    try std.testing.expectError(error.InferenceEncodedBytesExceeded, validateExtractorInvocation(std.testing.allocator, capabilities, .base64_payload, requests[0..2]));
    try validateExtractorBatchPlan(std.testing.allocator, capabilities, .base64_payload, &requests);

    var different_prompts = requests;
    different_prompts[1].source_text = "different prompt";
    try std.testing.expectError(error.BatchIncompatible, validateExtractorBatchPlan(std.testing.allocator, capabilities, .base64_payload, &different_prompts));
}

test "asset producer runtime extractor admission accounts for resident inline source parts" {
    const first_uri = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    const second_uri = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    const capabilities = inference_work.InferenceCapabilities{
        .task = .extract,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{ .mode = .serial_compatibility, .preferred_items = 2, .max_items = 2, .max_encoded_media_bytes = first_uri.len + 1, .max_media_parts_per_item = 1 },
        .output = .extraction,
        .prompt_policy = .structured_schema,
    };
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .extractor, .config_json = "{}", .source_text = "", .content_type = "application/json", .inline_media_trusted = true, .source_parts_json = "[{\"type\":\"text\",\"text\":\"ocr\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}]" },
        .{ .producer_type = .extractor, .config_json = "{}", .source_text = "", .content_type = "application/json", .inline_media_trusted = true, .source_parts_json = "[{\"type\":\"text\",\"text\":\"ocr\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}]" },
    };
    try std.testing.expectEqual(first_uri.len, second_uri.len);
    try std.testing.expectEqual(@as(usize, 1), try extractorBatchEnd(std.testing.allocator, capabilities, .base64_payload, &requests, 0));
    try validateExtractorBatchPlan(std.testing.allocator, capabilities, .base64_payload, &requests);

    var untrusted = requests[0];
    untrusted.inline_media_trusted = false;
    try std.testing.expectError(
        error.UntrustedInlineMedia,
        validateExtractorInvocation(std.testing.allocator, capabilities, .base64_payload, &.{untrusted}),
    );

    var text_capabilities = capabilities;
    text_capabilities.input_modalities = .{ .text = true };
    text_capabilities.accepted_mime_types = .{ .text_plain = true };
    text_capabilities.input_granularity = .item;
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        validateExtractorInvocation(std.testing.allocator, text_capabilities, .base64_payload, requests[0..1]),
    );

    var plain = requests[0];
    plain.content_type = "text/plain";
    try std.testing.expectError(
        error.BatchIncompatible,
        validateExtractorBatchCompatibility(std.testing.allocator, capabilities, .base64_payload, &.{plain}),
    );
}

test "asset producer runtime extractor shape is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const capabilities = inference_work.InferenceCapabilities{
                .task = .extract,
                .input_modalities = .{ .image = true },
                .accepted_mime_types = .{ .image_png = true },
                .input_granularity = .page,
                .batch = .{ .mode = .serial_compatibility, .preferred_items = 1, .max_items = 1, .max_encoded_media_bytes = 256, .max_media_parts_per_item = 1 },
                .output = .extraction,
                .prompt_policy = .structured_schema,
            };
            var shape = try extractorRequestShape(alloc, capabilities, .base64_payload, .{
                .producer_type = .extractor,
                .config_json = "{}",
                .source_text = "",
                .inline_media_trusted = true,
                .source_parts_json = "[{\"type\":\"text\",\"text\":\"ocr\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}]",
            }, capabilities.batch.max_encoded_media_bytes);
            defer shape.deinit(alloc);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "asset producer runtime local reader chunks stop at source boundaries before the Florence cap" {
    const fingerprints = [_]?[]const u8{ "pdf-a", "pdf-a", "pdf-b", "pdf-b" };
    try std.testing.expectEqual(@as(usize, 2), readerBatchEnd(&fingerprints, 0, 8));
    try std.testing.expectEqual(@as(usize, 4), readerBatchEnd(&fingerprints, 2, 8));
    try std.testing.expectEqual(@as(usize, 1), readerBatchEnd(&fingerprints, 0, 1));
}

test "encoded reader chunks obey model item and byte limits" {
    var bytes = @as([24]u8, @splat(0));
    @memcpy(bytes[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(bytes[12..16], "IHDR");
    std.mem.writeInt(u32, bytes[16..20], 2, .big);
    std.mem.writeInt(u32, bytes[20..24], 3, .big);
    const images = [_]readers.EncodedImage{
        .{ .bytes = &bytes, .mime_type = "image/png" },
        .{ .bytes = &bytes, .mime_type = "image/png" },
        .{ .bytes = &bytes, .mime_type = "image/png" },
    };
    try std.testing.expectEqual(@as(usize, 1), try encodedReaderBatchEnd(&images, 0, .{
        .mode = .native,
        .preferred_items = 2,
        .max_items = 2,
        .max_encoded_media_bytes = 47,
    }, .borrowed_binary));
    try std.testing.expectEqual(@as(usize, 2), try encodedReaderBatchEnd(&images, 0, .{
        .mode = .native,
        .preferred_items = 2,
        .max_items = 2,
        .max_encoded_media_bytes = 48,
    }, .borrowed_binary));
    const data_uri_bytes = try inference_work.AttachmentTransport.data_uri.wireSize(
        bytes.len,
        "image/png".len,
    );
    try std.testing.expectEqual(@as(usize, 1), try encodedReaderBatchEnd(&images, 0, .{
        .mode = .native,
        .preferred_items = 2,
        .max_items = 2,
        .max_encoded_media_bytes = data_uri_bytes * 2 - 1,
    }, .data_uri));
}

/// Preserve an exact source label for same-document batches. Mixed-document
/// batches receive a stable aggregate label so profiling cannot accidentally
/// attribute the entire model invocation to the first request.
fn readerBatchSourceFingerprint(
    fingerprints: []const ?[]const u8,
    mixed_buffer: *[32]u8,
) ?[]const u8 {
    if (fingerprints.len == 0) return null;
    const first = fingerprints[0];
    var all_equal = true;
    for (fingerprints[1..]) |fingerprint| {
        if (!optionalStringsEqual(first, fingerprint)) {
            all_equal = false;
            break;
        }
    }
    if (all_equal) return first;

    var hasher = std.hash.Wyhash.init(0x616e_7466_6c79_6f63);
    var length_bytes: [8]u8 = undefined;
    for (fingerprints) |maybe_fingerprint| {
        if (maybe_fingerprint) |fingerprint| {
            hasher.update(&.{1});
            std.mem.writeInt(u64, &length_bytes, @intCast(fingerprint.len), .big);
            hasher.update(&length_bytes);
            hasher.update(fingerprint);
        } else {
            hasher.update(&.{0});
        }
    }
    return std.fmt.bufPrint(mixed_buffer, "mixed-{x}", .{hasher.final()}) catch unreachable;
}

test "asset producer runtime preserves or aggregates reader batch source fingerprints" {
    const same = [_]?[]const u8{ "same", "same" };
    var same_buffer: [32]u8 = undefined;
    try std.testing.expectEqualStrings("same", readerBatchSourceFingerprint(&same, &same_buffer).?);

    const mixed = [_]?[]const u8{ "first", "second" };
    var first_buffer: [32]u8 = undefined;
    var second_buffer: [32]u8 = undefined;
    const first = readerBatchSourceFingerprint(&mixed, &first_buffer).?;
    const second = readerBatchSourceFingerprint(&mixed, &second_buffer).?;
    try std.testing.expect(std.mem.startsWith(u8, first, "mixed-"));
    try std.testing.expectEqualStrings(first, second);
    try std.testing.expect(!std.mem.eql(u8, first, "first"));
}

const ReaderSource = @import("reader_source.zig").Source;
const parseReaderSourceWithMetadataOnly = @import("reader_source.zig").parse;

fn parseReaderSource(alloc: Allocator, source_text: []const u8, source_parts_json: ?[]const u8) !ReaderSource {
    return try parseReaderSourceWithMetadataOnly(alloc, source_text, source_parts_json, false);
}

// Older endpoints can label empty or misaligned OCR as complete. Validate
// image transcripts before either JSON serialization or buffer transfer.
fn checkImageResult(alloc: Allocator, task: readers.Task, result: *readers.Result) !void {
    // Detection returns regions and no transcript. Preserve explicit failures
    // for requireComplete and the per-item error path below.
    if (task == .detect) {
        if (result.completion == .complete and result.text.len != 0) return error.InvalidReaderResponse;
        return;
    }
    if (result.completion == .complete and try @import("antfly_documents").tabular.unresolvedOcr(alloc, result.text))
        result.completion = .unresolved;
}

// v0.3.12 documents this additional field for Apple JSON assets only.
// Reader transport and page enrichment always consume the typed array.
fn encodeAppleAsset(a: Allocator, results: []readers.Result) ![]u8 {
    for (results) |*result| try checkImageResult(a, .read, result);
    try readers.requireComplete(results);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    var out: std.Io.Writer.Allocating = .init(a);
    errdefer out.deinit();
    var json: std.json.Stringify = .{ .writer = &out.writer };
    try json.beginArray();
    for (results) |item| {
        try json.beginObject();
        inline for (@typeInfo(readers.Result).@"struct".field_names) |name| {
            try json.objectField(name);
            try json.write(@field(item, name));
        }
        try json.objectField("regions_json");
        try json.write(try std.json.Stringify.valueAlloc(alloc, item.regions, .{ .emit_null_optional_fields = false }));
        try json.endObject();
    }
    try json.endArray();
    return out.toOwnedSlice();
}

fn encodeImageResults(alloc: Allocator, task: readers.Task, content_type: []const u8, results: []readers.Result) ![]u8 {
    for (results) |*result| try checkImageResult(alloc, task, result);
    return encodeReaderResults(alloc, content_type, results);
}

fn encodeReaderResults(alloc: Allocator, content_type: []const u8, results: []readers.Result) ![]u8 {
    try readers.requireComplete(results);
    if (isJsonContentType(content_type)) {
        return try std.json.Stringify.valueAlloc(alloc, results, .{});
    }

    // The document executor emits one page per outer request. Transfer that
    // reader-owned text directly into the common result envelope instead of
    // serializing/copying it only for enrichment to parse it back as text.
    if (results.len == 1) {
        const text = @constCast(results[0].text);
        results[0].text = &.{};
        return text;
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (results, 0..) |result, i| {
        if (i > 0) try out.append(alloc, '\n');
        try out.appendSlice(alloc, result.text);
    }
    return try out.toOwnedSlice(alloc);
}

fn encodeReaderPageBatch(
    alloc: Allocator,
    requests: []const asset_producer.Request,
    results: []readers.Result,
    execution: inference_work.ExecutionReport,
) !asset_producer.ProducedBatch {
    try execution.validate();
    if (results.len != requests.len or execution.requested_items != requests.len) return error.InvalidReaderResponse;
    const items = try alloc.alloc(asset_producer.ProducedItem, requests.len);
    var initialized: usize = 0;
    errdefer {
        for (items[0..initialized]) |item| switch (item.result) {
            .value => |value| if (value.len > 0) alloc.free(value),
            .item_error => {},
        };
        alloc.free(items);
    }
    for (requests, items, 0..) |request, *item, i| {
        const result = &results[i];
        try checkImageResult(alloc, if (request.reader_task == .detect) .detect else .read, result);
        item.* = .{
            .identity = .{
                .item_id = request.item_id,
                .source_fingerprint = request.source_fingerprint,
                .page_number = request.page_number,
            },
            .result = if (readers.completionError(result.*)) |cause|
                .{ .item_error = .{ .cause = cause, .retryable = false } }
            else
                .{ .value = try encodeReaderResults(alloc, request.content_type, results[i..][0..1]) },
        };
        initialized += 1;
    }
    return .{ .items = items, .execution = execution };
}

test "asset producer runtime preserves remote reader detection without accepting empty OCR" {
    const a = std.testing.allocator;
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .reader, .reader_task = .detect, .config_json = "", .source_text = "", .content_type = "application/json" },
        .{ .producer_type = .reader, .reader_task = .detect, .config_json = "", .source_text = "", .content_type = "application/json" },
    };
    var results = [_]readers.Result{ .{ .text = "" }, .{ .text = "", .completion = .unresolved } };
    const single = try encodeImageResults(a, .detect, "application/json", results[0..1]);
    defer a.free(single);
    try std.testing.expect(std.mem.indexOf(u8, single, "\"regions\":[]") != null);
    var batch = try encodeReaderPageBatch(a, &requests, &results, .{ .requested_items = 2, .serial_items = 2 });
    defer batch.deinit(a);
    try std.testing.expectEqualStrings(single, batch.items[0].result.value);
    try std.testing.expectEqual(error.DocumentUnresolved, batch.items[1].result.item_error.cause);
    try std.testing.expectError(error.DocumentUnresolved, encodeImageResults(a, .read, "application/json", results[0..1]));
}

test "asset producer runtime preserves remote reader healthy pages beside unresolved ones" {
    const a = std.testing.allocator;
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .reader, .config_json = "", .source_text = "", .content_type = "text/plain", .item_id = "first", .page_number = 9 },
        .{ .producer_type = .reader, .config_json = "", .source_text = "", .content_type = "text/plain", .item_id = "second", .page_number = 10 },
    };
    var results = [_]readers.Result{ .{ .text = try a.dupe(u8, "indexed text") }, .{ .text = "", .completion = .unresolved } };
    defer for (&results) |*result| readers.deinitResult(a, result);
    var batch = try encodeReaderPageBatch(a, &requests, &results, .{ .requested_items = 2, .serial_items = 2 });
    defer batch.deinit(a);
    try batch.validateForRequests(&requests);
    try std.testing.expectEqualStrings("indexed text", batch.items[0].result.value);
    try std.testing.expectEqual(error.DocumentUnresolved, batch.items[1].result.item_error.cause);
    try std.testing.expect(!batch.items[1].result.item_error.retryable);
}

test "plain singleton reader output transfers its text buffer" {
    const allocator = std.testing.allocator;
    const text = try allocator.dupe(u8, "page text");
    var results = [_]readers.Result{.{ .text = text }};
    defer readers.deinitResult(allocator, &results[0]);
    const output = try encodeReaderResults(allocator, "text/plain", &results);
    defer allocator.free(output);
    try std.testing.expectEqual(@intFromPtr(text.ptr), @intFromPtr(output.ptr));
    try std.testing.expectEqualStrings("page text", output);
    try std.testing.expectEqual(@as(usize, 0), results[0].text.len);
}

test "JSON Reader output preserves region metadata without transferring plain buffers" {
    const allocator = std.testing.allocator;
    const text = try allocator.dupe(u8, "first line\nsecond line");
    const regions = try readers.cloneRegions(allocator, &.{.{ .text = "first line", .bbox = .{ 1, 2, 3, 4 }, .coordinate_space = "image_pixels_top_left" }});
    var results = [_]readers.Result{.{
        .text = text,
        .regions = regions,
    }};
    defer readers.deinitResult(allocator, &results[0]);

    const output = try encodeReaderResults(allocator, "application/json", &results);
    defer allocator.free(output);
    try std.testing.expect(@intFromPtr(text.ptr) != @intFromPtr(output.ptr));
    try std.testing.expectEqualStrings("first line\nsecond line", results[0].text);

    var decoded = try std.json.parseFromSlice(std.json.Value, allocator, output, .{});
    defer decoded.deinit();
    try std.testing.expect(decoded.value == .array);
    try std.testing.expectEqual(@as(usize, 1), decoded.value.array.items.len);
    const item = decoded.value.array.items[0];
    try std.testing.expect(item == .object);
    try std.testing.expectEqualStrings("first line", item.object.get("regions").?.array.items[0].object.get("text").?.string);
}

fn isJsonContentType(content_type: []const u8) bool {
    return std.mem.eql(u8, content_type, "application/json") or
        std.mem.endsWith(u8, content_type, "+json");
}

fn extractionContentJsonAlloc(alloc: Allocator, source_text: []const u8, source_parts_json: ?[]const u8) ![]u8 {
    if (source_parts_json) |raw_parts| {
        if (raw_parts.len > 0) return try alloc.dupe(u8, raw_parts);
    }
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(source_text, .{})});
}

fn extractionInteger(alloc: Allocator, value: std.json.Value) !i64 {
    switch (value) {
        .integer, .float, .number_string => {},
        else => return error.InvalidExtractorResponse,
    }
    return std.json.innerParseFromValue(i64, alloc, value, .{}) catch return error.InvalidExtractorResponse;
}

fn extractionNumber(value: std.json.Value, probability: bool) !f64 {
    const number: f64 = switch (value) {
        .integer => |integer| @floatFromInt(integer),
        .float => |float| float,
        .number_string => |text| std.fmt.parseFloat(f64, text) catch return error.InvalidExtractorResponse,
        else => return error.InvalidExtractorResponse,
    };
    if (!std.math.isFinite(number) or (probability and (number < 0 or number > 1))) return error.InvalidExtractorResponse;
    return number;
}

fn extractionOptionalNumber(item: std.json.Value, key: []const u8, probability: bool) !void {
    if (item != .object) return error.InvalidExtractorResponse;
    if (item.object.get(key)) |value| if (value != .null) {
        _ = try extractionNumber(value, probability);
    };
}

fn extractionOffsets(alloc: Allocator, item: std.json.Value, nonnegative: bool, required: bool) !void {
    if (item != .object) return error.InvalidExtractorResponse;
    const raw_start = item.object.get("start") orelse .null;
    const raw_end = item.object.get("end") orelse .null;
    if (required and (raw_start == .null or raw_end == .null)) return error.InvalidExtractorResponse;
    const start = if (raw_start == .null) null else try extractionInteger(alloc, raw_start);
    const end = if (raw_end == .null) null else try extractionInteger(alloc, raw_end);
    if (nonnegative) {
        if (start) |value| if (value < 0) return error.InvalidExtractorResponse;
        if (end) |value| if (value < 0) return error.InvalidExtractorResponse;
    }
    if (start) |first| if (end) |last| if (last < first) return error.InvalidExtractorResponse;
}

fn extractionString(item: std.json.Value, key: []const u8) ![]const u8 {
    if (item != .object) return error.InvalidExtractorResponse;
    const value = item.object.get(key) orelse return error.InvalidExtractorResponse;
    if (value != .string) return error.InvalidExtractorResponse;
    return value.string;
}

fn extractionStringChoice(item: std.json.Value, key: []const u8, choices: []const []const u8) !void {
    const value = try extractionString(item, key);
    for (choices) |choice| if (std.mem.eql(u8, value, choice)) return;
    return error.InvalidExtractorResponse;
}

fn validateExtractionAttribute(item: std.json.Value) !void {
    _ = try extractionString(item, "label");
    _ = try extractionNumber(item.object.get("confidence") orelse return error.InvalidExtractorResponse, true);
}

fn validateExtractionField(alloc: Allocator, item: std.json.Value) !void {
    if (item != .object) return error.InvalidExtractorResponse;
    const value = item.object.get("value") orelse return error.InvalidExtractorResponse;
    if (value != .string) {
        // Typed hosted fields must explicitly distinguish a derivation or an
        // estimate from literal source evidence. Legacy span fields stay text.
        try extractionStringChoice(item, "origin", &.{ "transcription", "derived", "estimated" });
        switch (value) {
            .null => if (item.object.get("score")) |score| if (score != .null) return error.InvalidExtractorResponse,
            .integer, .float, .number_string => _ = try extractionNumber(value, false),
            .bool => {},
            .array => |values| for (values.items) |element| if (element != .string) return error.InvalidExtractorResponse,
            else => return error.InvalidExtractorResponse,
        }
        if (item.object.get("start")) |start| if (start != .null) return error.InvalidExtractorResponse;
        if (item.object.get("end")) |end| if (end != .null) return error.InvalidExtractorResponse;
        if (item.object.get("spans")) |spans| {
            if (value != .array or spans != .array or value.array.items.len != spans.array.items.len) return error.InvalidExtractorResponse;
            for (spans.array.items) |span| {
                if (span == .null) continue;
                if (span != .array or span.array.items.len != 2) return error.InvalidExtractorResponse;
                const start = try extractionInteger(alloc, span.array.items[0]);
                const end = try extractionInteger(alloc, span.array.items[1]);
                if (start < 0 or end < start) return error.InvalidExtractorResponse;
            }
        }
    }
    try extractionOptionalNumber(item, "score", true);
    try extractionOffsets(alloc, item, true, false);
    if (item.object.get("source")) |source| if (source != .null) {
        try extractionStringChoice(item, "source", &.{ "document", "schema" });
        if (std.mem.eql(u8, source.string, "schema")) {
            if (item.object.get("start")) |start_value| if (start_value != .null) return error.InvalidExtractorResponse;
            if (item.object.get("end")) |end_value| if (end_value != .null) return error.InvalidExtractorResponse;
        }
    };
}

fn validateExtractionEndpoint(alloc: Allocator, item: std.json.Value, endpoint: extraction_api.ExtractionRelationEndpoint, entity_count: usize) !void {
    for ([_][]const u8{ "id", "label", "text" }) |key| if (item.object.get(key)) |value| if (value != .null and value != .string) return error.InvalidExtractorResponse;
    try extractionOffsets(alloc, item, true, false);
    try extractionOptionalNumber(item, "score", false);
    if (endpoint.score) |score| if (!std.math.isFinite(score)) return error.InvalidExtractorResponse;
    if (endpoint.entity_index) |index| {
        _ = try extractionInteger(alloc, item.object.get("entity_index").?);
        if (index < 0 or @as(u64, @intCast(index)) >= entity_count) return error.InvalidExtractorResponse;
    }
}

fn validateExtractionResult(alloc: Allocator, item: std.json.Value, typed: extraction_api.ExtractionObject, v2: bool) !void {
    // Generated DTOs establish object/array/string structure, but JSON's
    // generic scalar parser can coerce numeric strings and overflow f32.
    // Check actual numeric tokens and the ranges declared by the wire schema.
    if (typed.offset_unit) |unit| if (unit != .null)
        try extractionStringChoice(item, "offset_unit", &.{ "utf8_bytes", "unicode_codepoints", "utf16_codeunits" });
    const entity_count = if (typed.entities) |entities| entities.len else 0;
    if (typed.entities) |entities| for (item.object.get("entities").?.array.items, entities) |raw, entity| {
        _ = try extractionString(raw, "label");
        _ = try extractionString(raw, "text");
        try extractionOffsets(alloc, raw, v2, false);
        try extractionOptionalNumber(raw, "score", false);
        if (entity.score) |score| if (!std.math.isFinite(score)) return error.InvalidExtractorResponse;
        if (entity.attributes) |_| {
            var groups = raw.object.get("attributes").?.object.iterator();
            while (groups.next()) |group| switch (group.value_ptr.*) {
                .object => try validateExtractionAttribute(group.value_ptr.*),
                .array => |labels| {
                    if (labels.items.len > 128) return error.InvalidExtractorResponse;
                    for (labels.items) |label| try validateExtractionAttribute(label);
                },
                else => return error.InvalidExtractorResponse,
            };
        }
    };
    if (typed.classifications) |classifications| for (item.object.get("classifications").?.array.items, classifications) |raw, classification| {
        _ = try extractionString(raw, "name");
        _ = try extractionString(raw, "label");
        try extractionOptionalNumber(raw, "score", false);
        if (classification.score) |score| if (!std.math.isFinite(score)) return error.InvalidExtractorResponse;
        if (raw.object.contains("similarity")) return error.InvalidExtractorResponse;
    };
    if (item.object.contains("decisions")) return error.InvalidExtractorResponse;
    if (typed.relations) |relations| for (item.object.get("relations").?.array.items, relations) |raw, relation| {
        _ = try extractionString(raw, "type");
        try extractionOptionalNumber(raw, "score", false);
        if (relation.score) |score| if (!std.math.isFinite(score)) return error.InvalidExtractorResponse;
        if (relation.source) |endpoint| try validateExtractionEndpoint(alloc, raw.object.get("source").?, endpoint, entity_count);
        if (relation.target) |endpoint| try validateExtractionEndpoint(alloc, raw.object.get("target").?, endpoint, entity_count);
    };
    if (v2 and typed.structures != null) {
        var structures = item.object.get("structures").?.object.iterator();
        while (structures.next()) |structure| {
            if (structure.value_ptr.* != .array) return error.InvalidExtractorResponse;
            for (structure.value_ptr.array.items) |record| {
                if (record != .object) return error.InvalidExtractorResponse;
                var fields = record.object.iterator();
                while (fields.next()) |field| switch (field.value_ptr.*) {
                    .object => try validateExtractionField(alloc, field.value_ptr.*),
                    .array => |values| for (values.items) |value| try validateExtractionField(alloc, value),
                    else => return error.InvalidExtractorResponse,
                };
            }
        }
    }
    if (typed.structure_metadata != null) {
        var groups = item.object.get("structure_metadata").?.object.iterator();
        while (groups.next()) |group| {
            const structures = item.object.get("structures") orelse return error.InvalidExtractorResponse;
            if (structures != .object) return error.InvalidExtractorResponse;
            const records = structures.object.get(group.key_ptr.*) orelse return error.InvalidExtractorResponse;
            if (records != .array or records.array.items.len != group.value_ptr.array.items.len) return error.InvalidExtractorResponse;
            for (group.value_ptr.array.items) |metadata| {
                try extractionOptionalNumber(metadata, "score", true);
                if (metadata.object.get("anchor")) |anchor| if (anchor != .null) try extractionOffsets(alloc, anchor, true, true);
            }
        }
    }
    if (typed.solvers) |solvers| if (solvers != .null) {
        if (solvers != .object) return error.InvalidExtractorResponse;
        for ([_][]const u8{ "classification", "joint_ie", "records" }) |name| if (solvers.object.get(name)) |status| if (status != .null) {
            try extractionStringChoice(status, "status", &.{ "optimal", "feasible" });
            _ = try extractionNumber(status.object.get("utility") orelse return error.InvalidExtractorResponse, false);
            if (try extractionInteger(alloc, status.object.get("visited_nodes") orelse return error.InvalidExtractorResponse) < 0) return error.InvalidExtractorResponse;
            if ((status.object.get("exhausted") orelse return error.InvalidExtractorResponse) != .bool) return error.InvalidExtractorResponse;
        };
    };
    if (typed.long_document) |metadata| if (metadata != .null) {
        if (metadata != .object) return error.InvalidExtractorResponse;
        if (try extractionInteger(alloc, metadata.object.get("version") orelse return error.InvalidExtractorResponse) != 1 or
            try extractionInteger(alloc, metadata.object.get("window_count") orelse return error.InvalidExtractorResponse) < 1) return error.InvalidExtractorResponse;
        try extractionStringChoice(metadata, "window_policy", &.{"source_words_midpoint_ownership"});
        try extractionStringChoice(metadata, "classification_aggregation", &.{"owned_word_weighted_mean_raw_logits"});
        try extractionStringChoice(metadata, "duplicate_score", &.{"maximum_calibrated_score"});
        try extractionStringChoice(metadata, "natural_record_identity", &.{"exact_source_anchor"});
        try extractionStringChoice(metadata, "other_record_identity", &.{ "occurrence", "semantic" });
        try extractionStringChoice(metadata, "solver_optimality_scope", &.{"retained_candidate_graph"});
    };
}

fn extractionResultsJsonAlloc(
    alloc: Allocator,
    response_json: []const u8,
    expected_model: []const u8,
    wire_ids: []const []const u8,
    output_ids: []const []const u8,
) ![][]u8 {
    return extractionResultsJsonAllocExpected(alloc, response_json, .{ .model = expected_model, .item_count = wire_ids.len }, wire_ids, output_ids);
}

fn retainExtractionProofFields(object: *std.json.ObjectMap, fields: []const []const u8) void {
    var index: usize = 0;
    while (index < object.count()) {
        const name = object.keys()[index];
        for (fields) |field| {
            if (std.mem.eql(u8, name, field)) break;
        } else {
            _ = object.swapRemove(name);
            continue;
        }
        index += 1;
    }
}

const extraction_model_attribution_fields: []const []const u8 = &.{ "alias", "provider", "model", "revision", "revision_source", "identity" };

fn parseExtractionResponse(alloc: Allocator, response_json: []const u8, expected: extracting.ResponseExpectation, materialize_shared: bool) !std.json.Parsed(std.json.Value) {
    var raw = extracting.parseResponse(alloc, response_json, expected) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidExtractorResponse,
    };
    errdefer raw.deinit();
    var typed = record_reader.parseFromValue(extraction_api.ExtractionResponse, alloc, raw.value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
        .duplicate_field_behavior = .@"error",
    }) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidExtractorResponse,
    };
    defer typed.deinit();
    const version = if (raw.value.object.get("schema_version")) |value| try extractionInteger(alloc, value) else 1;
    const data = raw.value.object.get("data").?.array.items;
    for (data, typed.value.data) |*item, typed_item| {
        try validateExtractionResult(alloc, item.*, typed_item, version == 2);
        if (typed_item.extraction_provenance) |provenance| {
            if (provenance.version != 1) return error.InvalidExtractorResponse;
            const proof = &item.object.getPtr("extraction_provenance").?.object;
            retainExtractionProofFields(proof, &.{ "version", "producer", "verifiers" });
            retainExtractionProofFields(&proof.getPtr("producer").?.object, extraction_model_attribution_fields);
            if (provenance.verifiers) |verifiers| {
                if (verifiers.len > 16) return error.InvalidExtractorResponse;
                for (proof.getPtr("verifiers").?.array.items) |*verifier|
                    retainExtractionProofFields(&verifier.object, extraction_model_attribution_fields);
            }
        }
    }
    // Persist only the public provenance fields from the provider response.
    // The envelope shares its execution identity across accepted rows.
    if (typed.value.model_attribution != null) {
        const model = raw.value.object.getPtr("model_attribution").?;
        retainExtractionProofFields(&model.object, extraction_model_attribution_fields);
        if (materialize_shared) {
            const a = raw.arena.allocator();
            var fields: std.json.ObjectMap = .{};
            try fields.put(a, "version", .{ .integer = 1 });
            try fields.put(a, "producer", model.*);
            for (data) |*item| {
                const supplied = item.object.get("extraction_provenance") orelse .null;
                if (supplied == .null) try item.object.put(a, "extraction_provenance", .{ .object = fields });
            }
        }
    }
    return raw;
}

fn extractionResultJsonAlloc(alloc: Allocator, response_json: []const u8, expected: extracting.ResponseExpectation, wire_id: ?[]const u8, whole_envelope: bool) ![]u8 {
    if (expected.item_count != 1) return error.InvalidWorkIdentity;
    var raw = try parseExtractionResponse(alloc, response_json, expected, !whole_envelope);
    defer raw.deinit();
    const item = raw.value.object.get("data").?.array.items[0];
    const id = item.object.get("id") orelse .null;
    if (wire_id) |requested| {
        if (id != .string or !std.mem.eql(u8, id.string, requested)) return error.InvalidExtractorResponse;
    } else if (id != .null) return error.InvalidExtractorResponse;
    // The single-item wire request remains anonymous, even if the enclosing
    // enrichment has a durable item_id. Never invent or accept another ID.
    if (whole_envelope) {
        if ((raw.value.object.get("model_attribution") orelse .null) != .null or (item.object.get("extraction_provenance") orelse .null) != .null)
            return std.json.Stringify.valueAlloc(alloc, raw.value, .{});
        return alloc.dupe(u8, response_json);
    }
    return std.json.Stringify.valueAlloc(alloc, item, .{});
}

fn extractionResultsJsonAllocExpected(
    alloc: Allocator,
    response_json: []const u8,
    expected: extracting.ResponseExpectation,
    wire_ids: []const []const u8,
    output_ids: []const []const u8,
) ![][]u8 {
    if (wire_ids.len != output_ids.len) return error.InvalidWorkIdentity;
    if (expected.item_count != wire_ids.len) return error.InvalidWorkIdentity;
    var expected_by_id = std.StringHashMapUnmanaged(usize).empty;
    defer expected_by_id.deinit(alloc);
    for (wire_ids, 0..) |id, index| {
        if (id.len == 0) return error.InvalidWorkIdentity;
        const entry = try expected_by_id.getOrPut(alloc, id);
        if (entry.found_existing) return error.InvalidWorkIdentity;
        entry.value_ptr.* = index;
    }

    var raw = try parseExtractionResponse(alloc, response_json, expected, true);
    defer raw.deinit();
    const raw_data = raw.value.object.get("data").?;

    const out = try alloc.alloc([]u8, wire_ids.len);
    for (out) |*item| item.* = &.{};
    errdefer {
        for (out) |item| if (item.len > 0) alloc.free(item);
        alloc.free(out);
    }
    const seen = try alloc.alloc(bool, wire_ids.len);
    defer alloc.free(seen);
    @memset(seen, false);
    for (raw_data.array.items) |*item| {
        if (item.* != .object) return error.InvalidExtractorResponse;
        const id_value = item.object.get("id") orelse return error.InvalidExtractorResponse;
        if (id_value != .string) return error.InvalidExtractorResponse;
        const index = expected_by_id.get(id_value.string) orelse return error.InvalidExtractorResponse;
        if (seen[index]) return error.InvalidExtractorResponse;
        if (output_ids[index].len > 0) {
            // `item.object` is a `std.json.Value.Object` (ArrayHashMapUnmanaged)
            // built by `parseExtractionResponse`'s `std.json.parseFromSlice`
            // using `raw.arena.allocator()` (see std/json/static.zig's
            // `Parsed(T)`: parsed values are always leaked into the arena,
            // never the base allocator passed to `parseFromSlice`). Growing
            // the map with a *different* allocator -- `alloc` here, which for
            // a real caller is `std.heap.c_allocator` and in tests is
            // `std.testing.allocator` -- frees the old backing storage
            // through an allocator that never allocated it the moment `put`
            // needs to grow capacity: a canary-detected "Invalid free" panic
            // under the testing allocator, and silent heap corruption under
            // `c_allocator` in production, which manifested as extraction
            // batch responses failing validation
            // (`error.InvalidExtractorResponse`) as soon as a multi-document
            // batch's response items grew a JSON object past its initial
            // parsed capacity -- exactly what a real GLiNER2.5 boundary
            // response's richer per-relation fields do.
            try item.object.put(raw.arena.allocator(), "id", .{ .string = output_ids[index] });
        } else {
            _ = item.object.orderedRemove("id");
        }
        out[index] = try std.json.Stringify.valueAlloc(alloc, item.*, .{});
        seen[index] = true;
    }
    for (seen) |was_seen| if (!was_seen) return error.InvalidExtractorResponse;
    return out;
}

test "asset producer runtime extractor batch response preserves extensions and maps identity" {
    const alloc = std.testing.allocator;
    const ids = [_][]const u8{ "page-a", "page-b" };
    const exact = try extractionResultsJsonAlloc(
        alloc,
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-b\",\"provider_extension\":{\"rank\":2}},{\"id\":\"page-a\",\"provider_extension\":{\"rank\":1}}]}",
        "owner/model",
        &ids,
        &ids,
    );
    defer {
        for (exact) |item| alloc.free(item);
        alloc.free(exact);
    }
    try std.testing.expectEqualStrings("{\"id\":\"page-a\",\"provider_extension\":{\"rank\":1}}", exact[0]);
    try std.testing.expectEqualStrings("{\"id\":\"page-b\",\"provider_extension\":{\"rank\":2}}", exact[1]);

    const wire_ids = [_][]const u8{ "wire-a", "wire-b" };
    const repeated_output_ids = [_][]const u8{ "page:000001", "page:000001" };
    const repeated = try extractionResultsJsonAlloc(
        alloc,
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"wire-b\",\"rank\":2},{\"id\":\"wire-a\",\"rank\":1}]}",
        "owner/model",
        &wire_ids,
        &repeated_output_ids,
    );
    defer {
        for (repeated) |item| alloc.free(item);
        alloc.free(repeated);
    }
    try std.testing.expectEqualStrings("{\"id\":\"page:000001\",\"rank\":1}", repeated[0]);
    try std.testing.expectEqualStrings("{\"id\":\"page:000001\",\"rank\":2}", repeated[1]);

    const no_output_ids = [_][]const u8{ "", "" };
    const anonymous = try extractionResultsJsonAlloc(
        alloc,
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"wire-a\"},{\"id\":\"wire-b\"}]}",
        "owner/model",
        &wire_ids,
        &no_output_ids,
    );
    defer {
        for (anonymous) |item| alloc.free(item);
        alloc.free(anonymous);
    }
    try std.testing.expectEqualStrings("{}", anonymous[0]);
    try std.testing.expectEqualStrings("{}", anonymous[1]);

    const duplicate_ids = [_][]const u8{ "page-a", "page-a" };
    try std.testing.expectError(
        error.InvalidWorkIdentity,
        extractionResultsJsonAlloc(alloc, "{}", "owner/model", &duplicate_ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-a\"}]}", "owner/model", &ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-a\"},{\"id\":\"page-a\"}]}", "owner/model", &ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-a\"},{\"id\":\"unknown\"}]}", "owner/model", &ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-a\"},{}]}", "owner/model", &ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-a\",\"entities\":[1]},{\"id\":\"page-b\"}]}", "owner/model", &ids, &ids),
    );
    try std.testing.expectError(
        error.InvalidExtractorResponse,
        extractionResultsJsonAlloc(alloc, "{\"object\":\"extraction\",\"model\":\"other/model\",\"data\":[{\"id\":\"page-a\"},{\"id\":\"page-b\"}]}", "owner/model", &ids, &ids),
    );
}

test "asset producer runtime typed extractor response parsing is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const ids = [_][]const u8{ "page-a", "page-b" };
            const results = try extractionResultsJsonAlloc(
                alloc,
                "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"page-b\"},{\"id\":\"page-a\"}]}",
                "owner/model",
                &ids,
                &ids,
            );
            defer {
                for (results) |item| alloc.free(item);
                alloc.free(results);
            }
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

const extraction_v2_response_fixture =
    \\{"object":"extraction","model":"owner/model","schema_version":2,"data":[{"offset_unit":"utf8_bytes","entities":[{"label":"person","text":"Ada","start":0,"end":3,"score":0.9,"attributes":{"tone":{"label":"positive","confidence":0.8}},"provider_entity":{"rank":1}}],"relations":[{"type":"works_for","source":{"entity_index":0},"target":{"text":"Antfly","start":13,"end":19},"score":0.7,"derived":false}],"classifications":[{"name":"topic","label":"work","score":0.6}],"structures":{"person":[{"role":{"value":"staff","source":"schema","score":0.5}}]},"structure_metadata":{"person":[{"score":0.4,"anchor":{"start":0,"end":3}}]},"solvers":{"records":{"status":"feasible","utility":-0.25,"visited_nodes":3,"exhausted":true}},"long_document":{"version":1,"window_count":2,"window_policy":"source_words_midpoint_ownership","classification_aggregation":"owned_word_weighted_mean_raw_logits","duplicate_score":"maximum_calibrated_score","natural_record_identity":"exact_source_anchor","other_record_identity":"occurrence","solver_optimality_scope":"retained_candidate_graph"},"provider_extension":{"exact":1.2345678901234567890123456789}}]}
;

fn exerciseSingleExtractionResponse(alloc: Allocator) !void {
    const expected = extracting.ResponseExpectation{ .model = "owner/model", .item_count = 1, .schema_version = 2 };
    const result = blk: {
        var response = extracting.Response{ .allocator = alloc, .json = try alloc.dupe(u8, extraction_v2_response_fixture) };
        defer response.deinit();
        break :blk try extractionResultJsonAlloc(alloc, response.json, expected, null, false);
    };
    defer alloc.free(result);
    // The response and both parse arenas are gone; the result owns every byte.
    try std.testing.expect(std.mem.indexOf(u8, result, "\"provider_entity\":{\"rank\":1}") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"exact\":1.2345678901234567890123456789") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"long_document\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"exhausted\":true") != null);
    const envelope = try extractionResultJsonAlloc(alloc, extraction_v2_response_fixture, expected, null, true);
    defer alloc.free(envelope);
    try std.testing.expectEqualStrings(extraction_v2_response_fixture, envelope);
}

test "asset producer runtime single extractor response preserves v2 extensions and ownership" {
    try exerciseSingleExtractionResponse(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, exerciseSingleExtractionResponse, .{});
}

test "asset producer runtime retains shared extractor attribution in artifact rows" {
    const a = std.testing.allocator;
    const response =
        \\{"object":"extraction","model":"alias","model_attribution":{"alias":"alias","provider":"antfly","model":"owner/extractor:safetensors"},"data":[{"entities":[]}]}
    ;
    const bytes = try extractionResultJsonAlloc(a, response, .{ .model = "alias", .item_count = 1 }, null, false);
    defer a.free(bytes);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer parsed.deinit();
    const provenance = parsed.value.object.get("extraction_provenance").?.object;
    try std.testing.expectEqualStrings("owner/extractor:safetensors", provenance.get("producer").?.object.get("model").?.string);

    const with_private_metadata =
        \\{"object":"extraction","model":"alias","model_attribution":{"alias":"alias","provider":"antfly","model":"owner/model","private_trace":"private"},"data":[{"entities":[],"extraction_provenance":{"version":1,"private_trace":"private","producer":{"alias":"leaf","provider":"antfly","model":"owner/leaf","private_trace":"private"},"verifiers":[{"alias":"check","provider":"antfly","model":"owner/check","private_trace":"private"}]}}]}
    ;
    for ([_]bool{ false, true }) |whole| {
        const cleaned = try extractionResultJsonAlloc(a, with_private_metadata, .{ .model = "alias", .item_count = 1 }, null, whole);
        defer a.free(cleaned);
        try std.testing.expect(std.mem.indexOf(u8, cleaned, "private_trace") == null);
        try std.testing.expect(std.mem.indexOf(u8, cleaned, "owner/leaf") != null);
        try std.testing.expect(std.mem.indexOf(u8, cleaned, "owner/check") != null);
    }
}

test "asset producer runtime single extractor response rejects malformed envelopes and typed values" {
    const a = std.testing.allocator;
    const expected = extracting.ResponseExpectation{ .model = "owner/model", .item_count = 1, .schema_version = 1 };
    const envelopes = [_][]const u8{
        "{}",
        "[]",
        "{\"object\":\"extraction\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"other/model\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{},{}]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[1]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"id\":\"invented\"}]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"entities\":[1]}]}",
        "{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"text\":\"Grace\"}]}]}",
    };
    for (envelopes) |payload| for ([_]bool{ false, true }) |whole_envelope|
        try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, payload, expected, null, whole_envelope));

    const malformed_items = [_][]const u8{
        "{\"entities\":[{\"label\":\"person\",\"text\":[65]}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"score\":\"0.9\"}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"score\":1e100}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"start\":\"0\",\"end\":3}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"start\":3,\"end\":0}]}",
        "{\"classifications\":[{\"name\":\"topic\",\"label\":\"work\",\"score\":1e999}]}",
        "{\"relations\":[{\"type\":\"knows\",\"source\":{\"entity_index\":0}}]}",
        "{\"relations\":[{\"type\":\"knows\",\"source\":{\"start\":-1}}]}",
        "{\"relations\":[{\"type\":\"knows\",\"source\":{\"text\":[65]}}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"attributes\":{\"tone\":{\"label\":\"positive\",\"confidence\":1.1}}}]}",
        "{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\",\"attributes\":{\"tone\":{\"label\":\"positive\",\"confidence\":\"0.8\"}}}]}",
        "{\"offset_unit\":\"utf16\"}",
        "{\"solvers\":{\"records\":{\"status\":\"optimal\",\"utility\":1e999,\"visited_nodes\":1,\"exhausted\":false}}}",
        "{\"solvers\":{\"records\":{\"status\":\"optimal\",\"utility\":0,\"visited_nodes\":-1,\"exhausted\":false}}}",
        "{\"structure_metadata\":{\"missing\":[{}]}}",
    };
    for (malformed_items) |item| {
        const payload = try std.fmt.allocPrint(a, "{{\"object\":\"extraction\",\"model\":\"owner/model\",\"data\":[{s}]}}", .{item});
        defer a.free(payload);
        try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, payload, expected, null, false));
    }
    const v2_items = [_][]const u8{
        "{\"entities\":[{\"label\":\"p\",\"text\":\"x\",\"start\":-1,\"end\":1}]}",
        "{\"structures\":{\"record\":[{\"field\":{\"value\":\"x\",\"score\":-0.1}}]}}",
        "{\"structures\":{\"record\":[{\"field\":{\"value\":\"x\",\"source\":\"schema\",\"start\":0,\"end\":1}}]}}",
        "{\"structures\":{\"record\":[{\"field\":\"x\"}]}}",
        "{\"long_document\":{\"version\":1,\"window_count\":0}}",
    };
    for (v2_items) |item| {
        const payload = try std.fmt.allocPrint(a, "{{\"object\":\"extraction\",\"model\":\"owner/model\",\"schema_version\":2,\"data\":[{s}]}}", .{item});
        defer a.free(payload);
        try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, payload, .{ .model = "owner/model", .item_count = 1, .schema_version = 2 }, null, false));
    }
}

test "asset producer runtime single extractor response preserves legacy optional fields and exact identity" {
    const a = std.testing.allocator;
    const expected = extracting.ResponseExpectation{ .model = "m", .item_count = 1, .schema_version = 1 };
    // Legacy generic scores are finite floats, not declared probabilities;
    // legacy structure payloads remain open-ended. Anonymous IDs are omitted:
    // the original v1 schema and generated serializer do not admit null IDs.
    const payload = "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"entities\":[{\"label\":\"p\",\"text\":\"x\",\"score\":2.5}],\"structures\":{\"legacy\":{\"arbitrary\":true}}}]}";
    const value = try extractionResultJsonAlloc(a, payload, expected, null, false);
    defer a.free(value);
    try std.testing.expect(std.mem.indexOf(u8, value, "\"score\":2.5") != null);
    const named = "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"id\":\"wire-1\"}]}";
    const echoed = try extractionResultJsonAlloc(a, named, expected, "wire-1", false);
    defer a.free(echoed);
    try std.testing.expectEqualStrings("{\"id\":\"wire-1\"}", echoed);
    try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"id\":null}]}", expected, null, false));
    try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, named, expected, "wire-2", false));
    try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, payload, expected, "wire-1", false));
    try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, payload, .{ .model = "m", .item_count = 1, .schema_version = 2 }, null, false));
}

// A boundary-architecture model (fastino/gliner2.5-base-v1; see GLINER25.md
// and zig/pkg/inference's extractWithAdmission) auto-upgrades a plain,
// schema-version-less wire request to a schema_version=2 response. A
// producer config that never asked for a specific schema_version -- as
// examples/antfly-docs-knowledge-base/index_config.go's knowledgeGraphIndexJSON and GRAPH.md's
// shorthand extractor config both do -- has no basis to reject that upgrade
// as a mismatch: before Config.schema_version_explicit existed, `extract()`
// (asset_producer_runtime.zig) pinned `expected.schema_version` to
// `cfg.schema_version`'s implicit-default value of 1 regardless of whether
// the caller actually requested it, so every such response failed
// parseResponse's strict equality check with InvalidExtractorResponse --
// logged only as a warning by the enrichment runtime, so the extraction call
// itself was reported as having "succeeded" while silently producing zero
// relations/entities and therefore zero graph edges for any index whose
// extractor asset producer omits schema_version. This test exercises the
// same derivation `extract()` and its batch counterpart now use directly
// against `extracting.parseConfigFromSlice`, so a regression in either call
// site's `if (cfg.schema_version_explicit) cfg.schema_version else null`
// expression would be caught here even though it lives past this file's own
// unit-test boundary.
test "asset producer runtime accepts an unrequested boundary-model schema_version upgrade" {
    const a = std.testing.allocator;
    const response = "{\"object\":\"extraction\",\"model\":\"fastino/gliner2.5-base-v1\",\"schema_version\":2,\"data\":[{\"entities\":[{\"label\":\"component\",\"text\":\"VOPR\",\"start\":0,\"end\":4}],\"relations\":[{\"type\":\"depends_on\",\"source\":{\"entity_index\":0},\"target\":{\"text\":\"antfly-core\",\"start\":10,\"end\":21}}]}]}";

    // Config JSON with no "schema_version" field, matching dogfood's real
    // producer config shape exactly (examples/antfly-docs-knowledge-base/index_config.go's
    // knowledgeGraphIndexJSON never sets one).
    var implicit_cfg = try extracting.parseConfigFromSlice(
        a,
        "{\"provider\":\"antfly\",\"model\":\"fastino/gliner2.5-base-v1\",\"schema\":{\"entities\":[\"component\"],\"relations\":[{\"type\":\"depends_on\"}]}}",
    );
    defer implicit_cfg.deinit(a);
    try std.testing.expect(!implicit_cfg.schema_version_explicit);
    try std.testing.expectEqual(@as(u32, 1), implicit_cfg.schema_version);

    const accepted = try extractionResultJsonAlloc(a, response, .{
        .model = implicit_cfg.model,
        .item_count = 1,
        .schema_version = if (implicit_cfg.schema_version_explicit) implicit_cfg.schema_version else null,
    }, null, false);
    defer a.free(accepted);
    try std.testing.expect(std.mem.indexOf(u8, accepted, "\"depends_on\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, accepted, "\"antfly-core\"") != null);

    // An explicit v1 request must still reject an upgraded v2 response: the
    // caller pinned a version this time, so serving a different one is a
    // real mismatch, not a sanctioned upgrade.
    var explicit_cfg = try extracting.parseConfigFromSlice(
        a,
        "{\"provider\":\"antfly\",\"model\":\"fastino/gliner2.5-base-v1\",\"schema_version\":1,\"schema\":{\"entities\":[\"component\"],\"relations\":[{\"type\":\"depends_on\"}]}}",
    );
    defer explicit_cfg.deinit(a);
    try std.testing.expect(explicit_cfg.schema_version_explicit);
    try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, response, .{
        .model = explicit_cfg.model,
        .item_count = 1,
        .schema_version = if (explicit_cfg.schema_version_explicit) explicit_cfg.schema_version else null,
    }, null, false));
}

// Batch-path counterpart of the previous test: Lite's graph-fed extractor
// asset producer runs multiple documents through
// `extractionResultsJsonAllocExpected` (the "extract_batches=1
// extract_items=2" runUntilIdle summary line), not the single-item
// `extractionResultJsonAlloc` path, whenever more than one document changes
// in the same replay pass -- exactly what
// TestLiteNativeGraphEdgesFromExtractionArtifactBoundaryV2
// (go/pkg/embedded/lite_cgo_test.go) exercises with its two documents.
test "asset producer runtime batch path accepts an unrequested boundary-model schema_version upgrade" {
    const a = std.testing.allocator;
    const item_shape =
        "\"entities\":[{\"label\":\"component\",\"text\":\"VOPR\",\"start\":0,\"end\":4,\"score\":0.95}," ++
        "{\"label\":\"component\",\"text\":\"antfly-core\",\"start\":10,\"end\":21,\"score\":0.9}]," ++
        "\"relations\":[{\"type\":\"depends_on\"," ++
        "\"source\":{\"entity_index\":0,\"label\":\"component\",\"text\":\"VOPR\",\"start\":0,\"end\":4,\"score\":0.95}," ++
        "\"target\":{\"entity_index\":1,\"label\":\"component\",\"text\":\"antfly-core\",\"start\":10,\"end\":21,\"score\":0.9}," ++
        "\"score\":0.88,\"derived\":false}]," ++
        "\"long_document\":{\"version\":1,\"window_count\":2,\"window_policy\":\"source_words_midpoint_ownership\"," ++
        "\"classification_aggregation\":\"owned_word_weighted_mean_raw_logits\"," ++
        "\"duplicate_score\":\"maximum_calibrated_score\",\"natural_record_identity\":\"exact_source_anchor\"," ++
        "\"other_record_identity\":\"occurrence\",\"solver_optimality_scope\":\"retained_candidate_graph\"}";
    const response = "{\"object\":\"extraction\",\"model\":\"fastino/gliner2.5-base-v1\",\"schema_version\":2,\"data\":[" ++
        "{\"id\":\"antfly-batch-item-0\"," ++ item_shape ++ "}," ++
        "{\"id\":\"antfly-batch-item-1\"," ++ item_shape ++ "}" ++
        "]}";

    var implicit_cfg = try extracting.parseConfigFromSlice(
        a,
        "{\"provider\":\"antfly\",\"model\":\"fastino/gliner2.5-base-v1\",\"schema\":{\"entities\":[\"component\"],\"relations\":[{\"type\":\"depends_on\"}]}}",
    );
    defer implicit_cfg.deinit(a);
    try std.testing.expect(!implicit_cfg.schema_version_explicit);

    const wire_ids = [_][]const u8{ "antfly-batch-item-0", "antfly-batch-item-1" };
    const output_ids = [_][]const u8{ "doc:vopr-design", "doc:vopr-tests" };
    const results = try extractionResultsJsonAllocExpected(a, response, .{
        .model = implicit_cfg.model,
        .item_count = wire_ids.len,
        .schema_version = if (implicit_cfg.schema_version_explicit) implicit_cfg.schema_version else null,
    }, &wire_ids, &output_ids);
    defer {
        for (results) |item| a.free(item);
        a.free(results);
    }
    try std.testing.expectEqual(@as(usize, 2), results.len);
    for (results) |item| {
        try std.testing.expect(std.mem.indexOf(u8, item, "\"depends_on\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, item, "\"antfly-core\"") != null);
    }
}

fn antflyGenerateBatchUrlAlloc(alloc: Allocator, base_url: []const u8) ![]u8 {
    const trimmed = trimRightSlash(base_url);
    if (trimmed.len == 0) return error.InvalidGeneratorConfig;
    return try std.fmt.allocPrint(alloc, "{s}/generate/batch", .{trimmed});
}

fn trimRightSlash(value: []const u8) []const u8 {
    var end = value.len;
    while (end > 0 and value[end - 1] == '/') : (end -= 1) {}
    return value[0..end];
}

const AntflyGenerateBatchRequest = struct {
    metadata_or_json: []u8,
    envelope: ?httpx.attachment_envelope.EncodedSegments = null,

    pub fn deinit(self: *AntflyGenerateBatchRequest, alloc: Allocator) void {
        if (self.envelope) |*envelope| envelope.deinit();
        alloc.free(self.metadata_or_json);
        self.* = undefined;
    }
};

fn antflyGenerateBatchRequestAlloc(
    alloc: Allocator,
    cfg: generating_runtime.GeneratorConfig,
    requests: []const asset_producer.Request,
    attachment_transport: inference_work.AttachmentTransport,
) !AntflyGenerateBatchRequest {
    const ContentMetadata = struct {
        elements_size: usize,
        element_count: usize,
    };
    const Helper = struct {
        fn metadata(allocator: Allocator, request: asset_producer.Request) !ContentMetadata {
            var count: usize = 0;
            var size: usize = 0;
            if (request.source_parts_json) |raw_parts| {
                var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_parts, .{});
                defer parsed.deinit();
                if (parsed.value != .array) return error.InvalidGeneratorContentParts;
                for (parsed.value.array.items) |part| {
                    if (part != .object) continue;
                    const type_value = part.object.get("type") orelse continue;
                    if (type_value != .string or std.mem.eql(u8, type_value.string, "metadata")) continue;
                    const encoded = try std.json.Stringify.valueAlloc(allocator, part, .{});
                    defer allocator.free(encoded);
                    if (count > 0) try addSize(&size, 1);
                    try addSize(&size, encoded.len);
                    count += 1;
                }
            }
            if (count == 0 and request.media.len == 0 and request.source_parts_json != null and request.source_text.len > 0) {
                try addSize(&size, "{\"type\":\"text\",\"text\":".len);
                try addSize(&size, try jsonStringSize(request.source_text));
                try addSize(&size, 1);
                count = 1;
            }
            return .{ .elements_size = size, .element_count = count };
        }

        fn writeElements(
            allocator: Allocator,
            writer: *std.Io.Writer,
            request: asset_producer.Request,
        ) !usize {
            var count: usize = 0;
            if (request.source_parts_json) |raw_parts| {
                var parsed = try std.json.parseFromSlice(std.json.Value, allocator, raw_parts, .{});
                defer parsed.deinit();
                if (parsed.value != .array) return error.InvalidGeneratorContentParts;
                for (parsed.value.array.items) |part| {
                    if (part != .object) continue;
                    const type_value = part.object.get("type") orelse continue;
                    if (type_value != .string or std.mem.eql(u8, type_value.string, "metadata")) continue;
                    if (count > 0) try writer.writeByte(',');
                    var stringify: std.json.Stringify = .{ .writer = writer };
                    try stringify.write(part);
                    count += 1;
                }
            }
            if (count == 0 and request.media.len == 0 and request.source_parts_json != null and request.source_text.len > 0) {
                try writer.writeAll("{\"type\":\"text\",\"text\":");
                try writeJsonString(writer, request.source_text);
                try writer.writeByte('}');
                count = 1;
            }
            return count;
        }

        fn jsonStringSize(value: []const u8) !usize {
            if (!std.unicode.utf8ValidateSlice(value)) return error.InvalidGeneratorContentParts;
            var size: usize = 2;
            for (value) |byte| {
                const encoded: usize = switch (byte) {
                    '\\', '"', 0x08, 0x0c, '\n', '\r', '\t' => 2,
                    0x00...0x07, 0x0b, 0x0e...0x1f => 6,
                    else => 1,
                };
                size = std.math.add(usize, size, encoded) catch return error.OutOfMemory;
            }
            return size;
        }

        fn addSize(total: *usize, amount: usize) !void {
            total.* = std.math.add(usize, total.*, amount) catch return error.OutOfMemory;
        }

        fn writeJsonString(writer: *std.Io.Writer, value: []const u8) !void {
            const hex = "0123456789abcdef";
            try writer.writeByte('"');
            for (value) |byte| switch (byte) {
                '\\' => try writer.writeAll("\\\\"),
                '"' => try writer.writeAll("\\\""),
                0x08 => try writer.writeAll("\\b"),
                0x0c => try writer.writeAll("\\f"),
                '\n' => try writer.writeAll("\\n"),
                '\r' => try writer.writeAll("\\r"),
                '\t' => try writer.writeAll("\\t"),
                0x00...0x07, 0x0b, 0x0e...0x1f => {
                    try writer.writeAll("\\u00");
                    try writer.writeByte(hex[byte >> 4]);
                    try writer.writeByte(hex[byte & 0x0f]);
                },
                else => try writer.writeByte(byte),
            };
            try writer.writeByte('"');
        }

        fn writeBase64String(writer: *std.Io.Writer, bytes: []const u8) !void {
            try writer.writeByte('"');
            const encoded_len = std.base64.standard.Encoder.calcSize(bytes.len);
            const encoded = try writer.writableSlice(encoded_len);
            _ = std.base64.standard.Encoder.encode(encoded, bytes);
            try writer.writeByte('"');
        }
    };

    const model_json = try std.json.Stringify.valueAlloc(alloc, cfg.model, .{});
    defer alloc.free(model_json);
    var options = std.ArrayListUnmanaged(u8).empty;
    defer options.deinit(alloc);
    try options.appendSlice(alloc, ",\"mode\":\"eager\"");
    try appendBatchI64Field(alloc, &options, "max_tokens", cfg.max_tokens);
    if (cfg.temperature) |temperature| try appendBatchFloatField(alloc, &options, "temperature", temperature);
    if (cfg.top_p) |top_p| try appendBatchFloatField(alloc, &options, "top_p", top_p);
    if (cfg.top_k) |top_k| try appendBatchI64Field(alloc, &options, "top_k", top_k);
    if (cfg.frequency_penalty) |frequency_penalty| try appendBatchFloatField(alloc, &options, "frequency_penalty", frequency_penalty);
    if (cfg.presence_penalty) |presence_penalty| try appendBatchFloatField(alloc, &options, "presence_penalty", presence_penalty);

    const outer_prefix = "{\"mode\":\"sync\",\"requests\":[";
    const item_prefix = "{\"custom_id\":\"";
    const body_prefix = "\",\"body\":{\"model\":";
    const messages_prefix = ",\"messages\":[{\"role\":\"user\",\"content\":";
    const item_suffix = "}]";
    const framed = attachment_transport == .segmented_framed_binary;
    var attachments = std.ArrayListUnmanaged(httpx.attachment_envelope.Attachment).empty;
    defer attachments.deinit(alloc);
    if (framed) for (requests) |request| for (request.media) |media| {
        try attachments.append(alloc, .{ .mime_type = media.mime_type, .data = media.bytes });
    };
    var exact_size: usize = outer_prefix.len + "]}".len;
    var attachment_cursor: usize = 0;
    for (requests, 0..) |request, i| {
        const item_metadata = try Helper.metadata(alloc, request);
        if (i > 0) try Helper.addSize(&exact_size, 1);
        try Helper.addSize(&exact_size, item_prefix.len + std.fmt.count("{d}", .{i}) + body_prefix.len);
        try Helper.addSize(&exact_size, model_json.len + messages_prefix.len);
        if (request.source_parts_json == null and request.media.len == 0) {
            try Helper.addSize(&exact_size, try Helper.jsonStringSize(request.source_text));
        } else {
            try Helper.addSize(&exact_size, 2 + item_metadata.elements_size);
            var emitted = item_metadata.element_count;
            for (request.media) |media| {
                if (emitted > 0) try Helper.addSize(&exact_size, 1);
                try Helper.addSize(&exact_size, "{\"type\":\"media\",\"mime_type\":".len);
                try Helper.addSize(&exact_size, try Helper.jsonStringSize(media.mime_type));
                if (framed) {
                    try Helper.addSize(&exact_size, ",\"data\":\"attachment:".len + std.fmt.count("{d}", .{attachment_cursor}) + "\"}".len);
                    attachment_cursor += 1;
                } else {
                    try Helper.addSize(&exact_size, ",\"data\":\"".len + "\"}".len);
                    try Helper.addSize(&exact_size, std.base64.standard.Encoder.calcSize(media.bytes.len));
                }
                emitted += 1;
            }
        }
        try Helper.addSize(&exact_size, item_suffix.len + options.items.len + "}}".len);
    }

    var output: std.Io.Writer.Allocating = try .initCapacity(alloc, exact_size);
    defer output.deinit();
    try output.writer.writeAll(outer_prefix);
    attachment_cursor = 0;
    for (requests, 0..) |request, i| {
        if (i > 0) try output.writer.writeByte(',');
        try output.writer.writeAll(item_prefix);
        try output.writer.print("{d}", .{i});
        try output.writer.writeAll(body_prefix);
        try output.writer.writeAll(model_json);
        try output.writer.writeAll(messages_prefix);
        if (request.source_parts_json == null and request.media.len == 0) {
            try Helper.writeJsonString(&output.writer, request.source_text);
        } else {
            try output.writer.writeByte('[');
            const element_count = try Helper.writeElements(alloc, &output.writer, request);
            for (request.media, 0..) |media, media_index| {
                if (element_count > 0 or media_index > 0) try output.writer.writeByte(',');
                try output.writer.writeAll("{\"type\":\"media\",\"mime_type\":");
                try Helper.writeJsonString(&output.writer, media.mime_type);
                try output.writer.writeAll(",\"data\":");
                if (framed) {
                    try output.writer.print("\"attachment:{d}\"", .{attachment_cursor});
                    attachment_cursor += 1;
                } else {
                    try Helper.writeBase64String(&output.writer, media.bytes);
                }
                try output.writer.writeByte('}');
            }
            try output.writer.writeByte(']');
        }
        try output.writer.writeAll(item_suffix);
        try output.writer.writeAll(options.items);
        try output.writer.writeAll("}}");
    }
    try output.writer.writeAll("]}");
    if (output.writer.end != exact_size) return error.InvalidGeneratorRequestSize;
    const body = output.writer.buffer;
    output.writer.buffer = &.{};
    output.writer.end = 0;
    if (!framed) return .{ .metadata_or_json = body };
    errdefer alloc.free(body);
    return .{
        .metadata_or_json = body,
        .envelope = try httpx.attachment_envelope.encodeSegmentsAlloc(alloc, body, attachments.items),
    };
}

fn appendBatchI64Field(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), name: []const u8, value: i64) !void {
    const fragment = try std.fmt.allocPrint(alloc, ",\"{s}\":{d}", .{ name, value });
    defer alloc.free(fragment);
    try out.appendSlice(alloc, fragment);
}

fn appendBatchFloatField(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), name: []const u8, value: f32) !void {
    const fragment = try std.fmt.allocPrint(alloc, ",\"{s}\":{f}", .{ name, std.json.fmt(value, .{}) });
    defer alloc.free(fragment);
    try out.appendSlice(alloc, fragment);
}

test "remote generator batch streams attachments into one exact JSON body" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const media = [_]asset_producer.EncodedMedia{.{
                .bytes = &.{ 1, 2, 3 },
                .mime_type = "image/png",
            }};
            const requests = [_]asset_producer.Request{
                .{
                    .producer_type = .generator,
                    .config_json = "{}",
                    .source_text = "",
                    .source_parts_json = "[{\"type\":\"metadata\",\"page\":1},{\"type\":\"text\",\"text\":\"inspect\"}]",
                    .inline_media_trusted = true,
                    .media = &media,
                },
                .{
                    .producer_type = .generator,
                    .config_json = "{}",
                    .source_text = "line\nquoted \"text\"",
                },
            };
            var body = try antflyGenerateBatchRequestAlloc(alloc, .{
                .provider = .antfly,
                .model = "gemma\"4",
                .url = "http://inference.invalid",
                .max_tokens = 32,
                .temperature = 0.25,
            }, &requests, .base64_payload);
            defer body.deinit(alloc);
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body.metadata_or_json, .{});
            defer parsed.deinit();
            const batch = parsed.value.object.get("requests").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), batch.len);
            const content = batch[0].object.get("body").?.object.get("messages").?.array.items[0].object.get("content").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), content.len);
            try std.testing.expectEqualStrings("AQID", content[1].object.get("data").?.string);

            var framed_body = try antflyGenerateBatchRequestAlloc(alloc, .{
                .provider = .antfly,
                .model = "gemma4",
                .url = "http://inference.invalid",
                .max_tokens = 32,
            }, &requests, .segmented_framed_binary);
            defer framed_body.deinit(alloc);
            const envelope = framed_body.envelope orelse return error.MissingAttachmentEnvelope;
            try std.testing.expectEqual(@as(usize, 4), envelope.segments.len);
            try std.testing.expectEqualStrings("image/png", envelope.segments[2]);
            try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3 }, envelope.segments[3]);
            var framed_metadata = try std.json.parseFromSlice(std.json.Value, alloc, framed_body.metadata_or_json, .{});
            defer framed_metadata.deinit();
            const framed_content = framed_metadata.value.object.get("requests").?.array.items[0].object.get("body").?.object.get("messages").?.array.items[0].object.get("content").?.array.items;
            try std.testing.expectEqualStrings("attachment:0", framed_content[1].object.get("data").?.string);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn normalizeAntflyInferenceBaseUrl(alloc: Allocator, raw: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, raw, " \t\r\n/");
    if (trimmed.len == 0) return error.InvalidAntflyInferenceBaseUrl;
    if (std.mem.endsWith(u8, trimmed, "/ai/v1")) return try alloc.dupe(u8, trimmed);

    const scheme_pos = std.mem.indexOf(u8, trimmed, "://");
    const host_start = if (scheme_pos) |pos| pos + 3 else 0;
    if (std.mem.indexOfPos(u8, trimmed, host_start, "/") != null)
        return error.InvalidAntflyInferenceBaseUrl;
    return try std.fmt.allocPrint(alloc, "{s}/ai/v1", .{trimmed});
}

const ParsedGenerateBatchResponse = struct {
    items: []asset_producer.ProducedItem,
    execution: inference_work.ExecutionReport,
};

fn parseAntflyGenerateBatchResponseAlloc(
    alloc: Allocator,
    payload: []const u8,
    requests: []const asset_producer.Request,
) !ParsedGenerateBatchResponse {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGenerateBatchResponse;
    const data = parsed.value.object.get("data") orelse return error.InvalidGenerateBatchResponse;
    if (data != .array) return error.InvalidGenerateBatchResponse;

    var seen = try alloc.alloc(bool, requests.len);
    defer alloc.free(seen);
    @memset(seen, false);
    const out = try alloc.alloc(asset_producer.ProducedItem, requests.len);
    errdefer {
        for (out, seen) |item, was_seen| if (was_seen) switch (item.result) {
            .value => |value| if (value.len > 0) alloc.free(value),
            .item_error => {},
        };
        alloc.free(out);
    }

    for (data.array.items) |item| {
        if (item != .object) return error.InvalidGenerateBatchResponse;
        const raw_index = item.object.get("index") orelse return error.InvalidGenerateBatchResponse;
        if (raw_index != .integer or raw_index.integer < 0) return error.InvalidGenerateBatchResponse;
        const index: usize = @intCast(raw_index.integer);
        if (index >= requests.len or seen[index]) return error.InvalidGenerateBatchResponse;

        const identity = inference_work.WorkIdentity{
            .item_id = requests[index].item_id,
            .source_fingerprint = requests[index].source_fingerprint,
            .page_number = requests[index].page_number,
        };

        if (item.object.get("error")) |err_value| {
            if (err_value != .null) {
                if (err_value != .object) return error.InvalidGenerateBatchResponse;
                const code_value = err_value.object.get("code") orelse return error.InvalidGenerateBatchResponse;
                const retryable_value = err_value.object.get("retryable") orelse return error.InvalidGenerateBatchResponse;
                if (code_value != .string or retryable_value != .bool) return error.InvalidGenerateBatchResponse;
                const retry_after_ms: ?u64 = if (err_value.object.get("retry_after_ms")) |value| switch (value) {
                    .null => null,
                    .integer => |raw| if (raw >= 0) std.math.cast(u64, raw) else null,
                    else => return error.InvalidGenerateBatchResponse,
                } else null;
                out[index] = .{
                    .identity = identity,
                    .result = .{ .item_error = .{
                        .cause = if (retryable_value.bool)
                            error.GenerateBatchItemRetryable
                        else
                            error.GenerateBatchItemRejected,
                        .code = inference_work.ItemFailure.Code.fromWire(code_value.string),
                        .retryable = retryable_value.bool,
                        .retry_after_ms = retry_after_ms,
                    } },
                };
                seen[index] = true;
                continue;
            }
        }
        const response = item.object.get("response") orelse return error.InvalidGenerateBatchResponse;
        if (response == .null) return error.InvalidGenerateBatchResponse;
        // Once the index is authenticated, a truncated or malformed completion
        // belongs to that item. Retain successful siblings without resubmission.
        const complete = requests[index].require_complete_generation;
        const content = generateResponseContentAlloc(alloc, response, complete) catch |err| {
            if (!complete or (err != error.InferenceOutputIncomplete and err != error.InvalidGenerateBatchResponse)) return err;
            out[index] = .{ .identity = identity, .result = .{ .item_error = .{
                .cause = error.InferenceOutputIncomplete,
                .code = .generation_failed,
            } } };
            seen[index] = true;
            continue;
        };
        out[index] = .{ .identity = identity, .result = .{ .value = content } };
        seen[index] = true;
    }

    for (seen) |was_seen| {
        if (!was_seen) return error.InvalidGenerateBatchResponse;
    }
    return .{
        .items = out,
        .execution = try executionReportFromGenerateWire(parsed.value.object.get("execution"), requests.len),
    };
}

fn executionReportFromGenerateWire(value: ?std.json.Value, item_count: usize) !inference_work.ExecutionReport {
    const raw = value orelse return inference_work.ExecutionReport.serial(item_count);
    if (raw != .object) return error.InvalidGenerateBatchExecutionReport;
    var report = inference_work.ExecutionReport{
        .requested_items = try nonNegativeJsonUsize(raw.object.get("requested_items")),
        .native_batches = try nonNegativeJsonUsize(raw.object.get("native_batches")),
        .native_items = try nonNegativeJsonUsize(raw.object.get("native_items")),
        .serial_items = try nonNegativeJsonUsize(raw.object.get("serial_items")),
        .rejected_items = try optionalNonNegativeJsonUsize(raw.object.get("rejected_items")),
        .fallback_items = try nonNegativeJsonUsize(raw.object.get("fallback_items")),
    };
    if (report.fallback_items > 0) report.fallback_reason = "remote_generator_fallback";
    try report.validate();
    if (report.requested_items != item_count) return error.InvalidGenerateBatchExecutionReport;
    return report;
}

fn optionalNonNegativeJsonUsize(value: ?std.json.Value) !usize {
    const raw = value orelse return 0;
    if (raw != .integer or raw.integer < 0) return error.InvalidGenerateBatchExecutionReport;
    return std.math.cast(usize, raw.integer) orelse error.InvalidGenerateBatchExecutionReport;
}

fn nonNegativeJsonUsize(value: ?std.json.Value) !usize {
    const raw = value orelse return error.InvalidGenerateBatchExecutionReport;
    if (raw != .integer or raw.integer < 0) return error.InvalidGenerateBatchExecutionReport;
    return std.math.cast(usize, raw.integer) orelse error.InvalidGenerateBatchExecutionReport;
}

fn generateResponseContentAlloc(alloc: Allocator, response: std.json.Value, require_complete: bool) ![]u8 {
    if (response != .object) return error.InvalidGenerateBatchResponse;
    const choices = response.object.get("choices") orelse return error.InvalidGenerateBatchResponse;
    if (choices != .array or choices.array.items.len == 0 or (require_complete and choices.array.items.len != 1)) return error.InvalidGenerateBatchResponse;
    const choice = choices.array.items[0];
    if (choice != .object) return error.InvalidGenerateBatchResponse;
    if (require_complete) {
        const reason = choice.object.get("finish_reason") orelse return error.InferenceOutputIncomplete;
        if (reason != .string or !std.mem.eql(u8, reason.string, "stop")) return error.InferenceOutputIncomplete;
    }
    const message = choice.object.get("message") orelse return error.InvalidGenerateBatchResponse;
    if (message != .object) return error.InvalidGenerateBatchResponse;
    if (require_complete) {
        const content = message.object.get("content") orelse return error.InvalidGenerateBatchResponse;
        if (content != .string) return error.InvalidGenerateBatchResponse;
        if (message.object.get("refusal")) |reason| if (reason != .null) return error.InvalidGenerateBatchResponse;
        if (message.object.get("tool_calls")) |calls| if (calls != .null and (calls != .array or calls.array.items.len != 0)) return error.InvalidGenerateBatchResponse;
        return alloc.dupe(u8, content.string);
    }
    const content = message.object.get("content") orelse return try alloc.dupe(u8, "");
    return switch (content) {
        .string => |text| try alloc.dupe(u8, text),
        .null => try alloc.dupe(u8, ""),
        else => error.InvalidGenerateBatchResponse,
    };
}

fn parseGeneratorContentParts(
    alloc: Allocator,
    source_text: []const u8,
    raw_parts: []const u8,
    media_attachments: []const asset_producer.EncodedMedia,
    encode_attachments: bool,
) ![]generating_runtime.ContentPart {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw_parts, .{});
    defer parsed.deinit();
    if (parsed.value != .array) {
        const items = try alloc.alloc(generating_runtime.ContentPart, 1);
        items[0] = .{ .text = try alloc.dupe(u8, source_text) };
        return items;
    }

    var parts = std.ArrayListUnmanaged(generating_runtime.ContentPart).empty;
    errdefer freeGeneratorContentParts(alloc, parts.items);
    for (parsed.value.array.items) |part| {
        if (part != .object) continue;
        const type_value = part.object.get("type") orelse continue;
        if (type_value != .string) continue;
        if (std.mem.eql(u8, type_value.string, "text")) {
            const text = part.object.get("text") orelse continue;
            if (text != .string) continue;
            try parts.append(alloc, .{ .text = try alloc.dupe(u8, text.string) });
        } else if (std.mem.eql(u8, type_value.string, "image_url")) {
            const image_url = part.object.get("image_url") orelse continue;
            if (image_url != .object) continue;
            const url = image_url.object.get("url") orelse continue;
            if (url != .string) continue;
            try parts.append(alloc, .{ .image_url = .{ .url = try alloc.dupe(u8, url.string) } });
        } else if (std.mem.eql(u8, type_value.string, "media")) {
            if (part.object.get("url")) |url| {
                if (url == .string) {
                    const mime_type = if (part.object.get("mime_type")) |mime|
                        if (mime == .string) mime.string else ""
                    else
                        "";
                    try parts.append(alloc, .{ .media = .{
                        .url = try alloc.dupe(u8, url.string),
                        .mime_type = if (mime_type.len > 0) try alloc.dupe(u8, mime_type) else "",
                    } });
                }
            } else if (part.object.get("mime_type")) |mime| {
                const data = part.object.get("data") orelse continue;
                if (mime == .string and data == .string) {
                    try parts.append(alloc, .{ .media = .{
                        .data = try alloc.dupe(u8, data.string),
                        .mime_type = try alloc.dupe(u8, mime.string),
                    } });
                }
            }
        }
    }

    for (media_attachments) |attachment| {
        const data = if (encode_attachments) blk: {
            const encoded_len = std.base64.standard.Encoder.calcSize(attachment.bytes.len);
            const encoded = try alloc.alloc(u8, encoded_len);
            _ = std.base64.standard.Encoder.encode(encoded, attachment.bytes);
            break :blk encoded;
        } else "";
        var data_owned = data.len > 0;
        errdefer if (data_owned) alloc.free(@constCast(data));
        const mime_type = try alloc.dupe(u8, attachment.mime_type);
        var mime_owned = true;
        errdefer if (mime_owned) alloc.free(mime_type);
        try parts.append(alloc, .{ .media = .{
            .data = data,
            .mime_type = mime_type,
        } });
        data_owned = false;
        mime_owned = false;
    }

    if (parts.items.len == 0) {
        try parts.append(alloc, .{ .text = try alloc.dupe(u8, source_text) });
    }
    return try parts.toOwnedSlice(alloc);
}

fn freeGeneratorContentParts(alloc: Allocator, parts: []generating_runtime.ContentPart) void {
    for (parts) |part| {
        switch (part) {
            .text => |text| alloc.free(@constCast(text)),
            .image_url => |image_url| alloc.free(@constCast(image_url.url)),
            .media => |media| {
                if (media.data.len > 0) alloc.free(@constCast(media.data));
                if (media.mime_type.len > 0) alloc.free(@constCast(media.mime_type));
                if (media.url) |url| alloc.free(@constCast(url));
            },
        }
    }
    alloc.free(parts);
}

test "asset producer runtime sends the default inference credential only to the default endpoint" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();

    const runtime = try Runtime.createOwned(alloc, io_impl.io(), .{
        .inference_api_url = "http://shared.example/ai/v1",
        .inference_api_key = "node-default-key",
    });
    defer {
        runtime.deinit();
        alloc.destroy(runtime);
    }

    // A generator that names no URL routes to the default endpoint and keeps
    // only the unresolved reference; the backend resolves it per request.
    var routed = generating_runtime.GeneratorConfig{ .provider = .antfly, .model = try alloc.dupe(u8, "gen"), .url = "" };
    defer routed.deinit(alloc);
    try runtime.routeGeneratorConfig(alloc, &routed);
    try std.testing.expectEqualStrings(runtime.inference_api_url.?, routed.url);
    try std.testing.expectEqualStrings("node-default-key", routed.api_key.?);

    // Any other (third-party) URL never inherits the node credential.
    try std.testing.expect(runtime.defaultInferenceCredentialReference("http://third.example/ai/v1") == null);
    try std.testing.expect(runtime.defaultInferenceCredentialReference(null) == null);
    const token = (try runtime.resolveDefaultInferenceCredential(alloc, runtime.inference_api_url)).?;
    defer alloc.free(token);
    try std.testing.expectEqualStrings("node-default-key", token);

    var extractor = extracting.Config{ .provider = .antfly, .model = try alloc.dupe(u8, "ext") };
    defer extractor.deinit(alloc);
    try runtime.routeExtractorConfig(alloc, &extractor);
    try std.testing.expectEqualStrings("node-default-key", extractor.api_key.?);
}

test "asset producer runtime scopes the default credential by an explicit producer url" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();

    const runtime = try Runtime.createOwned(alloc, io_impl.io(), .{
        .inference_api_url = "http://shared.example/ai/v1",
        .inference_api_key = "node-default-key",
    });
    defer {
        runtime.deinit();
        alloc.destroy(runtime);
    }

    // Naming the default endpoint explicitly is still the default endpoint.
    var explicit_default = generating_runtime.GeneratorConfig{
        .provider = .antfly,
        .model = try alloc.dupe(u8, "gen"),
        .url = try alloc.dupe(u8, "http://shared.example/"),
    };
    defer explicit_default.deinit(alloc);
    try runtime.routeGeneratorConfig(alloc, &explicit_default);
    try std.testing.expectEqualStrings("http://shared.example/", explicit_default.url);
    try std.testing.expectEqualStrings("node-default-key", explicit_default.api_key.?);

    // An explicit task credential wins over the node default.
    var own_key = generating_runtime.GeneratorConfig{
        .provider = .antfly,
        .model = try alloc.dupe(u8, "gen"),
        .url = try alloc.dupe(u8, "http://shared.example/ai/v1"),
        .api_key = try alloc.dupe(u8, "task-key"),
    };
    defer own_key.deinit(alloc);
    try runtime.routeGeneratorConfig(alloc, &own_key);
    try std.testing.expectEqualStrings("task-key", own_key.api_key.?);

    // A third-party URL never inherits it.
    var third_party = generating_runtime.GeneratorConfig{
        .provider = .antfly,
        .model = try alloc.dupe(u8, "gen"),
        .url = try alloc.dupe(u8, "http://third.example/ai/v1"),
    };
    defer third_party.deinit(alloc);
    try runtime.routeGeneratorConfig(alloc, &third_party);
    try std.testing.expect(third_party.api_key == null);

    var extractor_default = extracting.Config{
        .provider = .antfly,
        .model = try alloc.dupe(u8, "ext"),
        .url = try alloc.dupe(u8, "http://SHARED.example/ai/v1"),
    };
    defer extractor_default.deinit(alloc);
    try runtime.routeExtractorConfig(alloc, &extractor_default);
    try std.testing.expectEqualStrings("node-default-key", extractor_default.api_key.?);

    var extractor_third = extracting.Config{
        .provider = .antfly,
        .model = try alloc.dupe(u8, "ext"),
        .url = try alloc.dupe(u8, "http://third.example/ai/v1"),
    };
    defer extractor_third.deinit(alloc);
    try runtime.routeExtractorConfig(alloc, &extractor_third);
    try std.testing.expect(extractor_third.api_key == null);
}

test "asset producer runtime external inference endpoint is canonical and authoritative" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();

    const runtime = try Runtime.createOwned(alloc, io_impl.io(), .{
        .inference_api_url = "http://inference-worker.example/",
    });
    defer {
        runtime.deinit();
        alloc.destroy(runtime);
    }

    try std.testing.expectEqualStrings("http://inference-worker.example/ai/v1", runtime.inference_api_url.?);

    const generator = runtime.effectiveGeneratorConfig(.{
        .provider = .antfly,
        .model = "BAAI/bge-m3",
        .url = "",
    });
    try std.testing.expectEqualStrings(runtime.inference_api_url.?, generator.url);

    const reader = runtime.effectiveReaderConfig(.{
        .provider = .antfly,
        .model = "reader-model",
    });
    try std.testing.expectEqualStrings(runtime.inference_api_url.?, reader.resolvedUrl().?);

    const transcriber = runtime.effectiveTranscriberConfig(.{
        .provider = .antfly,
        .model = "transcriber-model",
    });
    try std.testing.expectEqualStrings(runtime.inference_api_url.?, transcriber.resolvedUrl().?);

    const extractor = runtime.effectiveExtractorConfig(.{
        .provider = .antfly,
        .model = "extractor-model",
    });
    try std.testing.expectEqualStrings(runtime.inference_api_url.?, extractor.resolvedUrl().?);
}

test "asset producer runtime parses reader multimodal parts" {
    const alloc = std.testing.allocator;
    var source = try parseReaderSource(alloc, "", "[{\"type\":\"text\",\"text\":\"read\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,aaa\"}]");
    defer source.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), source.images.len);
    try std.testing.expectEqualStrings("read", source.prompt.?);
}

test "asset producer runtime parses reader string array source" {
    const alloc = std.testing.allocator;
    var source = try parseReaderSource(alloc, "[\"data:image/png;base64,aaa\",\"data:image/jpeg;base64,bbb\"]", null);
    defer source.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), source.images.len);
    try std.testing.expectEqualStrings("data:image/png;base64,aaa", source.images[0]);
    try std.testing.expectEqualStrings("data:image/jpeg;base64,bbb", source.images[1]);
}

test "asset producer runtime parses empty reader array source as empty input" {
    const alloc = std.testing.allocator;
    var source = try parseReaderSource(alloc, "[]", null);
    defer source.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), source.images.len);
}

fn expectOpenAiMultimodalGeneratorRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(.POST, req.method);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"gemma4\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"content\":[") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"type\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"type\":\"media\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"type\":\"image_url\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"url\":\"data:image/png;base64,aaa\"") != null);
}

test "asset producer runtime passes rendered media parts to generators" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/chat/completions", .assert_request = expectOpenAiMultimodalGeneratorRequest, .respond = .{
            .body = "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":\"vision result\"}}]}",
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();

    const cfg_json = try std.fmt.allocPrint(alloc, "{{\"provider\":\"openai\",\"model\":\"gemma4\",\"url\":\"{s}\"}}", .{server.baseUrl()});
    defer alloc.free(cfg_json);

    var result: ?[]u8 = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            cfg: []const u8,
            out: *?[]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produce(a, .{
                .producer_type = .generator,
                .config_json = cfg,
                .source_text = "describe",
                .source_parts_json = "[{\"type\":\"text\",\"text\":\"describe\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,aaa\",\"mime_type\":\"image/png\"}]",
                .content_type = "text/plain",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, producer, cfg_json, &result, &run_err });
    try server.handleOne();
    try group.await(io);
    if (run_err) |err| return err;
    defer alloc.free(result.?);
    try std.testing.expectEqualStrings("vision result", result.?);
}

test "asset producer runtime passes rendered bytes to embedded generators without base64" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();

    const Local = struct {
        calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .generate_messages_with_attachments = generate,
                .model_capabilities = capabilities,
            };
        }

        fn capabilities(
            _: *anyopaque,
            _: Allocator,
            _: []const u8,
            task: inference_work.Task,
        ) !inference_work.InferenceCapabilities {
            if (task != .generate) return error.TestUnexpectedResult;
            return .{
                .task = .generate,
                .input_modalities = .{ .text = true, .image = true },
                .accepted_mime_types = .{ .text_plain = true, .image_png = true },
                .input_granularity = .page,
                .batch = .{
                    .mode = .serial_compatibility,
                    .preferred_items = 8,
                    .max_items = 128,
                    .max_encoded_media_bytes = 64 * 1024 * 1024,
                    .max_decoded_pixels = 50_000_000,
                    .max_media_parts_per_item = 8,
                },
                .output = .generated_text,
                .borrowed_attachments = true,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn generate(
            ptr: *anyopaque,
            a: Allocator,
            model: []const u8,
            messages: []const generating_runtime.ChatMessage,
            attachments: []const inference_work.Attachment,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("google/gemma-4-mm", model);
            try std.testing.expectEqual(@as(usize, 1), messages.len);
            const parts = switch (messages[0].content orelse return error.TestUnexpectedResult) {
                .parts => |value| value,
                else => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(@as(usize, 2), parts.len);
            try std.testing.expectEqualStrings("Transcribe exactly", parts[0].text);
            try std.testing.expectEqual(@as(usize, 0), parts[1].media.data.len);
            try std.testing.expectEqual(@as(usize, 1), attachments.len);
            try std.testing.expectEqualSlices(u8, &.{ 0x89, 0x50, 0x4e, 0x47 }, attachments[0].bytes);
            try std.testing.expectEqualStrings("image/png", attachments[0].content_type);
            try std.testing.expectEqualStrings(if (self.calls == 1) "page:3" else "page:4", attachments[0].identity.item_id);
            try std.testing.expectEqualStrings("doc-a", attachments[0].identity.source_fingerprint.?);
            try std.testing.expectEqual(@as(?u32, @intCast(self.calls + 2)), attachments[0].identity.page_number);
            return try a.dupe(u8, "borrowed vision result");
        }
    };

    const png = [_]u8{ 0x89, 0x50, 0x4e, 0x47 };
    var local = Local{};
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const requests = [_]asset_producer.Request{
        .{
            .producer_type = .generator,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"google/gemma-4-mm\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"Transcribe exactly\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "doc-a",
            .item_id = "page:3",
            .page_number = 3,
            .media = &.{.{ .bytes = &png, .mime_type = "image/png" }},
        },
        .{
            .producer_type = .generator,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"google/gemma-4-mm\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"Transcribe exactly\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "doc-a",
            .item_id = "page:4",
            .page_number = 4,
            .media = &.{.{ .bytes = &png, .mime_type = "image/png" }},
        },
    };
    const producer = runtime.producer();
    try std.testing.expectEqual(inference_work.BatchMode.serial_compatibility, try producer.batchMode(alloc, &requests));
    const results = try producer.produceBatch(alloc, &requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }
    try std.testing.expectEqual(@as(usize, 2), results.len);
    for (results) |result| try std.testing.expectEqualStrings("borrowed vision result", result);
    try std.testing.expectEqual(@as(usize, 2), local.calls);
}

fn expectOpenAiToolGeneratorRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(.POST, req.method);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"tools\":[") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"tool_choice\":{\"type\":\"function\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"name\":\"emit_relations\"") != null);
}

test "asset producer runtime stores generator tool call arguments" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/chat/completions", .assert_request = expectOpenAiToolGeneratorRequest, .respond = .{
            .body =
            \\{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"emit_relations","arguments":"{\"relations\":[{\"type\":\"signed\",\"target\":{\"id\":\"Ada\"}}]}"}}]}}]}
            ,
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();

    const cfg_json = try std.fmt.allocPrint(alloc,
        \\{{"provider":"openai","model":"gemma4","url":"{s}","tool_output":"arguments","tool_name":"emit_relations","tool_choice":{{"type":"function","function":{{"name":"emit_relations"}}}},"tools":[{{"type":"function","function":{{"name":"emit_relations","parameters":{{"type":"object"}}}}}}]}}
    , .{server.baseUrl()});
    defer alloc.free(cfg_json);

    var result: ?[]u8 = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            cfg: []const u8,
            out: *?[]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produce(a, .{
                .producer_type = .generator,
                .config_json = cfg,
                .source_text = "signed by Ada",
                .content_type = "application/json",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, producer, cfg_json, &result, &run_err });
    try server.handleOne();
    try group.await(io);
    if (run_err) |err| return err;
    defer alloc.free(result.?);
    try std.testing.expectEqualStrings("{\"relations\":[{\"type\":\"signed\",\"target\":{\"id\":\"Ada\"}}]}", result.?);
}

test "asset producer runtime stores forced tool arguments from plain json content" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/chat/completions", .assert_request = expectOpenAiToolGeneratorRequest, .respond = .{
            .body =
            \\{"choices":[{"message":{"role":"assistant","content":"{\"relations\":[{\"type\":\"mentioned in\",\"target\":{\"id\":\"Ada\"}}]}"}}]}
            ,
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();

    const cfg_json = try std.fmt.allocPrint(alloc,
        \\{{"provider":"openai","model":"gemma4","url":"{s}","tool_output":"arguments","tool_name":"emit_relations","tool_choice":{{"type":"function","function":{{"name":"emit_relations"}}}},"tools":[{{"type":"function","function":{{"name":"emit_relations","parameters":{{"type":"object"}}}}}}]}}
    , .{server.baseUrl()});
    defer alloc.free(cfg_json);

    var result: ?[]u8 = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            cfg: []const u8,
            out: *?[]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produce(a, .{
                .producer_type = .generator,
                .config_json = cfg,
                .source_text = "mentioned Ada",
                .content_type = "application/json",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, producer, cfg_json, &result, &run_err });
    try server.handleOne();
    try group.await(io);
    if (run_err) |err| return err;
    defer alloc.free(result.?);
    try std.testing.expectEqualStrings("{\"relations\":[{\"type\":\"mentioned in\",\"target\":{\"id\":\"Ada\"}}]}", result.?);
}

fn expectAntflyGenerateBatchRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(.POST, req.method);
    try std.testing.expectEqualStrings("Bearer test-token", req.header("Authorization") orelse "");
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"mode\":\"sync\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"custom_id\":\"0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"custom_id\":\"1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"local-generator\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"content\":\"first prompt\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"content\":\"second prompt\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"max_tokens\":24") != null);

    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
    defer parsed.deinit();
    const requests = parsed.value.object.get("requests") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), requests.array.items.len);
    for (requests.array.items) |item| {
        const body = item.object.get("body") orelse return error.TestUnexpectedResult;
        try expectJsonI64Field(body, "max_tokens", 24);
        try expectJsonF32Field(body, "temperature", 0.25);
        try expectJsonF32Field(body, "top_p", 0.9);
        try expectJsonI64Field(body, "top_k", 40);
        try expectJsonF32Field(body, "frequency_penalty", 0.1);
        try expectJsonF32Field(body, "presence_penalty", 0.2);
    }
}

fn expectJsonI64Field(value: std.json.Value, field: []const u8, expected: i64) !void {
    const raw = value.object.get(field) orelse return error.TestUnexpectedResult;
    const actual = switch (raw) {
        .integer => |integer| integer,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(expected, actual);
}

fn expectJsonF32Field(value: std.json.Value, field: []const u8, expected: f32) !void {
    const raw = value.object.get(field) orelse return error.TestUnexpectedResult;
    const actual: f32 = switch (raw) {
        .float => |float| @floatCast(float),
        .integer => |integer| @floatFromInt(integer),
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectApproxEqAbs(expected, actual, 0.0001);
}

fn testNativeReaderCapabilities(
    _: *anyopaque,
    _: Allocator,
    _: []const u8,
    task: inference_work.Task,
) !inference_work.InferenceCapabilities {
    if (task != .read) return error.TestUnexpectedResult;
    return .{
        .task = .read,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true, .image_jpeg = true, .image_webp = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .native,
            .preferred_items = 8,
            .max_items = local_reader_batch_ceiling,
            .max_encoded_media_bytes = 64 * 1024 * 1024,
            .max_decoded_pixels = 50_000_000,
            .max_media_parts_per_item = 1,
        },
        .output = .read_result,
        .borrowed_attachments = true,
    };
}

test "owned asset producer foreground contract follows the selected route" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();

    const Local = struct {
        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .read_images = readImages,
                .model_capabilities = testNativeReaderCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn readImages(_: *anyopaque, _: Allocator, _: []const u8, _: readers.Request) ![]readers.Result {
            return error.TestUnexpectedResult;
        }

        fn readImagesWithContext(_: *anyopaque, _: Allocator, _: []const u8, _: readers.Request, context: RequestContext) ![]readers.Result {
            try context.check();
            return error.TestUnexpectedResult;
        }
    };

    var local = Local{};
    const runtime = try Runtime.createOwned(alloc, io_impl.io(), .{ .antfly_provider = local.provider() });
    const producer = runtime.ownedProducer();
    defer producer.deinit(alloc);
    try std.testing.expect(runtime.http.allocator.vtable == std.heap.smp_allocator.vtable);
    try std.testing.expect(!runtime.http.config.cookies_enabled);

    try std.testing.expect(!try producer.foregroundBoundedForRequests(alloc, &.{.{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
        .source_text = "image",
    }}));
    try std.testing.expect(try producer.foregroundBoundedForRequests(alloc, &.{.{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"remote-reader\",\"url\":\"http://127.0.0.1:8082\"}",
        .source_text = "image",
    }}));
    try std.testing.expect(try producer.foregroundBoundedForRequests(alloc, &.{.{
        .producer_type = .copy,
        .config_json = "",
        .source_text = "copy",
    }}));

    var controlled_provider = local.provider();
    controlled_provider.read_images_with_context = Local.readImagesWithContext;
    const controlled_runtime = try Runtime.createOwned(alloc, io_impl.io(), .{ .antfly_provider = controlled_provider });
    const controlled = controlled_runtime.ownedProducer();
    defer controlled.deinit(alloc);
    try std.testing.expect(try controlled.foregroundBoundedForRequests(alloc, &.{.{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
        .source_text = "image",
    }}));
}

test "asset producer runtime preserves generator policies for single and batch dispatch" {
    const alloc = std.testing.allocator;
    var registry = provider_limits.Registry.init(alloc);
    defer registry.deinit();
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .limits = &registry });
    defer runtime.deinit();
    const raw =
        \\{"provider":"antfly","model":"test","api_url":"http://127.0.0.1:1","max_tokens":10,"rate_limit":{"tokens_per_minute":1}}
    ;
    var parsed = try parseGeneratorProducerConfig(alloc, raw);
    defer parsed.deinit(alloc);
    try std.testing.expectEqual(@as(?i64, 1), parsed.generator.rate_limit.?.tokens_per_minute);
    const request = asset_producer.Request{ .producer_type = .generator, .config_json = raw, .source_text = "hello" };
    try std.testing.expectError(error.ProviderTokenBudgetExceeded, runtime.produceOne(alloc, request));
    try std.testing.expectError(error.ProviderTokenBudgetExceeded, runtime.tryGenerateBatch(alloc, &.{ request, request }));
}

test "asset producer runtime batches compatible antfly generator requests" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Fixture = struct {
        fn discover(req: httpx.testing_mod.RequestInfo) !void {
            if (req.header(remote_capabilities.discovery_shape_header)) |shape|
                try std.testing.expectEqualStrings("2:2:1:24", shape);
        }
    };
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/ai/v1/models", .assert_request = Fixture.discover, .respond = .{
            .body = "{\"generators\":{\"local-generator\":{\"inputs\":[\"text\",\"image\"],\"inference_capabilities\":{\"task\":\"generate\",\"batch\":{\"mode\":\"serial_compatibility\",\"preferred_items\":8,\"max_items\":128,\"max_encoded_bytes\":104857600,\"max_decoded_pixels\":0,\"max_media_parts_per_item\":8,\"per_item_failures\":true}}}}}",
        } },
        .{ .method = .POST, .path = "/generate/batch", .assert_request = expectAntflyGenerateBatchRequest, .respond = .{
            .body =
            \\{"object":"generate.batch","data":[
            \\{"custom_id":"0","index":0,"response":{"id":"gen-0","object":"chat.completion","created":1,"model":"local-generator","choices":[{"index":0,"message":{"role":"assistant","content":"first answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}},
            \\{"custom_id":"1","index":1,"response":{"id":"gen-1","object":"chat.completion","created":1,"model":"local-generator","choices":[{"index":0,"message":{"role":"assistant","content":"second answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}}
            \\],"summary":{"total":2,"succeeded":2,"failed":0},"execution":{"requested_items":2,"native_batches":0,"native_items":0,"serial_items":2,"fallback_items":0}}
            ,
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();

    const cfg_json = try std.fmt.allocPrint(alloc, "{{\"provider\":\"antfly\",\"model\":\"local-generator\",\"url\":\"{s}\",\"api_key\":\"test-token\",\"max_tokens\":24,\"temperature\":0.25,\"top_p\":0.9,\"top_k\":40,\"frequency_penalty\":0.1,\"presence_penalty\":0.2}}", .{server.baseUrl()});
    defer alloc.free(cfg_json);

    var results: ?[][]u8 = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            cfg: []const u8,
            out: *?[][]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produceBatch(a, &.{
                .{
                    .producer_type = .generator,
                    .config_json = cfg,
                    .source_text = "first prompt",
                    .content_type = "text/plain",
                },
                .{
                    .producer_type = .generator,
                    .config_json = cfg,
                    .source_text = "second prompt",
                    .content_type = "text/plain",
                },
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, producer, cfg_json, &results, &run_err });
    try server.handleOne(); // invocation
    try server.handleOne(); // execution
    try std.testing.expectEqual(@as(usize, 1), server.routeHitCount(0));
    try group.await(io);
    if (run_err) |err| return err;
    defer {
        for (results.?) |result| alloc.free(result);
        alloc.free(results.?);
    }
    try std.testing.expectEqual(@as(usize, 2), results.?.len);
    try std.testing.expectEqualStrings("first answer", results.?[0]);
    try std.testing.expectEqualStrings("second answer", results.?[1]);
}

fn testRemoteReaderIdentity(comptime framed: bool, comptime second: []const u8) !void {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const secret_dir = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(secret_dir);
    const secret_path = try std.fs.path.join(alloc, &.{ secret_dir, "reader-secrets.json" });
    defer alloc.free(secret_path);
    var secrets = try common_secrets.FileStore.initWithIo(alloc, io, secret_path);
    defer secrets.deinit();
    var stored = try secrets.put(alloc, "reader.test", "reader-bearer");
    stored.deinit(alloc);
    const Auth = struct {
        fn check(request: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer reader-bearer", request.header("Authorization") orelse return error.MissingHeader);
            if (request.method == .GET) {
                if (request.header(remote_capabilities.discovery_shape_header)) |shape|
                    // Planning may probe one item before binding the full batch.
                    try std.testing.expect(std.mem.eql(u8, shape, "2:1:2:-") or std.mem.eql(u8, shape, "2:2:2:-"));
            }
            if (framed and request.method == .POST) {
                try std.testing.expectEqualStrings(httpx.attachment_envelope.content_type, request.header("Content-Type") orelse return error.MissingHeader);
                var envelope = try httpx.attachment_envelope.parseAlloc(std.testing.allocator, request.body, .{});
                defer envelope.deinit();
                try std.testing.expectEqual(@as(usize, 2), envelope.attachments.len);
                for (envelope.attachments) |attachment| {
                    try std.testing.expectEqualStrings("image/png", attachment.mime_type);
                    try std.testing.expectEqual(@as(usize, 24), attachment.data.len);
                }
                try std.testing.expect(std.mem.indexOf(u8, envelope.metadata, "attachment:0") != null);
                try std.testing.expect(std.mem.indexOf(u8, envelope.metadata, "attachment:1") != null);
            }
        }
    };
    const catalog = if (framed) "{\"readers\":{\"florence\":{\"inputs\":[\"image\"],\"inference_capabilities\":{\"version\":4,\"task\":\"read\",\"input_modalities\":[\"image\"],\"accepted_mime_types\":[\"image/png\"],\"input_granularity\":\"page\",\"output\":\"read_result\",\"result_cardinality\":\"one_per_item\",\"prompt_policy\":\"explicit\",\"borrowed_attachments\":false,\"framed_attachments\":true,\"task_limits\":{\"max_text_bytes_per_item\":81920,\"max_input_tokens_per_item\":null,\"max_output_tokens_per_item\":1024,\"max_candidates_per_request\":null,\"max_schema_bytes\":null},\"transport_limits\":{\"json\":{\"max_request_bytes\":8388608},\"framed_attachments\":{\"max_request_bytes\":134217728,\"max_metadata_bytes\":16777216,\"max_attachments\":1024,\"max_mime_bytes\":1024}},\"batch\":{\"mode\":\"native\",\"preferred_items\":2,\"max_items\":2,\"max_encoded_media_bytes\":104857600,\"max_decoded_pixels\":1000000,\"max_media_parts_per_item\":1,\"per_item_failures\":false}}}}}" else "{\"readers\":{\"florence\":{\"inputs\":[\"image\"],\"inference_capabilities\":{\"version\":4,\"task\":\"read\",\"input_modalities\":[\"image\"],\"accepted_mime_types\":[\"image/png\"],\"input_granularity\":\"page\",\"output\":\"read_result\",\"result_cardinality\":\"one_per_item\",\"prompt_policy\":\"explicit\",\"borrowed_attachments\":false,\"framed_attachments\":false,\"task_limits\":{\"max_text_bytes_per_item\":81920,\"max_input_tokens_per_item\":null,\"max_output_tokens_per_item\":1024,\"max_candidates_per_request\":null,\"max_schema_bytes\":null},\"transport_limits\":{\"json\":{\"max_request_bytes\":8388608},\"framed_attachments\":{\"max_request_bytes\":134217728,\"max_metadata_bytes\":16777216,\"max_attachments\":1024,\"max_mime_bytes\":1024}},\"batch\":{\"mode\":\"native\",\"preferred_items\":2,\"max_items\":2,\"max_encoded_media_bytes\":104857600,\"max_decoded_pixels\":1000000,\"max_media_parts_per_item\":1,\"per_item_failures\":false}}}}}";
    const resolved = (try remote_capabilities.parseModelCapabilities(alloc, catalog, "florence", .read)).?;
    try resolved.validate();
    const response = try std.json.Stringify.valueAlloc(alloc, .{
        .object = "list",
        .data = .{
            .{ .text = "page one", .object = "read.result", .index = 0 },
            .{ .text = second, .status = "complete", .object = "read.result", .index = 1 },
        },
        .model = "florence",
        .usage = .{ .prompt_tokens = 1, .completion_tokens = 2, .total_tokens = 3 },
        .execution = .{ .requested_items = 2, .native_batches = 1, .native_items = 2, .serial_items = 0, .rejected_items = 0, .fallback_items = 0 },
    }, .{});
    defer alloc.free(response);
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/ai/v1/models", .assert_request = Auth.check, .respond = .{
            .body = catalog,
        } },
        .{ .method = .POST, .path = "/read", .assert_request = Auth.check, .respond = .{
            .body = response,
        } },
    });
    defer server.deinit();
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .secret_store = &secrets });
    defer runtime.deinit();
    const producer = runtime.producer();
    const cfg_json = try std.fmt.allocPrint(
        alloc,
        "{{\"provider\":\"antfly\",\"model\":\"florence\",\"api_key\":\"${{secret:reader.test}}\",\"url\":\"{s}\"}}",
        .{server.baseUrl()},
    );
    defer alloc.free(cfg_json);
    var png = @as([24]u8, @splat(0));
    @memcpy(png[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(png[12..16], "IHDR");
    std.mem.writeInt(u32, png[16..20], 2, .big);
    std.mem.writeInt(u32, png[20..24], 3, .big);
    const media = [_][1]asset_producer.EncodedMedia{
        .{.{ .bytes = &png, .mime_type = "image/png" }},
        .{.{ .bytes = &png, .mime_type = "image/png" }},
    };
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .reader, .config_json = cfg_json, .source_text = "", .inline_media_trusted = true, .item_id = "page-1", .source_fingerprint = "doc-a", .page_number = 1, .media = &media[0] },
        .{ .producer_type = .reader, .config_json = cfg_json, .source_text = "", .inline_media_trusted = true, .item_id = "page-2", .source_fingerprint = "doc-b", .page_number = 2, .media = &media[1] },
    };

    var result: ?asset_producer.ProducedBatch = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;
    defer group.cancel(io);
    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            reqs: []const asset_producer.Request,
            out: *?asset_producer.ProducedBatch,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            _ = p.batchMode(a, reqs) catch |err| {
                err_out.* = err;
                return;
            };
            out.* = p.produceBatchReported(a, reqs) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };
    try group.concurrent(io, Fiber.run, .{ alloc, producer, &requests, &result, &run_err });
    var serving = std.Io.Group.init;
    defer serving.cancel(io);
    var server_err: ?anyerror = null;
    const Serve = struct {
        fn run(s: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
            while (true) s.handleOne() catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    try serving.concurrent(io, Serve.run, .{ &server, &server_err });
    try group.await(io);
    // Capability leases can reuse discovery, so the fixture must not wait for
    // a fixed request count after the producer has completed successfully.
    serving.cancel(io);
    if (server_err) |err| {
        if (err != error.Canceled) return err;
    }
    if (run_err) |err| return err;
    var batch = result.?;
    defer batch.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), batch.execution.native_items);
    try std.testing.expectEqual(@as(usize, 1), batch.execution.native_batches);
    try std.testing.expect(batch.items[0].identity.eql(.{ .item_id = "page-1", .source_fingerprint = "doc-a", .page_number = 1 }));
    try std.testing.expect(batch.items[1].identity.eql(.{ .item_id = "page-2", .source_fingerprint = "doc-b", .page_number = 2 }));
    try std.testing.expectEqualStrings("page one", batch.items[0].result.value);
    if (std.mem.eql(u8, second, "page two")) {
        try std.testing.expectEqualStrings(second, batch.items[1].result.value);
    } else {
        try std.testing.expectEqual(error.DocumentUnresolved, batch.items[1].result.item_error.cause);
        try std.testing.expect(!batch.items[1].result.item_error.retryable);
    }
}

test "asset producer runtime preserves remote reader healthy pages beside malformed OCR" {
    try testRemoteReaderIdentity(false, "");
    try testRemoteReaderIdentity(false, "A|B\n---|---\n1|2|3");
    try testRemoteReaderIdentity(true, "<table><tr><th>A<th>B<tr><td>B</table>");
}

test "asset producer runtime preserves remote reader identity and native execution" {
    try testRemoteReaderIdentity(false, "page two");
}

test "asset producer runtime preserves framed remote reader identity and server secret" {
    try testRemoteReaderIdentity(true, "page two");
}

test "asset producer runtime preserves generator item failures" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .GET, .path = "/ai/v1/models", .respond = .{
            .body = "{\"generators\":{\"gemma4\":{\"inputs\":[\"text\",\"image\"],\"inference_capabilities\":{\"task\":\"generate\",\"batch\":{\"mode\":\"serial_compatibility\",\"preferred_items\":8,\"max_items\":128,\"max_encoded_bytes\":104857600,\"max_decoded_pixels\":0,\"max_media_parts_per_item\":8,\"per_item_failures\":true}}}}}",
        } },
        .{ .method = .POST, .path = "/generate/batch", .respond = .{
            .body =
            \\{"object":"generate.batch","data":[
            \\{"custom_id":"0","index":0,"response":{"choices":[{"message":{"content":"ok"}}]}},
            \\{"custom_id":"1","index":1,"error":{"code":"INVALID_REQUEST","message":"unreadable","retryable":false}}
            \\],"summary":{"total":2,"succeeded":1,"failed":1},"execution":{"requested_items":2,"native_batches":0,"native_items":0,"serial_items":2,"fallback_items":0}}
            ,
        } },
    });
    defer server.deinit();
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();
    const cfg_json = try std.fmt.allocPrint(
        alloc,
        "{{\"provider\":\"antfly\",\"model\":\"gemma4\",\"url\":\"{s}\"}}",
        .{server.baseUrl()},
    );
    defer alloc.free(cfg_json);
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .generator, .config_json = cfg_json, .source_text = "one", .item_id = "page-1", .page_number = 1 },
        .{ .producer_type = .generator, .config_json = cfg_json, .source_text = "two", .item_id = "page-2", .page_number = 2 },
    };
    var result: ?asset_producer.ProducedBatch = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            reqs: []const asset_producer.Request,
            out: *?asset_producer.ProducedBatch,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produceBatchReported(a, reqs) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };
    try group.concurrent(io, Fiber.run, .{ alloc, producer, &requests, &result, &run_err });
    try server.handleOne(); // invocation
    try server.handleOne(); // execution
    try group.await(io);
    if (run_err) |err| return err;
    var batch = result.?;
    defer batch.deinit(alloc);
    try std.testing.expectEqualStrings("ok", batch.items[0].result.value);
    try std.testing.expectEqual(error.GenerateBatchItemRejected, batch.items[1].result.item_error.cause);
    try std.testing.expectEqual(inference_work.ItemFailure.Code.invalid_request, batch.items[1].result.item_error.code);
    try std.testing.expect(!batch.items[1].result.item_error.retryable);
    try std.testing.expect(batch.items[1].identity.eql(.{ .item_id = "page-2", .page_number = 2 }));
}

test "generator item failures preserve remote retry guidance" {
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "one", .item_id = "page-1" },
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "two", .item_id = "page-2" },
    };
    const payload =
        \\{"data":[
        \\{"index":0,"error":{"code":"SERVICE_UNAVAILABLE","retryable":true,"retry_after_ms":1250}},
        \\{"index":1,"error":{"code":"CONTENT_TOO_LARGE","retryable":false}}
        \\],"execution":{"requested_items":2,"native_batches":0,"native_items":0,"serial_items":2,"rejected_items":0,"fallback_items":0}}
    ;
    const parsed = try parseAntflyGenerateBatchResponseAlloc(std.testing.allocator, payload, &requests);
    var batch = asset_producer.ProducedBatch{ .items = parsed.items, .execution = parsed.execution };
    defer batch.deinit(std.testing.allocator);

    const transient = batch.items[0].result.item_error;
    try std.testing.expectEqual(error.GenerateBatchItemRetryable, transient.cause);
    try std.testing.expectEqual(inference_work.ItemFailure.Code.service_unavailable, transient.code);
    try std.testing.expect(transient.retryable);
    try std.testing.expectEqual(@as(?u64, 1250), transient.retry_after_ms);

    const terminal = batch.items[1].result.item_error;
    try std.testing.expectEqual(error.GenerateBatchItemRejected, terminal.cause);
    try std.testing.expectEqual(inference_work.ItemFailure.Code.content_too_large, terminal.code);
    try std.testing.expect(!terminal.retryable);
}

test "asset producer runtime routes antfly reader without url to local provider" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        read_calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .read_images = readImages,
                .model_capabilities = testNativeReaderCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn readImages(ptr: *anyopaque, a: Allocator, model: []const u8, request: readers.Request) ![]readers.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.read_calls += 1;
            try std.testing.expectEqualStrings("local-reader", model);
            try std.testing.expectEqual(@as(usize, 1), request.images.len);
            try std.testing.expectEqualStrings(test_png_data_uri, request.images[0]);
            try std.testing.expectEqualStrings("extract", request.prompt.?);
            try std.testing.expectEqual(readers.InlineContentTrust.untrusted, request.inline_content_trust);

            const out = try a.alloc(readers.Result, 1);
            out[0] = .{ .text = try a.dupe(u8, "local read text") };
            return out;
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const result = try producer.produce(alloc, .{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
        .source_text = "",
        .source_parts_json = "[{\"type\":\"text\",\"text\":\"extract\"},{\"type\":\"media\",\"url\":\"data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD\"}]",
        .content_type = "text/plain",
    });
    defer alloc.free(result);

    try std.testing.expectEqualStrings("local read text", result);
    try std.testing.expectEqual(@as(usize, 1), local.read_calls);
}

test "asset producer runtime batches compatible antfly reader requests" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        read_calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .read_images = readImages,
                .model_capabilities = testNativeReaderCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn readImages(ptr: *anyopaque, a: Allocator, model: []const u8, request: readers.Request) ![]readers.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.read_calls += 1;
            try std.testing.expectEqualStrings("local-reader", model);
            try std.testing.expectEqual(@as(usize, 2), request.images.len);
            try std.testing.expectEqualStrings(test_png_data_uri, request.images[0]);
            try std.testing.expectEqualStrings(test_png_data_uri, request.images[1]);
            try std.testing.expect(request.prompt == null);
            try std.testing.expectEqual(readers.InlineContentTrust.trusted_internal, request.inline_content_trust);

            const out = try a.alloc(readers.Result, 2);
            out[0] = .{ .text = try a.dupe(u8, "first") };
            out[1] = .{ .text = try a.dupe(u8, "second") };
            return out;
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const requests = [_]asset_producer.Request{
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
            .source_text = test_png_data_uri,
            .content_type = "text/plain",
            .inline_media_trusted = true,
        },
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
            .source_text = test_png_data_uri,
            .content_type = "text/plain",
            .inline_media_trusted = true,
        },
    };
    try std.testing.expect(try producer.canProduceBatch(alloc, &requests));
    const results = try producer.produceBatch(alloc, &requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expectEqualStrings("first", results[0]);
    try std.testing.expectEqualStrings("second", results[1]);
    try std.testing.expectEqual(@as(usize, 1), local.read_calls);

    const multi_image_prompt = [_]asset_producer.Request{.{
        .producer_type = .reader,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
        .source_text = "[\"data:image/png;base64,aaa\",\"data:image/png;base64,bbb\"]",
        .content_type = "text/plain",
        .inline_media_trusted = true,
    }};
    try std.testing.expect(!(try producer.canProduceBatch(alloc, &multi_image_prompt)));
}

test "asset producer raw raster selection requires local physical capability and borrows pixels" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();

    const Local = struct {
        expected: [2][*]const u8,
        calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .model_capabilities = capabilities,
                .read_raster_images_reported = readRasters,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn capabilities(_: *anyopaque, _: Allocator, _: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            var result = try testNativeReaderCapabilities(undefined, undefined, "", task);
            result.borrowed_rasters = true;
            return result;
        }

        fn readRasters(
            ptr: *anyopaque,
            result_alloc: Allocator,
            model: []const u8,
            request: readers.RasterRequest,
        ) !readers.BatchResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("florence2", model);
            try std.testing.expectEqualStrings("<OCR>", request.prompt.?);
            try std.testing.expectEqual(@as(usize, 2), request.images.len);
            for (request.images, 0..) |raster, i| {
                try std.testing.expectEqual(@intFromPtr(self.expected[i]), @intFromPtr(raster.bytes.ptr));
                try std.testing.expectEqual(@as(u32, 2), raster.width);
                try std.testing.expectEqual(@as(u32, 1), raster.height);
                try std.testing.expectEqual(@as(usize, 8), raster.stride_bytes);
            }
            const out = try result_alloc.alloc(readers.Result, 2);
            for (out, request.images, 0..) |*result, raster, i| result.* = .{
                .text = try result_alloc.dupe(u8, if (i == 0) "first" else "second"),
                .item_id = try result_alloc.dupe(u8, raster.item_id),
                .source_fingerprint = if (raster.source_fingerprint) |value| try result_alloc.dupe(u8, value) else null,
                .page_number = raster.page_number,
            };
            return .{
                .items = out,
                .execution = .{ .requested_items = 2, .native_batches = 1, .native_items = 2 },
            };
        }
    };

    var first_pixels = [_]u8{ 1, 2, 3, 255, 4, 5, 6, 255 };
    var second_pixels = [_]u8{ 7, 8, 9, 255, 10, 11, 12, 255 };
    var local = Local{ .expected = .{ first_pixels[0..].ptr, second_pixels[0..].ptr } };
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();
    const requests = [_]asset_producer.Request{
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"florence2\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "doc",
            .item_id = "page:1",
            .page_number = 1,
        },
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"florence2\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "doc",
            .item_id = "page:2",
            .page_number = 2,
        },
    };
    const rasters = [_]readers.RasterImage{
        .{ .bytes = &first_pixels, .width = 2, .height = 1, .stride_bytes = 8, .item_id = "page:1", .source_fingerprint = "doc", .page_number = 1 },
        .{ .bytes = &second_pixels, .width = 2, .height = 1, .stride_bytes = 8, .item_id = "page:2", .source_fingerprint = "doc", .page_number = 2 },
    };
    try std.testing.expect(try producer.borrowedRasterBatchAvailable(alloc, &requests));
    var batch = try producer.produceBorrowedRasterBatchReported(alloc, &requests, &rasters);
    defer batch.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expectEqualStrings("first", batch.items[0].result.value);
    try std.testing.expectEqualStrings("second", batch.items[1].result.value);
    first_pixels[0] = 99;
    try std.testing.expectEqualStrings("first", batch.items[0].result.value);

    var remote_requests = requests;
    remote_requests[0].config_json = "{\"provider\":\"antfly\",\"model\":\"florence2\",\"url\":\"https://inference.example/ai/v1\"}";
    remote_requests[1].config_json = remote_requests[0].config_json;
    try std.testing.expect(!try producer.borrowedRasterBatchAvailable(alloc, &remote_requests));
}

test "asset producer runtime batches local encoded media without base64 adaptation" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        read_calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .read_images = readImages,
                .read_encoded_images = readEncodedImages,
                .model_capabilities = testNativeReaderCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn readImages(_: *anyopaque, _: Allocator, _: []const u8, _: readers.Request) ![]readers.Result {
            return error.TestUnexpectedResult;
        }

        fn readEncodedImages(ptr: *anyopaque, a: Allocator, model: []const u8, request: readers.EncodedRequest) ![]readers.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("local-reader", model);
            try std.testing.expectEqual(@as(usize, 2), request.images.len);
            for (request.images, 0..) |image, i| {
                const expected = if (i == 0) &test_png_2x3 else &test_png_3x3;
                try std.testing.expectEqualSlices(u8, expected, image.bytes);
                try std.testing.expectEqualStrings("image/png", image.mime_type);
                try std.testing.expectEqualStrings(if (i == 0) "first-source" else "second-source", image.source_fingerprint.?);
            }
            try std.testing.expectEqualStrings("<OCR>", request.prompt.?);
            try std.testing.expect(request.source_fingerprint != null);

            const out = try a.alloc(readers.Result, 2);
            out[0] = .{ .text = try a.dupe(u8, "first") };
            out[1] = .{ .text = try a.dupe(u8, "second") };
            self.read_calls += 1;
            return out;
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const requests = [_]asset_producer.Request{
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "first-source",
            .media = &.{.{ .bytes = &test_png_2x3, .mime_type = "image/png" }},
        },
        .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .source_fingerprint = "second-source",
            .media = &.{.{ .bytes = &test_png_3x3, .mime_type = "image/png" }},
        },
    };
    try std.testing.expect(try producer.canProduceBatch(alloc, &requests));
    try std.testing.expectEqual(inference_work.BatchMode.native, try producer.batchMode(alloc, &requests));
    const results = try producer.produceBatch(alloc, &requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqualStrings("first", results[0]);
    try std.testing.expectEqualStrings("second", results[1]);
    try std.testing.expectEqual(@as(usize, 1), local.read_calls);
}

fn expectSingleImageOpenAiReaderRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(.POST, req.method);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, req.body, "\"type\":\"image_url\""));
}

test "asset producer runtime keeps prompt-level remote readers sequential" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/chat/completions", .assert_request = expectSingleImageOpenAiReaderRequest, .respond = .{
            .body = "{\"choices\":[{\"finish_reason\":\"stop\",\"message\":{\"content\":\"ocr text\"}}]}",
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(alloc, &client);
    defer runtime.deinit();
    const producer = runtime.producer();
    const cfg_json = try std.fmt.allocPrint(
        alloc,
        "{{\"provider\":\"openai\",\"model\":\"vision-reader\",\"base_url\":\"{s}\"}}",
        .{server.baseUrl()},
    );
    defer alloc.free(cfg_json);

    const requests = [_]asset_producer.Request{
        .{ .producer_type = .reader, .config_json = cfg_json, .source_text = "data:image/png;base64,aaa", .content_type = "text/plain" },
        .{ .producer_type = .reader, .config_json = cfg_json, .source_text = "data:image/png;base64,bbb", .content_type = "text/plain" },
    };
    try std.testing.expect(!(try producer.canProduceBatch(alloc, &requests)));

    var results: ?[][]u8 = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(
            a: Allocator,
            p: asset_producer.Producer,
            cfg: []const u8,
            out: *?[][]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            out.* = p.produceBatch(a, &.{
                .{ .producer_type = .reader, .config_json = cfg, .source_text = "data:image/png;base64,aaa", .content_type = "text/plain" },
                .{ .producer_type = .reader, .config_json = cfg, .source_text = "data:image/png;base64,bbb", .content_type = "text/plain" },
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, producer, cfg_json, &results, &run_err });
    try server.handleOne();
    try server.handleOne();
    try group.await(io);
    if (run_err) |err| return err;
    defer {
        for (results.?) |result| alloc.free(result);
        alloc.free(results.?);
    }
    try std.testing.expectEqual(@as(usize, 2), results.?.len);
    try std.testing.expectEqualStrings("ocr text", results.?[0]);
    try std.testing.expectEqualStrings("ocr text", results.?[1]);
}

test "asset producer runtime chunks local antfly reader batches to inference cap" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        read_calls: usize = 0,
        batch_lengths: [2]usize = .{ 0, 0 },

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .read_images = readImages,
                .model_capabilities = testNativeReaderCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn readImages(ptr: *anyopaque, a: Allocator, model: []const u8, request: readers.Request) ![]readers.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("local-reader", model);
            try std.testing.expect(request.images.len > 0);
            try std.testing.expect(request.images.len <= localReaderBatchMaxImages());
            try std.testing.expect(request.prompt == null);
            if (self.read_calls >= self.batch_lengths.len) return error.TestUnexpectedResult;
            if (self.read_calls == 0)
                try std.testing.expectEqualStrings("head-source", request.source_fingerprint.?)
            else
                try std.testing.expectEqualStrings("tail-source", request.source_fingerprint.?);
            self.batch_lengths[self.read_calls] = request.images.len;
            self.read_calls += 1;

            const out = try a.alloc(readers.Result, request.images.len);
            var filled: usize = 0;
            errdefer {
                for (out[0..filled]) |*result| readers.deinitResult(a, result);
                a.free(out);
            }
            for (request.images, 0..) |image, i| {
                out[i] = .{ .text = try a.dupe(u8, image) };
                filled += 1;
            }
            return out;
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const expected_batch_images = localReaderBatchMaxImages();
    const request_count = expected_batch_images + 1;
    const urls = try alloc.alloc([]u8, request_count);
    defer alloc.free(urls);
    var urls_filled: usize = 0;
    defer {
        for (urls[0..urls_filled]) |url| alloc.free(url);
    }
    const requests = try alloc.alloc(asset_producer.Request, request_count);
    defer alloc.free(requests);
    for (0..request_count) |i| {
        urls[i] = try alloc.dupe(u8, test_png_data_uri);
        urls_filled += 1;
        requests[i] = .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-reader\"}",
            .source_text = urls[i],
            .content_type = "text/plain",
            .source_fingerprint = if (i < expected_batch_images) "head-source" else "tail-source",
        };
    }

    const results = try producer.produceBatch(alloc, requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, request_count), results.len);
    try std.testing.expectEqual(@as(usize, 2), local.read_calls);
    try std.testing.expectEqual(expected_batch_images, local.batch_lengths[0]);
    try std.testing.expectEqual(@as(usize, 1), local.batch_lengths[1]);
    for (results, urls) |result, url| {
        try std.testing.expectEqualStrings(url, result);
    }
}

test "asset producer runtime batches compatible antfly transcriber requests" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        transcribe_calls: std.atomic.Value(usize) = .init(0),

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .transcribe_audio = transcribeAudio,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn transcribeAudio(ptr: *anyopaque, a: Allocator, model: []const u8, request: transcribing.Request) !transcribing.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.transcribe_calls.fetchAdd(1, .monotonic);
            try std.testing.expectEqualStrings("local-transcriber", model);
            try std.testing.expectEqualStrings("en-US", request.language.?);
            if (std.mem.startsWith(u8, request.url, "gs://")) return error.TestUnexpectedResult;
            if (std.mem.startsWith(u8, request.url, "data:")) try std.testing.expectEqualStrings("data:audio/wav;base64,ZmFrZQ==", request.url);
            const text = if (std.mem.endsWith(u8, request.url, "a.wav")) "first transcript" else "second transcript";
            return .{
                .text = try a.dupe(u8, text),
                .language = try a.dupe(u8, "en-US"),
            };
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const inline_audio = asset_producer.Request{
        .producer_type = .transcriber,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-transcriber\"}",
        .source_text = "DATA:audio/wav;BASE64,AQ==",
        .content_type = "text/plain",
    };
    const inline_plan = try producer.invocationMemoryForRequests(alloc, &.{inline_audio});
    try std.testing.expectEqual(inference_work.AttachmentTransport.data_uri, inline_plan.attachment_transport);
    var remote_audio = inline_audio;
    remote_audio.source_text = "file:///tmp/audio.wav";
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        producer.invocationMemoryForRequests(alloc, &.{ inline_audio, remote_audio }),
    );

    const requests = [_]asset_producer.Request{
        .{
            .producer_type = .transcriber,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-transcriber\",\"language_code\":\"en-US\"}",
            .source_text = "file:///tmp/a.wav",
            .content_type = "text/plain",
        },
        .{
            .producer_type = .transcriber,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-transcriber\",\"language_code\":\"en-US\"}",
            .source_text = "file:///tmp/b.wav",
            .content_type = "text/plain",
        },
    };
    try std.testing.expect(try producer.canProduceBatch(alloc, &requests));
    try std.testing.expectEqual(
        inference_work.BatchMode.serial_compatibility,
        try producer.batchMode(alloc, &requests),
    );

    const results = try producer.produceBatch(alloc, &requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expectEqualStrings("first transcript", results[0]);
    try std.testing.expectEqualStrings("second transcript", results[1]);
    try std.testing.expectEqual(@as(usize, 2), local.transcribe_calls.load(.monotonic));
    const borrowed_request = asset_producer.Request{
        .producer_type = .transcriber,
        .config_json = requests[0].config_json,
        .source_text = "gs://private/must-not-fetch.wav",
        .content_type = "text/plain",
        .inline_media_trusted = true,
        .media = &.{.{ .bytes = "fake", .mime_type = "audio/wav" }},
    };
    const borrowed_plan = try producer.invocationMemoryForRequests(alloc, &.{borrowed_request});
    try std.testing.expectEqual(inference_work.AttachmentTransport.data_uri, borrowed_plan.attachment_transport);
    const borrowed = try runtime.transcribe(alloc, borrowed_request);
    defer alloc.free(borrowed);
    try std.testing.expectEqualStrings("second transcript", borrowed);
    try std.testing.expectError(error.ResponseTooLarge, runtime.transcribe(alloc, .{
        .producer_type = .transcriber,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-transcriber\",\"max_download_bytes\":1}",
        .source_text = "gs://private/must-not-fetch.wav",
        .inline_media_trusted = true,
        .media = &.{.{ .bytes = "fake", .mime_type = "audio/wav" }},
    }));
}

test "asset producer runtime routes antfly transcriber without url to local provider" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        transcribe_calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .transcribe_audio = transcribeAudio,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        pub fn transcribeAudio(ptr: *anyopaque, a: Allocator, model: []const u8, request: transcribing.Request) !transcribing.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.transcribe_calls += 1;
            try std.testing.expectEqualStrings("local-transcriber", model);
            try std.testing.expectEqualStrings("file:///tmp/audio.wav", request.url);
            try std.testing.expectEqualStrings("en-US", request.language.?);
            return .{
                .text = try a.dupe(u8, "local transcript"),
                .language = try a.dupe(u8, "en-US"),
            };
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const result = try producer.produce(alloc, .{
        .producer_type = .transcriber,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-transcriber\",\"language_code\":\"en-US\"}",
        .source_text = "file:///tmp/audio.wav",
        .content_type = "text/plain",
    });
    defer alloc.free(result);

    try std.testing.expectEqualStrings("local transcript", result);
    try std.testing.expectEqual(@as(usize, 1), local.transcribe_calls);
}

test "asset producer runtime routes antfly extractor without url to local provider" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        extract_calls: usize = 0,
        response_json: ?[]const u8 = null,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .decide_json = decide,
                .extract = extract,
                .model_capabilities = modelCapabilities,
            };
        }

        fn decide(_: *anyopaque, a: Allocator, raw: []const u8, _: ?RequestContext) ![]u8 {
            if (std.mem.indexOf(u8, raw, "skip") != null) return a.dupe(u8,
                \\{"model":"gate","answers":[{"name":"vote","type":"choice","decision_method":"typed","choice":"no","probabilities":[{"value":"yes","probability":0.1},{"value":"no","probability":0.9}]}],"usage":{"input_tokens":2,"output_tokens":0}}
            );
            return a.dupe(u8,
                \\{"model":"gate","answers":[{"name":"vote","type":"choice","decision_method":"typed","choice":"no","probabilities":[{"value":"yes","probability":0.4},{"value":"no","probability":0.6}]}],"usage":{"input_tokens":2,"output_tokens":0}}
            );
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn modelCapabilities(_: *anyopaque, _: Allocator, _: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            try std.testing.expectEqual(inference_work.Task.extract, task);
            return .{
                .task = .extract,
                .input_modalities = .{ .text = true },
                .accepted_mime_types = .{ .text_plain = true },
                .input_granularity = .item,
                .batch = .{ .mode = .serial_compatibility, .preferred_items = 8, .max_items = 128 },
                .output = .extraction,
                .prompt_policy = .structured_schema,
            };
        }

        pub fn extract(ptr: *anyopaque, a: Allocator, model: []const u8, request: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.extract_calls += 1;
            try std.testing.expectEqualStrings("local-extractor", model);
            try std.testing.expectEqual(@as(usize, 1), request.inputs.len);
            try std.testing.expect(request.inputs[0].id == null);
            try std.testing.expect(std.mem.indexOf(u8, request.inputs[0].content_json, "Ada") != null);
            try std.testing.expect(std.mem.indexOf(u8, request.schema_json, "person") != null);
            return .{
                .allocator = a,
                .json = try a.dupe(u8, self.response_json orelse "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\"}],\"relations\":[]}]}"),
            };
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const result = try producer.produce(alloc, .{
        .producer_type = .extractor,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"local-extractor\",\"schema\":{\"entities\":[\"person\"]}}",
        .source_text = "Ada works at Antfly.",
        .content_type = "application/json",
    });
    defer alloc.free(result);

    try std.testing.expect(std.mem.indexOf(u8, result, "\"entities\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"Ada\"") != null);
    try std.testing.expectEqual(@as(usize, 1), local.extract_calls);

    const split = try producer.produce(alloc, .{
        .producer_type = .extractor,
        .config_json =
        \\{"provider":"antfly","model":"local-extractor","schema":{"entities":["person"]},"units":{"split":"sentence","strip_prefix":"Chair:"}}
        ,
        .source_text = "Ada. Chair: Ada!",
        .content_type = "application/json",
    });
    defer alloc.free(split);
    try std.testing.expectEqual(3, local.extract_calls);
    try std.testing.expect(std.mem.indexOf(u8, split, "\"unit_start\":12") != null);

    const gated: asset_producer.Request = .{
        .producer_type = .extractor,
        .config_json =
        \\{"provider":"antfly","model":"local-extractor","schema":{"entities":["person"]},"units":{"split":"line","gate":{"model":"gate","question":{"type":"choice","name":"vote","instructions":"Vote?","choices":[{"value":"yes"},{"value":"no"}]},"value":"yes","min_probability":0.4}}}
        ,
        .source_text = "skip\nAda",
        .content_type = "application/json",
    };
    try std.testing.expectEqual(inference_work.BatchMode.serial_compatibility, try Runtime.batchMode(&runtime, alloc, &.{ gated, gated }));
    try std.testing.expect(try Runtime.capabilitiesForRequests(&runtime, alloc, &.{gated}) == null);
    const kept = try producer.produce(alloc, gated);
    defer alloc.free(kept);
    try std.testing.expectEqual(4, local.extract_calls);
    try std.testing.expect(std.mem.indexOf(u8, kept, "\"unit_start\":5") != null);

    const invalid = [_][]const u8{
        "{\"object\":\"extraction\",\"model\":\"wrong-model\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[]}",
        "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{},{}]}",
        "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{\"id\":\"different-document\"}]}",
        "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{\"entities\":[1]}]}",
        "{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{\"entities\":[],\"entities\":[]}]}",
    };
    for (invalid) |payload| for ([_][]const u8{ "application/json", "text/plain" }) |content_type| {
        local.response_json = payload;
        try std.testing.expectError(error.InvalidExtractorResponse, producer.produce(alloc, .{
            .producer_type = .extractor,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-extractor\",\"schema\":{\"entities\":[\"person\"]}}",
            .source_text = "Ada works at Antfly.",
            .item_id = "caller-page:000001",
            .content_type = content_type,
        }));
    };
}

test "asset producer runtime privacy projection validates detector evidence before returning artifacts" {
    const privacy = @import("privacy/document.zig");
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    const Local = struct {
        calls: usize = 0,
        invalid: bool = false,
        fn extract(ptr: *anyopaque, a: Allocator, _: []const u8, _: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{ .allocator = a, .json = try a.dupe(u8, if (self.invalid)
                "{\"object\":\"extraction\",\"schema_version\":2,\"model\":\"privacy-test\",\"data\":[{\"entities\":[{\"label\":\"email\",\"start\":0,\"end\":999,\"text\":\"a@b.co\",\"score\":0.9}]}]}"
            else
                "{\"object\":\"extraction\",\"schema_version\":2,\"model\":\"privacy-test\",\"data\":[{\"entities\":[{\"label\":\"email\",\"start\":0,\"end\":6,\"text\":\"a@b.co\",\"score\":0.9}]}]}") };
        }
    };
    var local = Local{};
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = .{
        .ptr = &local,
        .owns_invocation_admission = true,
        .embed_dense_texts = undefined,
        .embed_sparse_texts = undefined,
        .extract = Local.extract,
    } });
    defer runtime.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const config = (try std.json.parseFromSlice(std.json.Value, scratch, "{\"provider\":\"antfly\",\"model\":\"privacy-test\",\"schema_version\":2}", .{})).value;
    const policy = privacy.contract.Policy{ .mode = .monitor, .fields = &.{"body"}, .category_groups = &.{}, .categories = &.{.{ .name = "email" }}, .producer = .{ .revision = "test-v1", .config = config } };
    const resolved = try privacy.resolve(scratch, policy, true);
    const raw = try std.json.Stringify.valueAlloc(scratch, resolved.config, .{});
    const request = asset_producer.Request{ .producer_type = .extractor, .config_json = raw, .source_text = "{\"body\":\"a@b.co\",\"count\":7}", .content_type = "application/json" };
    const output = try runtime.producer().produce(alloc, request);
    defer alloc.free(output);
    try std.testing.expect(std.mem.indexOf(u8, output, "a@b.co") == null);
    try std.testing.expect(std.mem.indexOf(u8, output, "[EMAIL]") != null);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expectEqual(inference_work.BatchMode.serial_compatibility, try runtime.producer().batchMode(alloc, &.{request}));
    local.invalid = true;
    try std.testing.expectError(error.InvalidPrivacySpan, runtime.producer().produce(alloc, request));
    try std.testing.expectEqual(@as(usize, 4), local.calls);
}

test "asset producer runtime batches compatible antfly extractor requests" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        extract_calls: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .extract = extract,
                .model_capabilities = modelCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn modelCapabilities(_: *anyopaque, _: Allocator, _: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            try std.testing.expectEqual(inference_work.Task.extract, task);
            return .{
                .task = .extract,
                .input_modalities = .{ .text = true },
                .accepted_mime_types = .{ .text_plain = true },
                .input_granularity = .item,
                .batch = .{ .mode = .serial_compatibility, .preferred_items = 8, .max_items = 128 },
                .output = .extraction,
                .prompt_policy = .structured_schema,
            };
        }

        pub fn extract(ptr: *anyopaque, a: Allocator, model: []const u8, request: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.extract_calls += 1;
            try std.testing.expectEqualStrings("local-extractor", model);
            try std.testing.expectEqual(@as(usize, 2), request.inputs.len);
            try std.testing.expect(request.inputs[0].id != null);
            try std.testing.expect(request.inputs[1].id != null);
            try std.testing.expect(std.mem.indexOf(u8, request.inputs[0].content_json, "Ada") != null);
            try std.testing.expect(std.mem.indexOf(u8, request.inputs[1].content_json, "Grace") != null);
            return .{
                .allocator = a,
                .json = try std.fmt.allocPrint(
                    a,
                    "{{\"object\":\"extraction\",\"model\":\"local-extractor\",\"data\":[{{\"id\":{f},\"entities\":[{{\"label\":\"person\",\"text\":\"Grace\"}}],\"relations\":[]}},{{\"id\":{f},\"entities\":[{{\"label\":\"person\",\"text\":\"Ada\"}}],\"relations\":[]}}]}}",
                    .{ std.json.fmt(request.inputs[1].id.?, .{}), std.json.fmt(request.inputs[0].id.?, .{}) },
                ),
            };
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const results = try producer.produceBatch(alloc, &.{
        .{
            .producer_type = .extractor,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-extractor\",\"schema\":{\"entities\":[\"person\"]}}",
            .source_text = "Ada works at Antfly.",
            .content_type = "application/json",
        },
        .{
            .producer_type = .extractor,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"local-extractor\",\"schema\":{\"entities\":[\"person\"]}}",
            .source_text = "Grace works at Antfly.",
            .content_type = "application/json",
        },
    });
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expect(std.mem.indexOf(u8, results[0], "\"Ada\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, results[1], "\"Grace\"") != null);
    try std.testing.expectEqual(@as(usize, 1), local.extract_calls);
}

// Regression test for the "9 of 1,231" GLiNER boundary incident: an executor
// that advertises `mode = .none, max_items = 1` (the boundary extraction
// contract; see zig/pkg/inference/src/server/server.zig's
// resolvedExecutorBatchImplementation and GLINER25.md's LengthContract) must
// never see more than one document per extract() invocation, no matter how
// many compatible requests the caller offers at once. `extractorBatchMode`
// (consulted by `batchMode`/`canProduceBatch`) must refuse batching outright,
// and `tryExtractBatchReported`'s own `validateExtractorBatchCompatibility`
// gate must independently refuse it too -- both read the same freshly
// resolved capabilities, so there is no path that can silently widen the
// group after admission.
test "asset producer runtime never batches an extractor that advertises max_items=1" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Local = struct {
        extract_calls: usize = 0,
        max_inputs_seen: usize = 0,

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .extract = extract,
                .model_capabilities = modelCapabilities,
            };
        }

        fn embedDense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]@import("storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        // Mirrors the fixed native_gliner_extraction advertisement: batching
        // is disabled outright (mode = .none), which BatchCapabilities.validate
        // requires to carry preferred_items = max_items = 1.
        fn modelCapabilities(_: *anyopaque, _: Allocator, _: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            try std.testing.expectEqual(inference_work.Task.extract, task);
            return .{
                .task = .extract,
                .input_modalities = .{ .text = true },
                .accepted_mime_types = .{ .text_plain = true },
                .input_granularity = .item,
                .batch = .{ .mode = .none, .preferred_items = 1, .max_items = 1 },
                .output = .extraction,
                .prompt_policy = .structured_schema,
            };
        }

        pub fn extract(ptr: *anyopaque, a: Allocator, model: []const u8, request: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.extract_calls += 1;
            self.max_inputs_seen = @max(self.max_inputs_seen, request.inputs.len);
            try std.testing.expectEqualStrings("gliner-boundary", model);
            // The one invariant this regression test exists to lock in: every
            // wire request the provider path issues carries exactly one
            // document, matching the executor's advertised max_items. Falling
            // back to sequential production (BatchIncompatible, not a batch
            // chunk) leaves each Input.id null, so the response envelope
            // matches the single-item shape (no "id" field) rather than the
            // native-batch shape.
            try std.testing.expectEqual(@as(usize, 1), request.inputs.len);
            try std.testing.expect(request.inputs[0].id == null);
            return .{
                .allocator = a,
                .json = try a.dupe(u8, "{\"object\":\"extraction\",\"model\":\"gliner-boundary\",\"data\":[{\"entities\":[],\"relations\":[]}]}"),
            };
        }
    };

    var local = Local{};
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .antfly_provider = local.provider() });
    defer runtime.deinit();
    const producer = runtime.producer();

    const config_json = "{\"provider\":\"antfly\",\"model\":\"gliner-boundary\",\"schema\":{\"entities\":[\"person\"]}}";
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .extractor, .config_json = config_json, .source_text = "Ada works at Antfly.", .content_type = "application/json" },
        .{ .producer_type = .extractor, .config_json = config_json, .source_text = "Grace works at Antfly.", .content_type = "application/json" },
        .{ .producer_type = .extractor, .config_json = config_json, .source_text = "Alan works at Antfly.", .content_type = "application/json" },
    };

    // The admission check must independently agree that this producer cannot
    // batch: canProduceBatch/batchMode consult the same capabilities.
    try std.testing.expect(!try producer.canProduceBatch(alloc, &requests));

    const results = try producer.produceBatch(alloc, &requests);
    defer {
        for (results) |result| alloc.free(result);
        alloc.free(results);
    }

    try std.testing.expectEqual(@as(usize, 3), results.len);
    try std.testing.expectEqual(@as(usize, 3), local.extract_calls);
    try std.testing.expectEqual(@as(usize, 1), local.max_inputs_seen);
}

test "decision functions extraction rejects removed decision outputs and preserves ordinary classification" {
    const a = std.testing.allocator;
    const expected = extracting.ResponseExpectation{ .model = "m", .item_count = 1, .schema_version = 2 };
    const ordinary = "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":2,\"data\":[{\"classifications\":[{\"name\":\"route\",\"label\":\"account\",\"score\":0.7}]}]}";
    const result = try extractionResultJsonAlloc(a, ordinary, expected, null, false);
    defer a.free(result);
    for ([_][]const u8{
        "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":2,\"data\":[{\"decisions\":[]}]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":2,\"data\":[{\"classifications\":[{\"name\":\"route\",\"label\":\"account\",\"similarity\":0.7}]}]}",
    }) |invalid| try std.testing.expectError(error.InvalidExtractorResponse, extractionResultJsonAlloc(a, invalid, expected, null, false));
}

test "decision functions materialized enrichment records version model and source provenance" {
    const a = std.testing.allocator;
    const Fake = struct {
        fn decide(_: *anyopaque, alloc: Allocator, _: []const u8, _: ?RequestContext) ![]u8 {
            return alloc.dupe(u8, "{\"model\":\"resolved-model\",\"answers\":[{\"name\":\"refund\",\"type\":\"predicate\",\"decision_method\":\"typed\",\"probability\":0.9}],\"usage\":{\"input_tokens\":2,\"output_tokens\":0}}");
        }
    };
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = undefined, .owns_invocation_admission = true, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .decide_json = Fake.decide } });
    defer runtime.deinit();
    const specification = "{\"version\":\"v1\",\"decider\":{\"provider\":\"antfly\",\"model\":\"mock\"},\"questions\":[{\"name\":\"refund\",\"type\":\"predicate\",\"instructions\":\"Refund?\"}]}";
    for ([_]?[]const u8{ null, "[{\"type\":\"text\",\"text\":\"refund\"}]", "[{\"type\":\"text\",\"text\":\"ref\"},{\"type\":\"text\",\"text\":\"und\"}]" }) |parts| {
        const output = try runtime.producer().produce(a, .{ .producer_type = .decision, .config_json = specification, .source_text = "refund", .source_parts_json = parts });
        a.free(output);
    }
    for ([_][]const u8{ "[{\"type\":\"image_url\",\"image_url\":{\"url\":\"https://example.com/image\"}}]", "[{\"type\":\"text\",\"text\":42}]", "{}", "invalid", "[{\"type\":\"unknown\",\"text\":\"refund\"}]" }) |parts| {
        try std.testing.expectError(error.InvalidDecisionSpecification, runtime.producer().produce(a, .{ .producer_type = .decision, .config_json = specification, .source_text = "refund", .source_parts_json = parts }));
    }
    const response = try runtime.producer().produce(a, .{ .producer_type = .decision, .config_json = specification, .source_text = "refund", .source_fingerprint = "revision-2" });
    defer a.free(response);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, response, .{});
    defer parsed.deinit();
    const provenance = parsed.value.object.get("provenance").?.object;
    try std.testing.expectEqualStrings("v1", provenance.get("version").?.string);
    try std.testing.expectEqualStrings("resolved-model", provenance.get("model").?.string);
    try std.testing.expectEqualStrings("revision-2", provenance.get("source_fingerprint").?.string);
    try std.testing.expect(provenance.get("specification_hash").?.string.len > 0);
}

test "decision functions cascade enrichments advertise batching and share generated escalation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fake = struct {
        fast_calls: std.atomic.Value(usize) = .init(0),
        strong_calls: usize = 0,
        discoveries: usize = 0,
        confident: bool = false,
        fail_discovery: bool = false,
        fn decide(ptr: *anyopaque, alloc: Allocator, _: []const u8, _: ?RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.fast_calls.fetchAdd(1, .monotonic);
            if (self.confident) return alloc.dupe(u8,
                \\{"model":"fast","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"same","probabilities":[{"value":"same","probability":0.99},{"value":"different","probability":0.01}]}],"usage":{"input_tokens":2,"output_tokens":0}}
            );
            return alloc.dupe(u8,
                \\{"model":"fast","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"same","probabilities":[{"value":"same","probability":0.6},{"value":"different","probability":0.4}]}],"usage":{"input_tokens":2,"output_tokens":0}}
            );
        }
        fn generate(ptr: *anyopaque, alloc: Allocator, bytes: []const u8, _: ?RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.strong_calls += 1;
            const body = try std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{});
            const messages = body.object.get("messages").?.array.items;
            const prompt = try std.json.parseFromSliceLeaky(std.json.Value, alloc, messages[1].object.get("content").?.string, .{});
            try std.testing.expectEqual(@as(usize, 2), prompt.object.get("items").?.array.items.len);
            return alloc.dupe(u8,
                \\{"choices":[{"message":{"content":"{\"items\":[{\"item\":0,\"value\":{\"same\":\"same\"}},{\"item\":1,\"value\":{\"same\":\"different\"}}]}"}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}
            );
        }
        fn capabilities(ptr: *anyopaque, _: Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.discoveries += 1;
            if (self.fail_discovery) return error.CapabilityDiscoveryUnavailable;
            return .{ .model_revision = @splat(1), .task = .generate, .input_modalities = .{ .text = true }, .input_granularity = .item, .output = .generated_text, .generation_grammar_v1 = true };
        }
    };
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.init(a, io_impl.io());
    defer client.deinit();
    var fake = Fake{};
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &fake, .owns_invocation_admission = true, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .decide_json = Fake.decide, .generate_json = Fake.generate, .model_capabilities = Fake.capabilities } });
    defer runtime.deinit();
    const specification =
        \\{"version":"v1","decider":{"decision_method":"cascade","cascade":{"stages":[
        \\ {"name":"fast","decider":{"model":"fast"}},
        \\ {"name":"strong","decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"strong"},"probabilities":"verdict_only"},"when":{"question":"same","choice":"same","probability_between":[0.3,0.9]}}]}},
        \\ "questions":[{"name":"same","type":"choice","instructions":"Same entity?","choices":[{"value":"same"},{"value":"different"}]}]}
    ;
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .decision, .config_json = specification, .source_text = "A B", .item_id = "a" },
        .{ .producer_type = .decision, .config_json = specification, .source_text = "C D", .item_id = "b" },
    };
    const producer = runtime.producer();
    try std.testing.expectEqual(inference_work.BatchMode.serial_compatibility, try producer.batchMode(a, &requests));
    var result = try producer.produceBatchReported(a, &requests);
    defer result.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), fake.fast_calls.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1), fake.strong_calls);
    for (result.items) |item| {
        const response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, item.result.value, .{});
        const trace = response.object.get("cascade").?.object;
        try std.testing.expectEqualStrings("strong", trace.get("answered_by").?.string);
        try std.testing.expectEqual(@as(usize, 2), trace.get("stages").?.array.items.len);
        try std.testing.expect(trace.get("stages").?.array.items[1].object.contains("model_revision"));
        const usage = trace.get("stages").?.array.items[1].object.get("usage").?.object;
        try std.testing.expectEqual(@as(i64, 5), usage.get("input_tokens").?.integer);
        try std.testing.expect(usage.get("estimated").?.bool);
        try std.testing.expect(response.object.get("usage").?.object.get("estimated").?.bool);
    }
    try std.testing.expectEqual(@as(usize, 1), fake.discoveries);
    fake.confident = true;
    fake.fail_discovery = true;
    var fast_only = try producer.produceBatchReported(a, &requests);
    defer fast_only.deinit(a);
    for (fast_only.items) |item| try std.testing.expect(item.result == .value);
    const single = try producer.produce(a, requests[0]);
    defer a.free(single);
    try std.testing.expectEqual(@as(usize, 1), fake.discoveries);
    try std.testing.expectEqual(@as(usize, 1), fake.strong_calls);
    // An available local callback must not change the ownership of hosted stages.
    const hosted =
        \\{"version":"v1","decider":{"decision_method":"cascade","cascade":{"stages":[{"name":"a","decider":{"provider":"jev"}},{"name":"b","decider":{"provider":"jev"},"when":{"probability_between":[0.3,0.9]}}]}},"questions":[{"name":"same","type":"predicate","instructions":"Same?"}]}
    ;
    const memory = try producer.invocationMemoryForRequests(a, &.{.{ .producer_type = .decision, .config_json = hosted, .source_text = "text" }});
    try std.testing.expectEqual(inference_work.InvocationAllocatorOwner.caller, memory.allocator_owner);
}

test "decision functions Cloudflare extraction resolves secret references before transport" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "secrets.json", .data =
        \\{"secrets":[{"key":"cloudflare.api_token","value":"fixture-token","created_at_ns":1,"updated_at_ns":1}]}
    });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "secrets.json", a);
    defer a.free(path);
    var store = try common_secrets.FileStore.initWithIo(a, std.testing.io, path);
    defer store.deinit();
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .secret_store = &store });
    defer runtime.deinit();
    var cfg = try extracting.parseConfigFromSlice(a,
        \\{"provider":"cloudflare","account_id":"account","model":"@cf/cloudflare/clairic","api_key":"${secret:cloudflare.api_token}"}
    );
    defer cfg.deinit(a);
    try runtime.routeExtractorConfig(a, &cfg);
    try std.testing.expectEqualStrings("fixture-token", cfg.api_key.?);
    try std.testing.expect(cfg.bearer_token == null);
    var missing = try extracting.parseConfigFromSlice(a,
        \\{"provider":"cloudflare","account_id":"account","model":"@cf/cloudflare/clairic","api_key":"${secret:cloudflare.missing}"}
    );
    defer missing.deinit(a);
    try std.testing.expectError(error.SecretNotFound, runtime.routeExtractorConfig(a, &missing));
}

test "asset producer runtime borrowed pools survive producer teardown and accept bounded large responses" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var shared = managed_embedder.ProviderRuntime.init(a, io);
    defer shared.deinit();
    const first = try Runtime.createOwned(a, io, .{ .provider_runtime = &shared });
    first.deinit();
    a.destroy(first);
    const next = try Runtime.createOwned(a, io, .{ .provider_runtime = &shared });
    defer {
        next.deinit();
        a.destroy(next);
    }
    // The service generation pool has a smaller envelope. Asset operations
    // with a larger explicit budget must not silently inherit that ceiling.
    const body = try a.alloc(u8, (4 << 20) + 16);
    defer a.free(body);
    @memset(body, 'x');
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .GET, .path = "/", .respond = .{ .body = body, .content_type = "application/octet-stream" } }});
    defer server.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(http: *httpx.Client, url: []const u8, expected: usize, out: *?anyerror) std.Io.Cancelable!void {
            var response = http.get(url, .{ .max_response_size = 5 << 20, .timeout_ms = 10000 }) catch |err| {
                out.* = err;
                return;
            };
            defer response.deinit();
            std.testing.expectEqual(expected, response.body.?.len) catch |err| {
                out.* = err;
            };
        }
    };
    try group.concurrent(io, Fiber.run, .{ next.http, server.baseUrl(), body.len, &failure });
    try server.handleOne();
    group.await(io) catch {};
    if (failure) |err| return err;
}

test "asset producer runtime provider ownership unwinds every allocation failure" {
    const Check = struct {
        fn run(a: Allocator) !void {
            const owned = try Runtime.createOwned(a, std.testing.io, .{ .inference_api_url = "http://worker" });
            defer {
                owned.deinit();
                a.destroy(owned);
            }
            var shared = managed_embedder.ProviderRuntime.init(a, std.testing.io);
            defer shared.deinit();
            const borrowed = try Runtime.createOwned(a, std.testing.io, .{ .provider_runtime = &shared });
            borrowed.deinit();
            a.destroy(borrowed);
            _ = try shared.assetHttpClient();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "decision provider plain reader materialization rejects incomplete text before transfer" {
    const a = std.testing.allocator;
    var results = [_]readers.Result{.{ .text = try a.dupe(u8, "partial receipt"), .completion = .length }};
    const result = &results[0];
    defer readers.deinitResult(a, result);
    try std.testing.expectError(error.ReadOutputTruncated, encodeReaderResults(a, "text/plain", &results));
    try std.testing.expectEqualStrings("partial receipt", result.text);
    result.completion = .unresolved;
    try std.testing.expectError(error.DocumentUnresolved, encodeReaderResults(a, "application/json", &results));
}

fn documentExecuteUrl(a: Allocator, endpoint: []const u8, extract: bool) ![]u8 {
    const base = std.mem.trimEnd(u8, endpoint, "/");
    if (std.mem.endsWith(u8, base, if (extract) "/extract/execute" else "/read/execute")) return a.dupe(u8, base);
    const root = if (std.mem.endsWith(u8, base, "/ai/v1")) base[0 .. base.len - 6] else if (std.mem.endsWith(u8, base, "/read") or std.mem.endsWith(u8, base, "/extract")) base[0 .. base.len - (if (std.mem.endsWith(u8, base, "/read")) @as(usize, 5) else 8)] else base;
    if (std.mem.endsWith(u8, root, "/ai/v1")) return std.fmt.allocPrint(a, "{s}/{s}/execute", .{ root, if (extract) "extract" else "read" });
    return std.fmt.allocPrint(a, "{s}/ai/v1/{s}/execute", .{ root, if (extract) "extract" else "read" });
}

const extractionDocumentInput = asset_producer.extractionDocumentInput;
const documentSourceMediaType = asset_producer.documentSourceMediaType;

fn requestsUseDocumentCheckpoints(a: Allocator, requests: []const asset_producer.Request) !bool {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for (requests) |request| switch (request.producer_type) {
        .reader, .document_extraction => return true,
        .extractor => {
            if (try generated_extractor.isGenerated(arena.allocator(), request.config_json) or
                try @import("privacy/document.zig").isManaged(arena.allocator(), request.config_json)) continue;
            if (request.media.len == 0 and try extractionDocumentInput(arena.allocator(), request) != null) return true;
        },
        else => {},
    };
    return false;
}

test "index document checkpoint producer classification borrows wide JSON and URI inputs" {
    const a = std.testing.allocator;
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(a);
    try raw.appendSlice(a, "{\"payload\":[");
    for (0..100_000) |_| try raw.appendSlice(a, "0,");
    try raw.appendSlice(a, "0],\"nested\":{\"documents\":[]}}");
    var bytes: [1024]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&bytes);
    var request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = "{}", .source_text = raw.items };
    try std.testing.expect(try extractionDocumentInput(scratch.allocator(), request) == null);
    try std.testing.expect(scratch.end_index < bytes.len);
    // Find a decoded top-level key after a wide discarded subtree, while
    // retaining exactly its borrowed value rather than the surrounding DOM.
    raw.shrinkRetainingCapacity(raw.items.len - 1);
    try raw.appendSlice(a, ",\"docu\\u006dents\":[{\"id\":\"p\",\"url\":\"https://example.test/p.pdf\"}]}");
    request.source_text = raw.items;
    scratch.reset();
    const selected = (try extractionDocumentInput(scratch.allocator(), request)).?;
    try std.testing.expectEqualStrings("[{\"id\":\"p\",\"url\":\"https://example.test/p.pdf\"}]", selected.documents_json);
    try std.testing.expect(@intFromPtr(selected.documents_json.ptr) >= @intFromPtr(raw.items.ptr));
    for ([_][]const u8{ "{literal", "{\"documents\":[]} trailing", "{\"documents\":[],\"documents\":[]}" }) |invalid| {
        request.source_text = invalid;
        scratch.reset();
        try std.testing.expect(try extractionDocumentInput(scratch.allocator(), request) == null);
    }
    // A large data URI needs no serialized descriptor just to select routing.
    raw.clearRetainingCapacity();
    try raw.appendSlice(a, "data:application/pdf;base64,");
    try raw.appendNTimes(a, 'A', 2 * 1024 * 1024);
    request.source_text = raw.items;
    scratch.reset();
    const uri = (try extractionDocumentInput(scratch.allocator(), request)).?.locator;
    try std.testing.expectEqual(raw.items.ptr, uri.url.ptr);
    try std.testing.expectEqualStrings("application/pdf", uri.mime);
}

test "index document checkpoint producer memory planning preserves text budgets and reserves document transport" {
    const checkpoint = @import("storage/db/enrichment/document_checkpoints.zig");
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var backend = checkpoint.TestBackend.init(a);
    defer backend.deinit();
    var owner = checkpoint.Owner{ .allocator = a, .backend = backend.backend(), .binding = .{ .document = "doc", .producer = "extract", .source_key = "doc", .source_digest = @splat(1), .producer_digest = @splat(2) }, .io = io };
    defer owner.drain();
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .GET, .path = "/ai/v1/models", .respond = .{ .status = 404, .body = "{}" } }});
    defer server.deinit();
    var http = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer http.deinit();
    var runtime = Runtime.initWithOptions(a, &http, .{ .inference_api_url = server.baseUrl() });
    defer runtime.deinit();
    const ordinary = runtime.producer();
    const scoped = ordinary.withInvocationContext(.{ .io = io, .document_checkpoints = owner.factory() });
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(a);
    try raw.appendSlice(a, "{\"values\":[");
    for (0..100_000) |_| try raw.appendSlice(a, "0,");
    try raw.appendSlice(a, "0]}");
    var request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = "{\"provider\":\"antfly\",\"model\":\"fixture\"}", .source_text = raw.items };
    const text = try ordinary.invocationMemoryForRequests(a, &.{request});
    const text_scoped = try scoped.invocationMemoryForRequests(a, &.{request});
    try std.testing.expectEqual(text.fixed_bytes, text_scoped.fixed_bytes);
    try std.testing.expectEqual(text.allocator_limit_bytes, text_scoped.allocator_limit_bytes);
    request.source_text = "https://example.test/document.pdf";
    const uri = try ordinary.invocationMemoryForRequests(a, &.{request});
    const document = try scoped.invocationMemoryForRequests(a, &.{request});
    try std.testing.expectEqual(uri.fixed_bytes + 128 * 1024 * 1024, document.fixed_bytes);
    // An expired caller must not scan input or enter capability discovery.
    const canceled = ordinary.withInvocationContext(.{ .io = io, .deadline_ns = 1, .document_checkpoints = owner.factory() });
    try std.testing.expectError(error.Timeout, canceled.batchMode(a, &.{request}));
}

test "index document checkpoint producer keeps text extraction on the ordinary provider" {
    const checkpoint = @import("storage/db/enrichment/document_checkpoints.zig");
    const a = std.testing.allocator;
    var backend = checkpoint.TestBackend.init(a);
    defer backend.deinit();
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var owner = checkpoint.Owner{ .allocator = a, .backend = backend.backend(), .binding = .{ .document = "doc", .producer = "extract", .source_key = "doc", .source_digest = @splat(1), .producer_digest = @splat(2) }, .io = io };
    defer owner.drain();
    const Local = struct {
        calls: usize = 0,
        fn dense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]managed_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn extract(ptr: *anyopaque, _: Allocator, _: []const u8, request: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as(usize, 1), request.inputs.len);
            try std.testing.expectEqual(@as(?u32, 2), request.schema_version);
            try std.testing.expect(std.mem.indexOf(u8, request.inputs[0].content_json, "person@example.invalid") != null);
            return error.TestTextExtractionReached;
        }
        fn document(_: *anyopaque, _: Allocator, _: []const u8, _: bool, _: RequestContext) ![]u8 {
            return error.TestDocumentTransportUsedForText;
        }
    };
    var local: Local = .{};
    var http = httpx.Client.initWithConfig(a, io, .{});
    defer http.deinit();
    var runtime = Runtime.initWithOptions(a, &http, .{ .antfly_provider = .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse, .extract = Local.extract, .document_json = Local.document } });
    defer runtime.deinit();
    const context: asset_producer.InvocationContext = .{ .io = io, .document_checkpoints = owner.factory() };
    const producer = runtime.producer().withInvocationContext(context);
    for ([_][]const u8{ "Contact person@example.invalid", "{literal person@example.invalid", "{\"body\":\"person@example.invalid\"}" }) |text| {
        const request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = "{\"provider\":\"antfly\",\"model\":\"fixture\",\"schema_version\":2}", .source_text = text, .content_type = "application/json" };
        try std.testing.expectError(error.TestTextExtractionReached, producer.produce(a, request));
    }
    try std.testing.expectEqual(@as(usize, 3), local.calls);
    const copy: asset_producer.Request = .{ .producer_type = .copy, .config_json = "", .source_text = "plain text" };
    try std.testing.expectEqual(inference_work.BatchMode.native, try Runtime.batchModeWithContext(&runtime, a, &.{copy}, context));
}

test "index document checkpoint producer replays accepted work and completed output through native callback" {
    const checkpoint = @import("storage/db/enrichment/document_checkpoints.zig");
    const runs = readers.document_runs;
    const a = std.testing.allocator;
    var backend = checkpoint.TestBackend.init(a);
    defer backend.deinit();
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var owner = checkpoint.Owner{ .allocator = a, .backend = backend.backend(), .binding = .{ .document = "doc", .producer = "read", .source_key = "doc", .source_digest = @splat(1), .producer_digest = @splat(2) }, .io = io };
    defer owner.drain();
    const Local = struct {
        calls: usize = 0,
        physical: usize = 0,
        fn dense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.UnsupportedOperation;
        }
        fn sparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]managed_embedder.SparseEmbedding {
            return error.UnsupportedOperation;
        }
        fn now(_: ?*anyopaque) u64 {
            return checkpoint.now();
        }
        fn invoke(raw: *anyopaque, alloc: Allocator, bytes: []const u8, is_extract: bool, context: RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(!is_extract);
            try std.testing.expect(std.mem.indexOf(u8, bytes, "documents") != null);
            var client = try readers.document_rpc.Client.initBound(alloc, context.document_store, context.io);
            defer client.deinit();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scratch = arena.allocator();
            const store = client.store();
            const record = try store.load(scratch, client.id, client.owner);
            try std.testing.expectEqual(checkpoint.hash(bytes), record.identity.request);
            const lease: runs.Lease = .{ .run_id = client.id, .owner = client.owner, .attempt = record.attempt, .nonce = record.nonce };
            if (!record.prepared) try store.prepare(scratch, lease, record.identity, record.limits, record.inputs, checkpoint.now());
            var session = try runs.Session.init(alloc, store, lease, record.identity, .{ .now_fn = now }, 512, 32 * 1024 * 1024);
            defer session.deinit();
            const key = session.key("accepted-page");
            if (try session.replay(scratch, key, 1024)) |_| {} else {
                self.physical += 1;
                _ = try session.publish(scratch, key, "accepted page", "");
            }
            if (self.calls == 1) return error.InferenceTransportUnavailable;
            const result = "{\"data\":[{\"source_id\":\"source\",\"number\":1,\"text\":\"accepted page\",\"status\":\"complete\"}]}";
            const output = try session.publish(scratch, session.key("final"), result, "");
            try store.finish(scratch, lease, output, checkpoint.now());
            return alloc.dupe(u8, result);
        }
    };
    var local: Local = .{};
    var client = httpx.Client.initWithConfig(a, io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse, .document_json = Local.invoke } });
    defer runtime.deinit();
    const producer = runtime.producer().withInvocationContext(.{ .io = io, .document_checkpoints = owner.factory() });
    const request: asset_producer.Request = .{ .producer_type = .reader, .config_json = "{\"provider\":\"antfly\",\"model\":\"agent\"}", .source_text = "https://documents.example/deck.PDF?revision=1", .content_type = "text/plain" };
    try std.testing.expectError(error.InferenceTransportUnavailable, producer.produce(a, request));
    const second = try producer.produce(a, request);
    defer a.free(second);
    try std.testing.expectEqualStrings("accepted page", second);
    const third = try producer.produce(a, request);
    defer a.free(third);
    try std.testing.expectEqualStrings("accepted page", third);
    try std.testing.expectEqual(@as(usize, 1), local.physical);
    try std.testing.expectEqual(@as(usize, 2), local.calls);
}

fn documentRemoteError(a: Allocator, status: i32, body: []const u8, retry_after_ms: ?*?u64) anyerror {
    if (status == 503 and readers.document_failure.captureCapacityRefusal(a, 503, body, retry_after_ms)) return error.InferenceCapacityUnavailable;
    if (readers.document_failure.documentResponseError(a, status, body)) |err| return err;
    return documentRemoteStatus(status);
}
test "index document checkpoint producer keeps reader timeout phases across signed status codes" {
    try std.testing.expectEqual(error.ReadRequestTimeout, documentRemoteStatus(504));
    try std.testing.expectEqual(error.InferenceTransportUnavailable, documentRemoteError(std.testing.allocator, -1, "", null));
    const execution = "{\"error\":\"ReadExecutionTimeout\"}";
    try std.testing.expectEqual(error.ReadExecutionTimeout, documentRemoteError(std.testing.allocator, 504, execution, null));
    try std.testing.expectEqual(error.ReadRequestTimeout, documentRemoteError(std.testing.allocator, 524, execution, null));
    try std.testing.expectEqual(error.ReadModelLoadTimeout, documentRemoteError(std.testing.allocator, 504,
        \\{"error":"INFERENCE_TIMEOUT","phase":"loading_model","retryable":true}
    , null));
}
fn documentRemoteStatus(status: i32) anyerror {
    if (readers.document_failure.isRequestTimeoutStatus(status)) return error.ReadRequestTimeout;
    return switch (status) {
        401, 403 => error.InferenceEndpointAccessDenied,
        404 => error.ModelNotFound,
        405, 501 => error.DocumentStorageNotConfigured,
        400, 415, 422 => error.InvalidDocumentSource,
        413 => error.ResourceLimitExceeded,
        429 => error.InferenceUpstreamRateLimited,
        else => error.InferenceTransportUnavailable,
    };
}

test "index document checkpoint producer extracts explicit documents and replays the normalized result" {
    const checkpoint = @import("storage/db/enrichment/document_checkpoints.zig");
    const runs = readers.document_runs;
    const a = std.testing.allocator;
    var backend = checkpoint.TestBackend.init(a);
    defer backend.deinit();
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var owner = checkpoint.Owner{ .allocator = a, .backend = backend.backend(), .binding = .{ .document = "receipt", .producer = "extract", .source_key = "receipt", .source_digest = @splat(1), .producer_digest = @splat(2) }, .io = io };
    defer owner.drain();
    const Local = struct {
        calls: usize = 0,
        fn dense(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.UnsupportedOperation;
        }
        fn sparse(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) ![]managed_embedder.SparseEmbedding {
            return error.UnsupportedOperation;
        }
        fn now(_: ?*anyopaque) u64 {
            return checkpoint.now();
        }
        fn invoke(raw: *anyopaque, alloc: Allocator, bytes: []const u8, is_extract: bool, context: RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(is_extract);
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scratch = arena.allocator();
            const body = try std.json.parseFromSliceLeaky(std.json.Value, scratch, bytes, .{});
            try std.testing.expect(body.object.get("inputs") == null);
            const doc = body.object.get("documents").?.array.items[0];
            try std.testing.expectEqualStrings("receipt-1", doc.object.get("id").?.string);
            try std.testing.expectEqual(@as(i64, 2), doc.object.get("pages").?.array.items[0].integer);
            try std.testing.expect(body.object.get("schema") != null);
            var client = try readers.document_rpc.Client.initBound(alloc, context.document_store, context.io);
            defer client.deinit();
            const store = client.store();
            const record = try store.load(scratch, client.id, client.owner);
            try std.testing.expect(record.operation == .extract);
            const lease: runs.Lease = .{ .run_id = client.id, .owner = client.owner, .attempt = record.attempt, .nonce = record.nonce };
            try store.prepare(scratch, lease, record.identity, record.limits, record.inputs, checkpoint.now());
            var session = try runs.Session.init(alloc, store, lease, record.identity, .{ .now_fn = now }, 512, 32 * 1024 * 1024);
            defer session.deinit();
            const result = "{\"object\":\"extraction\",\"model\":\"agent\",\"data\":[{\"id\":\"receipt-1\",\"entities\":[{\"label\":\"person\",\"text\":\"Ada\"}],\"relations\":[]}]}";
            const output = try session.publish(scratch, session.key("final"), result, "");
            try store.finish(scratch, lease, output, checkpoint.now());
            return alloc.dupe(u8, result);
        }
    };
    var local: Local = .{};
    var client = httpx.Client.initWithConfig(a, io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse, .document_json = Local.invoke } });
    defer runtime.deinit();
    const producer = runtime.producer().withInvocationContext(.{ .io = io, .document_checkpoints = owner.factory() });
    const request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = "{\"provider\":\"antfly\",\"model\":\"agent\",\"schema\":{\"entities\":[\"person\"]}}", .source_text = "", .source_parts_json = "{\"documents\":[{\"id\":\"receipt-1\",\"url\":\"https://documents.example/receipts.pdf\",\"pages\":[2]}]}", .content_type = "application/json" };
    const first = try producer.produce(a, request);
    defer a.free(first);
    const replay = try producer.produce(a, request);
    defer a.free(replay);
    try std.testing.expectEqualStrings(first, replay);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"id\":\"receipt-1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"Ada\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"object\"") == null);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "index document checkpoint producer uses duplex remote execution with table routing and persisted final replay" {
    const checkpoint = @import("storage/db/enrichment/document_checkpoints.zig");
    const protocol = readers.document_stream;
    const runs = readers.document_runs;
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var backend = checkpoint.TestBackend.init(a);
    defer backend.deinit();
    var owner = checkpoint.Owner{ .allocator = a, .backend = backend.backend(), .binding = .{ .document = "doc", .producer = "reading", .source_key = "doc", .source_digest = @splat(1), .producer_digest = @splat(2) }, .io = io };
    defer owner.drain();
    const Peer = struct {
        calls: std.atomic.Value(usize) = .init(0),
        reject_status: std.atomic.Value(u16) = .init(0),
        refuse_after_start: std.atomic.Value(bool) = .init(false),
        const Exchange = struct {
            writer: *httpx.Context.StreamWriter,
            reader: *httpx.Context.RequestBodyReader,
            remote: *protocol.Remote,
            fn send(raw: *anyopaque, supplied: protocol.Header, metadata: []const u8, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                var header = supplied;
                header.metadata_len = @intCast(metadata.len);
                header.body_len = @intCast(bytes.len);
                const encoded = try header.encode();
                try self.writer.write(&encoded);
                if (metadata.len > 0) try self.writer.write(metadata);
                if (bytes.len > 0) try self.writer.write(bytes);
            }
            fn receive(self: *@This()) std.Io.Cancelable!void {
                defer self.remote.close();
                while (true) {
                    const frame = protocol.readFrame(self.remote.a, self.reader) catch return;
                    self.remote.receive(frame) catch return;
                }
            }
        };
        fn run(self: *@This(), ctx: *httpx.Context) !httpx.Response {
            _ = self.calls.fetchAdd(1, .monotonic);
            // Consume the opening frame before simulating an HTTP rejection.
            // Closing with unread bytes can reset the connection during upload
            // and mask the status and Retry-After this test needs to observe.
            var reader = ctx.requestBodyReader();
            const opening = try protocol.readFrame(ctx.allocator, &reader);
            defer opening.deinit(ctx.allocator);
            try std.testing.expectEqual(.start, opening.header.kind);
            const rejection = self.reject_status.load(.acquire);
            if (rejection == 504) {
                try ctx.setHeader("Retry-After", "9");
                return ctx.status(504).json(.{ .@"error" = "INFERENCE_TIMEOUT", .phase = "loading_model", .retryable = true });
            }
            if (rejection == 503) {
                try ctx.setHeader("Retry-After", "17");
                return ctx.status(503).json(.{ .@"error" = "SERVICE_UNAVAILABLE", .reason = "inference_admission", .retryable = true });
            }
            if (rejection == 429) try ctx.setHeader("Retry-After", "23");
            if (rejection != 0) return ctx.status(rejection).text("document execution rejected");
            try std.testing.expectEqualStrings("source_table", ctx.header("X-Antfly-Source-Table").?);
            try std.testing.expectEqualStrings("agent", ctx.header("X-Antfly-Document-Model").?);
            try std.testing.expectEqualStrings("1000000", ctx.header("X-Antfly-Document-Token-Budget").?);
            var writer = try ctx.streamResponseWithContentType(200, protocol.content_type);
            if (self.refuse_after_start.load(.acquire)) {
                const body =
                    \\{"error":"SERVICE_UNAVAILABLE","reason":"inference_admission","retryable":true,"retry_after_ms":2300}
                ;
                const head = try (protocol.Header{ .kind = .result, .code = 503, .body_len = body.len }).encode();
                try writer.write(&head);
                try writer.write(body);
                try writer.close();
                return ctx.response.build();
            }
            var remote: protocol.Remote = .{ .a = ctx.allocator, .io = ctx.io, .context = undefined, .send_fn = Exchange.send };
            defer remote.deinit();
            var exchange = Exchange{ .writer = &writer, .reader = &reader, .remote = &remote };
            remote.context = &exchange;
            var group: std.Io.Group = .init;
            defer group.cancel(ctx.io);
            try group.concurrent(ctx.io, Exchange.receive, .{&exchange});
            var client = try readers.document_rpc.Client.initBound(ctx.allocator, remote.view(), ctx.io);
            defer client.deinit();
            var arena = std.heap.ArenaAllocator.init(ctx.allocator);
            defer arena.deinit();
            const scratch = arena.allocator();
            const store = client.store();
            const record = try store.load(scratch, client.id, client.owner);
            try std.testing.expectEqual(checkpoint.hash(opening.body()), record.identity.request);
            const lease: runs.Lease = .{ .run_id = client.id, .owner = client.owner, .attempt = record.attempt, .nonce = record.nonce };
            try store.prepare(scratch, lease, record.identity, record.limits, record.inputs, checkpoint.now());
            const payload = "{\"data\":[{\"text\":\"remote page\",\"status\":\"complete\"}]}";
            const key = checkpoint.hash("remote-final");
            try std.testing.expect(try store.reserve(scratch, lease, key, .{ .output_bytes = payload.len }, checkpoint.now()));
            const ref = try store.complete(scratch, lease, key, .{ .output_bytes = payload.len }, payload, checkpoint.now());
            try store.finish(scratch, lease, ref, checkpoint.now());
            try remote.send(.{ .kind = .result, .code = 200 }, "{\"version\":1,\"usage_known\":true,\"total_tokens\":0}", payload);
            try writer.close();
            return ctx.response.build();
        }
    };
    var peer: Peer = .{};
    var server = httpx.Server.initWithConfig(a, io, .{ .host = "127.0.0.1", .port = 0, .max_body_size = 64 });
    defer server.deinit();
    try server.postStreamingRaw("/ai/v1/read/execute", httpx.Handler.bind(&peer, Peer.run));
    try server.bind();
    var listener = try std.testing.io.concurrent(struct {
        fn serve(http_server: *httpx.Server) void {
            http_server.listen() catch {};
        }
    }.serve, .{&server});
    defer {
        server.stop();
        listener.await(std.testing.io);
    }
    while (!server.listen_started.load(.acquire)) try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{server.wake_port.load(.acquire)});
    defer a.free(url);
    var http = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false, .max_response_size = 64 * 1024 * 1024 });
    defer http.deinit();
    var runtime = Runtime.initWithOptions(a, &http, .{ .inference_api_url = url, .source_table = "source_table" });
    defer runtime.deinit();
    var delay: ?u64 = null;
    const producer = runtime.producer().withInvocationContext(.{ .io = io, .document_checkpoints = owner.factory(), .retry_after_ms = &delay });
    const request: asset_producer.Request = .{ .producer_type = .reader, .config_json = "{\"provider\":\"antfly\",\"model\":\"agent\"}", .source_text = "https://example.test/source.pdf", .content_type = "text/plain" };
    peer.reject_status.store(403, .release);
    try std.testing.expectError(error.InferenceEndpointAccessDenied, producer.produce(a, request));
    peer.reject_status.store(404, .release);
    try std.testing.expectError(error.ModelNotFound, producer.produce(a, request));
    peer.reject_status.store(405, .release);
    try std.testing.expectError(error.DocumentStorageNotConfigured, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, null), delay);
    peer.reject_status.store(429, .release);
    try std.testing.expectError(error.InferenceUpstreamRateLimited, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, 23_000), delay);
    delay = null;
    peer.reject_status.store(524, .release);
    try std.testing.expectError(error.ReadRequestTimeout, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, null), delay);
    peer.reject_status.store(504, .release);
    try std.testing.expectError(error.ReadModelLoadTimeout, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, 9000), delay);
    delay = null;
    peer.reject_status.store(503, .release);
    try std.testing.expectError(error.InferenceCapacityUnavailable, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, 17000), delay);
    peer.reject_status.store(0, .release);
    peer.refuse_after_start.store(true, .release);
    delay = null;
    try std.testing.expectError(error.InferenceCapacityUnavailable, producer.produce(a, request));
    try std.testing.expectEqual(@as(?u64, 2300), delay);
    peer.refuse_after_start.store(false, .release);
    const output = try producer.produce(a, request);
    defer a.free(output);
    try std.testing.expectEqualStrings("remote page", output);
    const replay = try producer.produce(a, request);
    defer a.free(replay);
    try std.testing.expectEqualStrings("remote page", replay);
    try std.testing.expectEqual(@as(usize, 9), peer.calls.load(.acquire));
}

test "index document checkpoint producer checks OCR inside mixed documents" {
    const a = std.testing.allocator;
    const check = @import("antfly_documents").tabular.validateReadPage;
    const valid =
        \\{"data":[{"kind":"audio","origin":"transcription","text":""},{"kind":"page","origin":"native","text":""}]}
    ;
    const results = try readers.checkedDocumentResults(a, valid, check);
    defer a.free(results);
    for (results) |*item| readers.deinitResult(a, item);
    try std.testing.expectError(error.DocumentUnresolved, readers.checkedDocumentResults(a,
        \\{"data":[{"kind":"page","text":"ok"},{"kind":"image","status":"complete","text":"A|B\n---|---\nMonday"}]}
    , check));
}

test "index document checkpoint producer preserves source part prompt and locator precedence" {
    const a = std.testing.allocator;
    var runtime: Runtime = undefined;
    const Case = struct { parts: ?[]const u8, prompt: []const u8, document: bool };
    for ([_]Case{
        .{ .parts = "[{\"type\":\"text\",\"text\":\"Return only the total\"},{\"type\":\"media\",\"url\":\"https://example.test/receipt.png\"}]", .prompt = "Return only the total", .document = false },
        .{ .parts = "[{\"type\":\"media\",\"url\":\"https://example.test/receipt.png\"}]", .prompt = "Describe image", .document = false },
        .{ .parts = "[{\"type\":\"text\",\"text\":\"No media means fallback\"}]", .prompt = "Describe image", .document = true },
        .{ .parts = null, .prompt = "Describe image", .document = true },
    }) |case| {
        const input = try runtime.documentReadBody(a, .{ .producer_type = .reader, .config_json = "{}", .source_text = "https://example.test/fallback.pdf", .source_parts_json = case.parts }, .{ .provider = .antfly, .model = "reader", .prompt = "Describe image" });
        const body = input.body;
        try std.testing.expectEqual(!case.document, input.images);
        defer a.free(body);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(case.prompt, parsed.value.object.get("prompt").?.string);
        if (case.document) {
            try std.testing.expectEqualStrings("https://example.test/fallback.pdf", parsed.value.object.get("documents").?.array.items[0].object.get("url").?.string);
            try std.testing.expect(parsed.value.object.get("images") == null);
        } else {
            try std.testing.expectEqualStrings("https://example.test/receipt.png", parsed.value.object.get("images").?.array.items[0].object.get("url").?.string);
            try std.testing.expect(parsed.value.object.get("documents") == null);
        }
    }
}

test "index document checkpoint producer allocator atomically admits duplex work within its ceiling" {
    const a = std.testing.allocator;
    var io = std.Io.Threaded.init(a, .{});
    defer io.deinit();
    const SlowBacking = struct {
        io: std.Io,
        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
        }
        fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, address: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.io.sleep(.fromMilliseconds(5), .awake) catch return null;
            return std.testing.allocator.rawAlloc(len, alignment, address);
        }
        fn resize(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, address: usize) bool {
            return std.testing.allocator.rawResize(bytes, alignment, len, address);
        }
        fn remap(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, address: usize) ?[*]u8 {
            return std.testing.allocator.rawRemap(bytes, alignment, len, address);
        }
        fn free(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, address: usize) void {
            std.testing.allocator.rawFree(bytes, alignment, address);
        }
    };
    var backing = SlowBacking{ .io = io.io() };
    for (0..16) |_| {
        var budget = inference_work.BoundedInvocationAllocator.init(backing.allocator(), 8);
        const Task = struct {
            allocator: Allocator,
            ready: *std.atomic.Value(u32),
            bytes: ?[]u8 = null,
            fn run(self: *@This()) void {
                _ = self.ready.fetchAdd(1, .acq_rel);
                while (self.ready.load(.acquire) < 2) std.atomic.spinLoopHint();
                self.bytes = self.allocator.alloc(u8, 8) catch null;
            }
        };
        var ready: std.atomic.Value(u32) = .init(0);
        var tasks = [_]Task{ .{ .allocator = budget.allocator(), .ready = &ready }, .{ .allocator = budget.allocator(), .ready = &ready } };
        var group: std.Io.Group = .init;
        defer group.cancel(io.io());
        for (&tasks) |*task| try group.concurrent(io.io(), Task.run, .{task});
        try group.await(io.io());
        try std.testing.expect((tasks[0].bytes == null) != (tasks[1].bytes == null));
        try std.testing.expectEqual(@as(usize, 8), budget.live_bytes);
        try std.testing.expectEqual(@as(usize, 8), budget.peak_live_bytes);
        for (tasks) |task| if (task.bytes) |bytes| budget.allocator().free(bytes);
        try std.testing.expectEqual(@as(usize, 0), budget.live_bytes);
    }
}

test "privacy batches compatible document inspections through native admission" {
    const privacy = @import("privacy/document.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(a, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    const Local = struct {
        calls: usize = 0,
        expected_inputs: usize = 2,
        fn capabilities(_: *anyopaque, _: Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            return .{ .task = .extract, .input_modalities = .{ .text = true }, .accepted_mime_types = .{ .text_plain = true }, .input_granularity = .item, .batch = .{ .mode = .native, .preferred_items = 8, .max_items = 8 }, .output = .extraction, .prompt_policy = .structured_schema };
        }
        fn extract(ptr: *anyopaque, out: Allocator, _: []const u8, request: extracting.Request) !extracting.Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(self.expected_inputs, request.inputs.len);
            for (request.inputs) |input| {
                try std.testing.expect(std.mem.indexOf(u8, input.content_json, "a@b.co") != null);
                try std.testing.expect(std.mem.indexOf(u8, input.content_json, "count") == null);
            }
            const Entity = struct { label: []const u8 = "email", text: []const u8 = "a@b.co", start: usize = 0, end: usize = 6 };
            const Row = struct { id: []const u8, entities: []const Entity };
            const data = try out.alloc(Row, request.inputs.len);
            defer out.free(data);
            const entities = [_]Entity{.{}};
            for (request.inputs, data) |input, *row| row.* = .{ .id = input.id.?, .entities = &entities };
            return .{ .allocator = out, .json = try std.json.Stringify.valueAlloc(out, .{ .object = "extraction", .schema_version = 2, .model = "privacy-test", .data = data }, .{}) };
        }
    };
    var local = Local{};
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .extract = Local.extract, .model_capabilities = Local.capabilities } });
    defer runtime.deinit();
    const config = (try std.json.parseFromSlice(std.json.Value, scratch, "{\"provider\":\"antfly\",\"model\":\"privacy-test\",\"schema_version\":2}", .{})).value;
    for ([_]usize{ 1, 2 }, 0..) |fields, case| {
        local.expected_inputs = if (fields == 1) 2 else 3;
        const policy = privacy.contract.Policy{ .mode = .monitor, .fields = if (fields == 1) &.{"body"} else &.{ "body", "other" }, .category_groups = &.{}, .categories = &.{.{ .name = "email" }}, .producer = .{ .revision = "test-v1", .config = config } };
        const detector = try privacy.resolve(scratch, policy, true);
        const raw = try std.json.Stringify.valueAlloc(scratch, detector.config, .{});
        const requests = [_]asset_producer.Request{
            .{ .producer_type = .extractor, .config_json = raw, .source_text = if (fields == 1) "{\"body\":\"a@b.co\",\"count\":1}" else "{\"body\":\"a@b.co\",\"other\":\"a@b.co\",\"count\":1}", .content_type = "application/json" },
            .{ .producer_type = .extractor, .config_json = raw, .source_text = "{\"body\":\"a@b.co\",\"other\":null,\"count\":2}", .content_type = "application/json" },
            .{ .producer_type = .extractor, .config_json = raw, .source_text = "{\"body\":true}", .content_type = "application/json" },
        };
        const selected = requests[0..if (fields == 1) 2 else 3];
        var result = try runtime.producer().produceBatchReported(a, selected);
        defer result.deinit(a);
        try result.validateForRequests(selected);
        try std.testing.expectEqual(case + 1, local.calls);
        try std.testing.expectEqual(@as(usize, 2), result.execution.native_items);
        for (result.items[0..2]) |item| {
            const value = item.result.value;
            try std.testing.expect(std.mem.indexOf(u8, value, "a@b.co") == null);
            try std.testing.expect(std.mem.indexOf(u8, value, "[EMAIL]") != null);
        }
        if (fields == 2) {
            try std.testing.expectEqual(error.InvalidPrivacyFieldType, result.items[2].result.item_error.cause);
            try std.testing.expectEqual(@as(usize, 1), result.execution.rejected_items);
        }
    }
}

test "privacy empty selected fields reserve host memory without an inference provider" {
    const privacy = @import("privacy/document.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(a, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(a, &client);
    defer runtime.deinit();
    const resolved = try privacy.resolve(scratch, .{ .mode = .monitor, .fields = &.{"body"} }, true);
    const config = try std.json.Stringify.valueAlloc(scratch, resolved.config, .{});
    const request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = config, .source_text = "{\"body\":null,\"other\":7}", .content_type = "application/json" };
    const producer = runtime.producer();
    const memory = try producer.invocationMemoryForRequests(a, &.{request});
    try std.testing.expectEqual(inference_work.InvocationAllocatorOwner.caller, memory.allocator_owner);
    try std.testing.expect(memory.fixed_bytes > 0);
    try std.testing.expectEqual(inference_work.BatchMode.native, try producer.batchMode(a, &.{request}));
    try std.testing.expect(try producer.capabilitiesForRequests(a, &.{request}) == null);
    const output = try producer.produce(a, request);
    defer a.free(output);
    const parsed = try std.json.parseFromSlice(std.json.Value, scratch, output, .{});
    try std.testing.expect(parsed.value.object.get("body").? == .null);
    try std.testing.expectEqual(@as(i64, 7), parsed.value.object.get("other").?.integer);
}

test "privacy maximum field cohort planning releases document DOMs within the resolution budget" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(a, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(a, &client);
    defer runtime.deinit();
    runtime.execution.max_response_bytes = 8 * 1024 * 1024;
    var fields: [64][]const u8 = undefined;
    var document: std.json.Value = .{ .object = .empty };
    for (&fields, 0..) |*field, i| {
        field.* = try std.fmt.allocPrint(scratch, "f{d}", .{i});
        try document.object.put(scratch, field.*, .{ .string = "he\"llo" });
    }
    const source = try std.json.Stringify.valueAlloc(scratch, document, .{});
    const cfg = try std.json.parseFromSliceLeaky(std.json.Value, scratch,
        \\{"generator":{"provider":"openai","model":"gpt-4.1","api_key":"","url":"http://127.0.0.1:1/v1"},"output":"auto","output_schema":{"type":"object","properties":{"findings":{"type":"array","items":{"type":"object","properties":{"category":{"type":"string"},"start":{"type":"integer"},"end":{"type":"integer"}},"required":["category","start","end"],"additionalProperties":false}},"padding":{"type":"string"}},"required":["findings","padding"],"additionalProperties":false}}
    , .{});
    const privacy = @import("privacy/document.zig");
    const resolved = try privacy.resolve(scratch, .{ .mode = .monitor, .fields = &fields, .category_groups = &.{}, .categories = &.{.{ .name = "email" }}, .producer = .{ .type = .generator, .revision = "memory-fixture-v1", .config = cfg } }, true);
    const config = try std.json.Stringify.valueAlloc(scratch, resolved.config, .{});
    var requests: [50]asset_producer.Request = undefined;
    for (&requests) |*request| request.* = .{ .producer_type = .generator, .config_json = config, .source_text = source, .content_type = "application/json" };
    const plan = try runtime.producer().invocationMemoryForRequests(a, &requests);
    try plan.validate();
    try std.testing.expectEqual(inference_work.InvocationAllocatorOwner.caller, plan.allocator_owner);
    try std.testing.expect(plan.fixed_bytes < 512 * 1024 * 1024);
    try std.testing.expectEqual(try std.math.mul(usize, 50, try privacy.projectionLimit(source.len, 1 << 20)), plan.max_result_bytes);
    const payload = try scratch.alloc(u8, 2 << 20);
    @memset(payload, 'x');
    try document.object.put(scratch, "unselected", .{ .string = payload });
    const large_source = try std.json.Stringify.valueAlloc(scratch, document, .{});
    requests[0].source_text = large_source;
    const mixed = try runtime.producer().invocationMemoryForRequests(a, &requests);
    try mixed.validate();
    const difference = large_source.len - source.len;
    try std.testing.expectEqual(plan.max_result_bytes + 3 * difference, mixed.max_result_bytes);
    try std.testing.expectEqual(try privacy.projectionLimit(large_source.len, 1 << 20), mixed.max_result_bytes_per_item);
    const byte_growth = (invocation_nonmedia_allocator_multiplier + 4) * difference;
    try std.testing.expect(mixed.fixed_bytes >= plan.fixed_bytes + byte_growth);
    // One large source must not inflate every sibling's reservation.
    try std.testing.expect(mixed.fixed_bytes < plan.fixed_bytes + byte_growth + 16 * 1024);
}

test "privacy disclosure follows explicit default linked and generated execution routes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const privacy = @import("privacy/contract.zig");
    const configs = [_][]const u8{
        "{\"provider\":\"antfly\",\"model\":\"extractor\"}",
        "{\"provider\":\"antfly\",\"model\":\"extractor\",\"url\":\"https://explicit.example/ai/v1\"}",
        "{\"provider\":\"antfly\",\"model\":\"extractor\",\"api_url\":\"https://explicit.example/ai/v1\"}",
        "{\"generator\":{\"provider\":\"antfly\",\"model\":\"generator\"}}",
        "{\"method\":\"generated\",\"generator\":{\"provider\":\"antfly\",\"model\":\"generator\"}}",
        "{\"generator\":{\"provider\":\"openai\",\"model\":\"hosted\"}}",
        "{\"generator\":{\"provider\":\"apple\",\"model\":\"local\"}}",
        "{\"provider\":\"mock\"}",
    };
    const expected_default = [_]bool{ true, true, true, true, true, true, false, false };
    const expected_linked = [_]bool{ false, true, true, false, false, true, false, false };
    for (configs, expected_default, expected_linked, 0..) |raw, remote, linked, i| {
        const config = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
        const producer = privacy.Producer{ .type = if (i == 3 or i == 5 or i == 6) .generator else .extractor, .config = config };
        const routes = ProducerRouting{ .execution = .{ .default_endpoint = "https://default.example/ai/v1" } };
        try std.testing.expectEqual(remote, routes.externalPrivacy(producer));
        var with_callbacks = routes;
        with_callbacks.generator_linked = true;
        with_callbacks.extractor_linked = true;
        try std.testing.expectEqual(linked, with_callbacks.externalPrivacy(producer));
        // Missing extractor callbacks must not borrow generator availability.
        with_callbacks.extractor_linked = false;
        if (i == 0) try std.testing.expect(with_callbacks.externalPrivacy(producer));
        // Generated extraction follows generator callbacks, not native extract.
        with_callbacks.generator_linked = false;
        with_callbacks.extractor_linked = true;
        if (i == 4) try std.testing.expect(with_callbacks.externalPrivacy(producer));
    }
    const native = privacy.Producer{ .config = try std.json.parseFromSliceLeaky(std.json.Value, a, configs[0], .{}) };
    try std.testing.expect(!(ProducerRouting{ .execution = .{ .default_endpoint = " \t" } }).externalPrivacy(native));
}

test "privacy large policy single and multi document execution fits its advertised memory without inference" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(a, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(a, &client);
    defer runtime.deinit();
    const description = try scratch.alloc(u8, 128 * 1024);
    @memset(description, 'x');
    const privacy = @import("privacy/document.zig");
    const resolved = try privacy.resolve(scratch, .{ .mode = .redact_for_search_and_ai, .fields = &.{"absent"}, .category_groups = &.{}, .categories = &.{.{ .name = "email", .description = description }} }, true);
    const config = try std.json.Stringify.valueAlloc(scratch, resolved.config, .{});
    const request: asset_producer.Request = .{ .producer_type = .extractor, .config_json = config, .source_text = "{\"ordinal\":1}", .content_type = "application/json" };
    for ([_]usize{ 1, 2, 10 }) |count| {
        const requests = try scratch.alloc(asset_producer.Request, count);
        @memset(requests, request);
        const plan = try runtime.producer().invocationMemoryForRequests(a, requests);
        try plan.validate();
        var budget = inference_work.BoundedInvocationAllocator.init(a, plan.allocator_limit_bytes);
        var batch = try runtime.producer().produceBatchReported(budget.allocator(), requests);
        defer batch.deinit(budget.allocator());
        try batch.validateForRequests(requests);
        for (batch.items) |item| try std.testing.expect(item.result == .value);
        if (count == 1) {
            const output = try runtime.producer().produce(budget.allocator(), request);
            budget.allocator().free(output);
        }
    }
}

test "privacy structurally wide sources fit planning and execution budgets independently of cohort size" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(a, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.init(a, &client);
    defer runtime.deinit();
    const privacy = @import("privacy/document.zig");
    const resolved = try privacy.resolve(scratch, .{ .mode = .redact_for_search_and_ai, .fields = &.{"absent"} }, true);
    const config = try std.json.Stringify.valueAlloc(scratch, resolved.config, .{});
    for (0..3) |shape| {
        var writer: std.Io.Writer.Allocating = .init(scratch);
        try writer.writer.writeAll("{\"exact\":9007199254740993,\"wide\":");
        switch (shape) {
            0 => {
                try writer.writer.writeByte('{');
                for (0..10000) |i| {
                    if (i != 0) try writer.writer.writeByte(',');
                    try writer.writer.print("\"k{d}\":0", .{i});
                }
                try writer.writer.writeByte('}');
            },
            1 => {
                try writer.writer.writeByte('[');
                for (0..20000) |i| try writer.writer.writeAll(if (i == 0) "0" else ",0");
                try writer.writer.writeByte(']');
            },
            else => {
                for (0..128) |_| try writer.writer.writeByte('[');
                try writer.writer.writeByte('0');
                for (0..128) |_| try writer.writer.writeByte(']');
            },
        }
        try writer.writer.writeByte('}');
        for ([_]usize{ 1, 16 }) |count| {
            const requests = try scratch.alloc(asset_producer.Request, count);
            @memset(requests, .{ .producer_type = .extractor, .config_json = config, .source_text = writer.written(), .content_type = "application/json" });
            const plan = try runtime.producer().invocationMemoryForRequests(a, requests);
            try plan.validate();
            var budget = inference_work.BoundedInvocationAllocator.init(a, plan.allocator_limit_bytes);
            {
                try std.testing.expect(try runtime.producer().canProduceBatch(budget.allocator(), requests));
                try std.testing.expect(try runtime.producer().capabilitiesForRequests(budget.allocator(), requests) == null);
                var batch = try runtime.producer().produceBatchReported(budget.allocator(), requests);
                defer batch.deinit(budget.allocator());
                try batch.validateForRequests(requests);
                for (batch.items) |item| {
                    try std.testing.expect(item.result == .value);
                    try std.testing.expect(std.mem.indexOf(u8, item.result.value, "9007199254740993") != null);
                    const output = try std.json.parseFromSlice(std.json.Value, scratch, item.result.value, .{});
                    try std.testing.expectEqualStrings("inspected", output.value.object.get("_privacy").?.object.get("fields").?.array.items[0].object.get("receipt").?.object.get("state").?.string);
                }
            }
            try std.testing.expectEqual(@as(usize, 0), budget.live_bytes);
        }
    }
    const escaped = try std.json.Stringify.valueAlloc(scratch, .{ .body = "\\\"{[:,\\\"" }, .{});
    try std.testing.expectEqual(try privacy.jsonStructureBytes("{\"body\":\"short\"}"), try privacy.jsonStructureBytes(escaped));
}

test "decision provider revision discovery matches execution bytes and verifies only exact proxy routes" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = struct {
        probes: usize = 0,
        missing: bool = false,
        logprobs: bool = true,
        fn generate(_: *anyopaque, _: Allocator, _: []const u8, _: ?RequestContext) ![]u8 {
            return error.UnexpectedInferenceDuringDiscovery;
        }
        fn capabilities(ptr: *anyopaque, _: Allocator, model: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.probes += 1;
            try std.testing.expectEqualStrings("native", model);
            try std.testing.expectEqual(inference_work.Task.generate, task);
            return .{ .model_revision = if (self.missing) null else @splat(0xaa), .task = .generate, .input_modalities = .{ .text = true }, .input_granularity = .item, .output = .generated_text, .generation_grammar_v1 = true, .generation_token_logprobs_v1 = self.logprobs };
        }
    };
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var fixture = Fixture{};
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &fixture, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .generate_json = Fixture.generate, .decide_json = Fixture.generate, .model_capabilities = Fixture.capabilities } });
    defer runtime.deinit();
    const resolve = @import("functions/resolver_adjudication.zig").modelRevision;
    const generated =
        \\{"version":"v1","decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"native"}},"questions":[{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]}]}
    ;
    const expected: [32]u8 = @splat(0xaa);
    try std.testing.expectEqualSlices(u8, &expected, &(try resolve(scratch, runtime.producer(), .{ .io = std.testing.io }, generated, 10000)).?);
    // Revision discovery must also work for verdict-only native generators.
    fixture.logprobs = false;
    const proxy =
        \\{"version":"v1","decider":{"model":"native"},"questions":[{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]}]}
    ;
    const probe = try std.json.Stringify.valueAlloc(scratch, .{ .decision_revision_probe = .{ .version = 1, .specification = proxy, .model = "native" } }, .{});
    try std.testing.expectEqualSlices(u8, &expected, &(try resolve(scratch, runtime.producer(), .{ .io = std.testing.io }, probe, 10000)).?);
    try std.testing.expectEqual(@as(usize, 2), fixture.probes);
    fixture.missing = true;
    try std.testing.expectError(error.CapabilityDiscoveryUnavailable, resolve(scratch, runtime.producer(), .{ .io = std.testing.io }, probe, 10000));
    fixture.missing = false;
    // A previously resolved leaf is not proof of an opaque alias's current
    // execution identity. Do not query the old leaf and silently reuse it.
    const alias = try std.mem.replaceOwned(u8, scratch, proxy, "\"model\":\"native\"", "\"model\":\"deciders/alias\"");
    const alias_probe = try std.json.Stringify.valueAlloc(scratch, .{ .decision_revision_probe = .{ .version = 1, .specification = alias, .model = "native" } }, .{});
    const probes = fixture.probes;
    try std.testing.expectError(error.CapabilityDiscoveryUnavailable, resolve(scratch, runtime.producer(), .{ .io = std.testing.io }, alias_probe, 10000));
    try std.testing.expectEqual(probes, fixture.probes);
    // Generator availability must not change the route used to verify a
    // Decisions response. Without decide_json, this route is HTTP, not linked.
    var remote_only = Runtime.initWithOptions(a, &client, .{ .inference_api_url = "invalid-default-endpoint", .antfly_provider = .{ .ptr = &fixture, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .generate_json = Fixture.generate, .model_capabilities = Fixture.capabilities } });
    defer remote_only.deinit();
    try std.testing.expectError(error.CapabilityDiscoveryUnavailable, resolve(scratch, remote_only.producer(), .{ .io = std.testing.io }, probe, 10000));
    try std.testing.expectEqual(probes, fixture.probes);
}

test "index document checkpoint producer execution identity rejects missing fencing and mixed revisions across retries" {
    var identity: ModelExecutionIdentity = .{};
    try std.testing.expect(identity.result() == null);
    try identity.record(@splat(1));
    try std.testing.expectEqual(@as(?[32]u8, @splat(1)), identity.result());
    try identity.record(@splat(2));
    try identity.record(@splat(1));
    try std.testing.expect(identity.result() == null);
    identity = .{};
    try identity.record(@splat(1));
    try identity.record(null);
    try std.testing.expect(identity.result() == null);
    identity = .{ .expected = @splat(1) };
    try std.testing.expectError(error.ModelExecutionIdentityUnavailable, identity.record(null));
    try std.testing.expectError(error.ModelExecutionRevisionChanged, identity.record(@splat(2)));
    try identity.record(@splat(1));
    var runtime: Runtime = undefined;
    runtime.model_execution_identity = &identity;
    var lease: remote_capabilities.CapabilityLease = .{
        .capabilities = .{ .model_revision = @splat(1), .model_revision_pinning = true, .task = .read, .input_modalities = .{ .image = true }, .input_granularity = .page, .output = .read_result },
    };
    // A catalog support bit without the actual enforced lease is insufficient.
    const plan = Runtime.readerPlanningCapabilities(lease).?;
    try std.testing.expect(plan.model_revision == null and plan.input_modalities.image);
    try std.testing.expectEqual(identity.expected, plan.observed_model_revision);
    // A provider can already have downgraded the revision to an observation.
    // Normalize once or twice without losing the evidence at either boundary.
    const observed_lease = remote_capabilities.CapabilityLease{ .capabilities = plan };
    try std.testing.expectEqual(plan, Runtime.readerPlanningCapabilities(observed_lease).?);
    var alias: ModelExecutionIdentity = .{};
    var batch = asset_producer.ProducedBatch{ .items = &.{}, .execution = inference_work.ExecutionReport.serial(1) };
    const requests = [_]asset_producer.Request{.{ .producer_type = .reader, .config_json = "{}", .source_text = "", .content_type = "image/png" }};
    try std.testing.expect(!batch.matchesExecution(plan));
    runtime.model_execution_identity = &alias;
    try runtime.recordLeaseExecution(observed_lease);
    runtime.model_execution_identity = &identity;
    alias.finish(&batch, &requests);
    try std.testing.expect(batch.matchesExecution(plan) and batch.executed_model_revision == null);
    try alias.recordSelector(@splat(2));
    alias.finish(&batch, &requests);
    try std.testing.expect(!batch.matchesExecution(plan));
    try std.testing.expectError(error.ModelExecutionIdentityUnavailable, runtime.recordLeaseExecution(lease));
    lease.routing_token = try remote_capabilities.RoutingToken.init("route");
    try std.testing.expect(Runtime.readerPlanningCapabilities(lease).?.model_revision == null);
    lease.descriptor_revision = try remote_capabilities.CapabilityRevision.init("1111111111111111111111111111111111111111111111111111111111111111");
    try std.testing.expectEqual(identity.expected, Runtime.readerPlanningCapabilities(lease).?.model_revision);
    try runtime.recordLeaseExecution(lease);
    lease.capabilities.?.model_revision = @splat(2);
    try std.testing.expectError(error.ModelExecutionRevisionChanged, runtime.recordLeaseExecution(lease));
    try std.testing.expect(!immutableAntflyModel("alias"));
    try std.testing.expect(!immutableAntflyModel("model@main"));
    try std.testing.expect(!immutableAntflyModel("model@1111111111111111111111111111111111111111"));
    try std.testing.expect(!immutableAntflyModel("/tmp/model@1111111111111111111111111111111111111111"));
    try std.testing.expect(!immutableAntflyModel("../model@1111111111111111111111111111111111111111"));
    try std.testing.expect(immutableAntflyModel("owner/model@1111111111111111111111111111111111111111"));
}

test "asset producer runtime transcriber credentials resolve references and retain endpoint authority" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fs.path.join(alloc, &.{ root, "speech-secrets.json" });
    defer alloc.free(path);
    var secrets = try common_secrets.FileStore.initWithIo(alloc, io, path);
    defer secrets.deinit();
    var stored = try secrets.put(alloc, "speech.test", "first-token");
    stored.deinit(alloc);
    var client = httpx.Client.initWithConfig(alloc, io, .{});
    defer client.deinit();
    var runtime = Runtime.initWithOptions(alloc, &client, .{ .secret_store = &secrets, .inference_api_url = "https://shared.example/ai/v1", .inference_api_key = "${secret:speech.test}" });
    defer runtime.deinit();
    for ([_]transcribing.Provider{ .antfly, .openai, .cloudflare }) |provider| {
        const raw = transcribing.Config{ .provider = provider, .model = "whisper", .api_key = "${secret:speech.test}", .api_url = "https://shared.example/ai/v1", .base_url = "https://third.example/v1" };
        var resolved = try runtime.resolveTranscriberConfig(alloc, raw);
        defer resolved.deinit(alloc);
        try std.testing.expectEqualStrings("first-token", resolved.config.api_key.?);
        try std.testing.expectEqualStrings("${secret:speech.test}", raw.api_key.?);
    }
    var default = try runtime.resolveTranscriberConfig(alloc, .{ .provider = .antfly, .model = "whisper" });
    defer default.deinit(alloc);
    try std.testing.expectEqualStrings("first-token", default.config.api_key.?);
    var other = try runtime.resolveTranscriberConfig(alloc, .{ .provider = .antfly, .model = "whisper", .api_url = "https://third.example/ai/v1" });
    defer other.deinit(alloc);
    try std.testing.expect(other.config.api_key == null);
    stored = try secrets.put(alloc, "speech.test", "rotated-token");
    stored.deinit(alloc);
    var rotated = try runtime.resolveTranscriberConfig(alloc, .{ .provider = .antfly, .model = "whisper", .bearer_token = "${secret:speech.test}" });
    defer rotated.deinit(alloc);
    try std.testing.expectEqualStrings("rotated-token", rotated.config.api_key.?);
    try std.testing.expect(rotated.config.bearer_token == null);
}

test "transcriber negotiated source transport fits the planned allocator independently of response size" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    for ([_]bool{ false, true }) |framed| {
        const descriptor = try std.json.Stringify.valueAlloc(a, .{
            .inputs = [_][]const u8{"audio"},
            .inference_capabilities = .{
                .version = 4,
                .task = "transcribe",
                .input_modalities = [_][]const u8{"audio"},
                .accepted_mime_types = [_][]const u8{"audio/wav"},
                .input_granularity = "item",
                .output = "transcription",
                .result_cardinality = "one_per_request",
                .prompt_policy = "explicit",
                .borrowed_attachments = false,
                .framed_attachments = framed,
                .task_limits = .{ .max_text_bytes_per_item = null, .max_input_tokens_per_item = null, .max_output_tokens_per_item = null, .max_candidates_per_request = null, .max_schema_bytes = null },
                .batch = .{ .mode = "serial_compatibility", .preferred_items = 1, .max_items = 1, .max_encoded_media_bytes = 1048576, .max_decoded_pixels = 0, .max_media_parts_per_item = 1, .per_item_failures = false },
            },
        }, .{});
        defer a.free(descriptor);
        const catalog = try std.fmt.allocPrint(a, "{{\"transcribers\":{{\"speech\":{s}}}}}", .{descriptor});
        defer a.free(catalog);
        const Check = struct {
            fn request(r: httpx.testing_mod.RequestInfo) !void {
                if (r.header("Content-Type")) |mime| if (std.mem.eql(u8, mime, httpx.attachment_envelope.content_type)) {
                    var envelope = try httpx.attachment_envelope.parseAlloc(std.testing.allocator, r.body, .{});
                    defer envelope.deinit();
                    try std.testing.expectEqual(@as(usize, 65536), envelope.attachments[0].data.len);
                    try std.testing.expectEqualStrings("audio/wav", envelope.attachments[0].mime_type);
                    return;
                };
                if (r.header("Content-Type")) |mime| if (std.mem.startsWith(u8, mime, "multipart/form-data")) {
                    try std.testing.expect(r.body.len > 65536);
                    try std.testing.expect(std.mem.indexOf(u8, r.body, "name=\"file\"") != null);
                    return;
                };
                var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, r.body, .{});
                defer parsed.deinit();
                try std.testing.expectEqual(@as(usize, 87384), (parsed.value.object.get("audio") orelse parsed.value.object.get("content").?).string.len);
                if (parsed.value.object.get("config")) |config| {
                    try std.testing.expect(config.object.get("autoDecodingConfig") != null);
                    try std.testing.expect(config.object.get("explicitDecodingConfig") == null);
                }
            }
        };
        var server = try httpx.TestServer.start(a, io, &.{
            .{ .method = .GET, .path = "/ai/v1/models", .respond = .{ .body = catalog } },
            .{ .method = .POST, .path = "/cf", .assert_request = Check.request, .respond = .{ .body = "{\"success\":true,\"result\":{\"text\":\"hello\"}}" } },
            .{ .method = .POST, .path = "/projects/fixture/locations/global/recognizers/_:recognize", .assert_request = Check.request, .respond = .{ .body = "{\"results\":[{\"alternatives\":[{\"transcript\":\"hello\"}]}]}" } },
            .{ .method = .POST, .path = "/audio/transcriptions", .assert_request = Check.request, .respond = .{ .body = "{\"text\":\"hello\",\"segments\":[]}" } },
            .{ .method = .POST, .path = "/ai/v1/read", .assert_request = Check.request, .respond = .{ .body = "{\"object\":\"list\",\"model\":\"speech\",\"usage\":null,\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"hello\",\"status\":\"complete\",\"audio\":{\"duration_ms\":1}}]}" } },
        });
        defer server.deinit();
        server.max_request_bytes = 128 * 1024;
        var serving = std.Io.Group.init;
        var server_error: ?anyerror = null;
        const Serve = struct {
            fn run(s: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
                while (true) s.handleOne() catch |err| {
                    if (err != error.Canceled) failure.* = err;
                    return;
                };
            }
        };
        try serving.concurrent(io, Serve.run, .{ &server, &server_error });
        defer serving.cancel(io);
        var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
        defer client.deinit();
        var runtime = Runtime.initWithOptions(a, &client, .{ .max_provider_response_bytes = 4096, .provider_response_envelope_bytes = 64, .result_limits = .{ .transcriber_bytes_per_item = 256 } });
        defer runtime.deinit();
        const config = try std.fmt.allocPrint(a, "{{\"provider\":\"antfly\",\"model\":\"speech\",\"api_url\":\"{s}/ai/v1\"}}", .{server.baseUrl()});
        defer a.free(config);
        const recording = try a.alloc(u8, 65536);
        defer a.free(recording);
        @memset(recording, 0);
        const request = asset_producer.Request{ .producer_type = .transcriber, .config_json = config, .source_text = "gs://private/must-not-fetch.wav", .content_type = "text/plain", .inline_media_trusted = true, .media = &.{.{ .bytes = recording, .mime_type = "audio/wav" }} };
        const plan = try runtime.producer().invocationMemoryForRequests(a, &.{request});
        try std.testing.expectEqual(if (framed) inference_work.AttachmentTransport.segmented_framed_binary else .base64_payload, plan.attachment_transport);
        try std.testing.expect(plan.allocator_limit_bytes < recording.len);
        const transport = try plan.attachment_transport.peakResidentSize(recording.len, "audio/wav".len);
        var budget = inference_work.BoundedInvocationAllocator.init(a, plan.allocator_limit_bytes + transport - recording.len);
        const output = try runtime.transcribe(budget.allocator(), request);
        defer budget.allocator().free(output);
        try std.testing.expectEqualStrings("hello", output);
        const openai_config = try std.fmt.allocPrint(a, "{{\"provider\":\"openai\",\"model\":\"whisper-1\",\"base_url\":\"{s}\",\"api_key\":\"fixture\"}}", .{server.baseUrl()});
        defer a.free(openai_config);
        var openai_request = request;
        openai_request.config_json = openai_config;
        const openai_plan = try runtime.producer().invocationMemoryForRequests(a, &.{openai_request});
        try std.testing.expectEqual(inference_work.AttachmentTransport.segmented_framed_binary, openai_plan.attachment_transport);
        try std.testing.expect(openai_plan.allocator_limit_bytes < recording.len);
        var openai_budget = inference_work.BoundedInvocationAllocator.init(a, openai_plan.allocator_limit_bytes);
        const openai_transcript = try runtime.transcribe(openai_budget.allocator(), openai_request);
        try std.testing.expectEqualStrings("hello", openai_transcript);
        openai_budget.allocator().free(openai_transcript);
        try std.testing.expect(!openai_budget.limit_exceeded);
        try std.testing.expectEqual(@as(usize, 0), openai_budget.live_bytes);
        inline for ([_][]const u8{
            "{{\"provider\":\"cloudflare\",\"account_id\":\"fixture\",\"model\":\"@cf/openai/whisper-large-v3-turbo\",\"base_url\":\"{s}/cf\",\"api_key\":\"fixture\"}}",
            "{{\"provider\":\"vertex\",\"project_id\":\"fixture\",\"location\":\"global\",\"model\":\"long\",\"base_url\":\"{s}\",\"api_key\":\"fixture\"}}",
        }) |template| {
            const json_config = try std.fmt.allocPrint(a, template, .{server.baseUrl()});
            defer a.free(json_config);
            var json_request = request;
            json_request.config_json = json_config;
            const json_plan = try runtime.producer().invocationMemoryForRequests(a, &.{json_request});
            try std.testing.expectEqual(inference_work.AttachmentTransport.base64_payload, json_plan.attachment_transport);
            const json_peak = try json_plan.attachment_transport.peakResidentSize(recording.len, "audio/wav".len);
            var json_budget = inference_work.BoundedInvocationAllocator.init(a, json_plan.allocator_limit_bytes + json_peak - recording.len);
            const json_transcript = try runtime.transcribe(json_budget.allocator(), json_request);
            try std.testing.expectEqualStrings("hello", json_transcript);
            json_budget.allocator().free(json_transcript);
            try std.testing.expect(!json_budget.limit_exceeded);
            try std.testing.expectEqual(@as(usize, 0), json_budget.live_bytes);
        }

        // The source URL plan must also fund the real downloader, not just
        // the later provider request. Loopback access is enabled only in this
        // test's explicit downloader policy, never in production STT policy.
        const gzip_recording = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xed\xc1\x01\x01\x00\x00\x00\x80\x90\xfe\xaf\xee\x08\x0a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6a\xeb\x8e\x97\xd7\x00\x00\x01\x00";
        const deflate_recording = "\x78\x9c\xed\xc1\x01\x01\x00\x00\x00\x80\x90\xfe\xaf\xee\x08\x0a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6a\x00\x0f\x00\x01";
        const chunked_recording = try std.fmt.allocPrint(a, "{x}\r\n{s}\r\n0\r\n\r\n", .{ recording.len, recording });
        defer a.free(chunked_recording);
        var originals = try httpx.TestServer.start(a, io, &.{
            .{ .path = "/plain.wav", .respond = .{ .body = recording, .content_type = "audio/wav" } },
            .{ .path = "/chunked.wav", .respond = .{ .body = chunked_recording, .chunked = true, .content_type = "audio/wav" } },
            .{ .path = "/gzip.wav", .respond = .{ .body = gzip_recording, .content_type = "audio/wav", .headers = &.{.{ .name = "Content-Encoding", .value = "gzip" }} } },
            .{ .path = "/deflate.wav", .respond = .{ .body = deflate_recording, .content_type = "audio/wav", .headers = &.{.{ .name = "Content-Encoding", .value = "deflate" }} } },
        });
        defer originals.deinit();
        var downloading = std.Io.Group.init;
        var download_error: ?anyerror = null;
        try downloading.concurrent(io, Serve.run, .{ &originals, &download_error });
        defer downloading.cancel(io);
        const direct_config = try std.fmt.allocPrint(a, "{{\"provider\":\"antfly\",\"model\":\"speech\",\"max_download_bytes\":65536,\"api_url\":\"{s}/ai/v1\"}}", .{server.baseUrl()});
        defer a.free(direct_config);
        var direct = request;
        direct.config_json = direct_config;
        direct.source_text = "https://audio.example/recording.wav";
        direct.media = &.{};
        const direct_plan = try runtime.producer().invocationMemoryForRequests(a, &.{direct});
        const download_peak = try transcribing.audioDownloadMemoryPeakBytes(recording.len);
        const encoded_peak = try direct_plan.attachment_transport.peakResidentSize(recording.len, 0);
        // Opaque URL and borrowed-source planning share the same small control
        // overhead; a phase max must not silently become a sum of both peaks.
        try std.testing.expect(direct_plan.allocator_limit_bytes >= @max(download_peak, encoded_peak));
        try std.testing.expect(direct_plan.allocator_limit_bytes < download_peak + encoded_peak);
        for ([_][]const u8{ "/plain.wav", "/chunked.wav", "/gzip.wav", "/deflate.wav" }) |path| {
            const source = try std.fmt.allocPrint(a, "{s}{s}", .{ originals.baseUrl(), path });
            defer a.free(source);
            var direct_budget = inference_work.BoundedInvocationAllocator.init(a, direct_plan.allocator_limit_bytes);
            {
                const scraping = @import("antfly_scraping");
                var downloaded = try scraping.downloadContentAllocWithContext(direct_budget.allocator(), .{ .io = io }, source, &.{ .block_private_ips = false, .max_download_size_bytes = recording.len }, null);
                defer downloaded.deinit(direct_budget.allocator());
                try std.testing.expectEqualSlices(u8, recording, downloaded.data);
                var acquired = direct;
                acquired.media = &.{.{ .bytes = downloaded.data, .mime_type = downloaded.content_type }};
                const transcript = try runtime.transcribe(direct_budget.allocator(), acquired);
                defer direct_budget.allocator().free(transcript);
                try std.testing.expectEqualStrings("hello", transcript);
            }
            try std.testing.expect(!direct_budget.limit_exceeded);
            try std.testing.expectEqual(@as(usize, 0), direct_budget.live_bytes);
        }
        downloading.cancel(io);
        if (download_error) |err| return err;
        serving.cancel(io);
        if (server_error) |err| return err;
    }
}

test "transcriber native Vertex OAuth shares transport outside invocation memory" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var upstream = try httpx.TestServer.start(a, io, &.{
        .{ .method = .POST, .path = "/token", .respond = .{ .body = "{\"access_token\":\"fixture-token\",\"expires_in\":3600}" } },
        .{ .method = .POST, .path = "/projects/fixture/locations/global/recognizers/_:recognize", .respond = .{ .body = "{\"results\":[{\"alternatives\":[{\"transcript\":\"hello\"}]}]}" } },
    });
    defer upstream.deinit();
    upstream.max_request_bytes = 128 * 1024;
    const Serve = struct {
        fn run(server: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
            for (0..3) |_| server.handleOne() catch |err| {
                failure.* = err;
                return;
            };
        }
        fn tlsHello(server: *std.Io.net.Server, io_arg: std.Io, received: *bool) std.Io.Cancelable!void {
            var stream = server.accept(io_arg) catch return;
            defer stream.close(io_arg);
            var buffer: [16]u8 = undefined;
            var reader = stream.reader(io_arg, &buffer);
            const first = reader.interface.takeByte() catch return;
            received.* = first == 0x16; // TLS handshake record, not HTTP.
        }
    };
    var serving: std.Io.Group = .init;
    defer serving.cancel(io);
    var failure: ?anyerror = null;
    try serving.concurrent(io, Serve.run, .{ &upstream, &failure });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const credentials = try std.fmt.allocPrint(a, "{{\"type\":\"authorized_user\",\"client_id\":\"fixture\",\"client_secret\":\"fixture\",\"refresh_token\":\"fixture\",\"token_uri\":\"{s}/token\"}}", .{upstream.baseUrl()});
    defer a.free(credentials);
    try tmp.dir.writeFile(io, .{ .sub_path = "credentials.json", .data = credentials });
    const path = try tmp.dir.realPathFileAlloc(io, "credentials.json", a);
    defer a.free(path);
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .max_provider_response_bytes = 4096, .provider_response_envelope_bytes = 64, .result_limits = .{ .transcriber_bytes_per_item = 256 } });
    defer runtime.deinit();
    const config = try std.json.Stringify.valueAlloc(a, .{ .provider = "vertex", .project_id = "fixture", .base_url = upstream.baseUrl(), .credentials_path = path }, .{});
    defer a.free(config);
    const recording = try a.alloc(u8, 65536);
    defer a.free(recording);
    @memset(recording, 0);
    var request = asset_producer.Request{ .producer_type = .transcriber, .config_json = config, .source_text = "antfly:resolved-audio", .inline_media_trusted = true, .media = &.{.{ .bytes = recording, .mime_type = "audio/wav" }} };
    const plan = try runtime.producer().invocationMemoryForRequests(a, &.{request});
    const peak = try plan.attachment_transport.peakResidentSize(recording.len, "audio/wav".len);
    for (0..2) |_| {
        var budget = inference_work.BoundedInvocationAllocator.init(a, plan.allocator_limit_bytes + peak - recording.len);
        const output = try Runtime.produceWithContext(&runtime, budget.allocator(), request, .{ .io = io, .deadline_ns = platform.time.monotonicNs() + 5 * std.time.ns_per_s });
        try std.testing.expectEqualStrings("hello", output);
        budget.allocator().free(output);
        try std.testing.expect(!budget.limit_exceeded);
        try std.testing.expectEqual(@as(usize, 0), budget.live_bytes);
    }
    try serving.await(io);
    if (failure) |err| return err;
    try std.testing.expectEqual(@as(usize, 1), upstream.routeHitCount(0));
    try std.testing.expectEqual(@as(usize, 1), runtime.google_credentials.sources.count());

    // TLS token exchange must reach ClientHello under the same small caller
    // budget. The fixture intentionally closes without a server certificate;
    // connection failure is expected, invocation OOM is not.
    var listener = try (try std.Io.net.IpAddress.parse("127.0.0.1", 0)).listen(io, .{});
    defer listener.deinit(io);
    const tls_credentials = try std.fmt.allocPrint(a, "{{\"type\":\"authorized_user\",\"client_id\":\"fixture\",\"client_secret\":\"fixture\",\"refresh_token\":\"fixture\",\"token_uri\":\"https://{f}/token\"}}", .{listener.socket.address});
    defer a.free(tls_credentials);
    try tmp.dir.writeFile(io, .{ .sub_path = "tls.json", .data = tls_credentials });
    const tls_path = try tmp.dir.realPathFileAlloc(io, "tls.json", a);
    defer a.free(tls_path);
    const tls_config = try std.json.Stringify.valueAlloc(a, .{ .provider = "vertex", .project_id = "fixture", .base_url = upstream.baseUrl(), .credentials_path = tls_path }, .{});
    defer a.free(tls_config);
    request.config_json = tls_config;
    var received = false;
    try serving.concurrent(io, Serve.tlsHello, .{ &listener, io, &received });
    var budget = inference_work.BoundedInvocationAllocator.init(a, plan.allocator_limit_bytes + peak - recording.len);
    if (Runtime.produceWithContext(&runtime, budget.allocator(), request, .{ .io = io, .deadline_ns = platform.time.monotonicNs() + 5 * std.time.ns_per_s })) |output| {
        budget.allocator().free(output);
        return error.UnexpectedTlsSuccess;
    } else |err| try std.testing.expect(err != error.OutOfMemory);
    try serving.await(io);
    try std.testing.expect(received);
    try std.testing.expect(!budget.limit_exceeded);
    try std.testing.expectEqual(@as(usize, 0), budget.live_bytes);
}

test "index document checkpoint producer refuses incomplete image transcripts before transfer" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "text/plain", "application/json" }) |content_type| {
        for ([_][]const u8{ "", "  ", "<table><tr><td>A<td>B<tr><td>B</table>" }) |text| {
            var items = [_]readers.Result{.{ .text = text }};
            try std.testing.expectError(error.DocumentUnresolved, encodeImageResults(a, .read, content_type, &items));
            try std.testing.expectEqualStrings(text, items[0].text);
        }
    }
}

test "asset producer runtime isolates incomplete visual descriptions in an unordered batch" {
    const a = std.testing.allocator;
    const requests = [_]asset_producer.Request{
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "one", .item_id = "page-1", .require_complete_generation = true },
        .{ .producer_type = .generator, .config_json = "{}", .source_text = "two", .item_id = "page-2", .require_complete_generation = true },
    };
    const payload =
        \\{"data":[
        \\{"index":1,"response":{"choices":[{"finish_reason":"length","message":{"content":"partial"}}]}},
        \\{"index":0,"response":{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}}]}
    ;
    const parsed = try parseAntflyGenerateBatchResponseAlloc(a, payload, &requests);
    var batch = asset_producer.ProducedBatch{ .items = parsed.items, .execution = parsed.execution };
    defer batch.deinit(a);
    try batch.validateForRequests(&requests);
    try std.testing.expectEqualStrings("ok", batch.items[0].result.value);
    try std.testing.expectEqual(error.InferenceOutputIncomplete, batch.items[1].result.item_error.cause);
    try std.testing.expect(!batch.items[1].result.item_error.retryable);
}

test "asset producer runtime plans visual descriptions for the completion-aware local route" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn generate(_: *anyopaque, _: Allocator, _: []const u8, _: ?RequestContext) ![]u8 {
            unreachable;
        }
    };
    var context: u8 = 0;
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var runtime = Runtime.initWithOptions(a, &client, .{ .antfly_provider = .{ .ptr = &context, .owns_invocation_admission = true, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .generate_json = Fixture.generate } });
    defer runtime.deinit();
    const req = asset_producer.Request{ .producer_type = .generator, .config_json = "{\"provider\":\"antfly\",\"model\":\"local\"}", .source_text = "", .require_complete_generation = true, .inline_media_trusted = true, .media = &.{.{ .bytes = "x", .mime_type = "image/png" }} };
    const plan = try runtime.producer().invocationMemoryForRequests(a, &.{req});
    try std.testing.expectEqual(inference_work.AttachmentTransport.data_uri, plan.attachment_transport);
    runtime.antfly_provider.?.generate_json = null;
    try std.testing.expectError(error.UnsupportedInferenceFeature, runtime.producer().invocationMemoryForRequests(a, &.{req}));
}
