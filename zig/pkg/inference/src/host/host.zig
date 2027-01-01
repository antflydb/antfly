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

//! Embedded inference lifecycle and provider adapters. This module is compiled
//! once in the inference archive and used directly only by non-linked tests.

const std = @import("std");
const httpx = @import("httpx");
const readers = @import("antfly_readers");
const transcribing = @import("antfly_transcribing");
const extracting = @import("antfly_extracting");
const scraping = @import("antfly_scraping");
const template_content = @import("antfly_template_content");
const sparse_embedding = @import("antfly_sparse_embedding");
const inference_types = @import("antfly_inference_types");
const inference_work = @import("antfly_inference_work");
const request_types = @import("antfly_inference_request_types");
const execution_context = @import("antfly_inference_execution_control");
const runtime_paths = @import("antfly_inference_runtime_paths");
const inference = @import("inference_server");
const inference_bridge = @import("antfly_inference_bridge");
const http_abi = @import("antfly_runtime_abi").http_abi;
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const runtime_http_bridge = @import("antfly_runtime_abi").http_bridge;
const inference_api = @import("inference_api");
const inference_chunker = @import("inference_chunker");
const chunking_types = @import("antfly_chunking");
pub const worker_module = @import("worker.zig");
const worker_runtime = worker_module;

pub const LinkedInferenceState = struct {
    alloc: std.mem.Allocator,
    executor: @import("antfly_runtime_abi").io_abi.Receiver,
    /// Host-owned interface protected by standalone's inference-lane lease.
    io: std.Io,
    node: inference.server.Node,
    worker: ?*worker_runtime.Client = null,
    warm_models: ResolvedWarmModels,
    content_security: ?std.json.Parsed(scraping.ContentSecurityConfig),
    content_security_source: inference_bridge.ContentSecuritySource = .{},
    s3_credentials: ?std.json.Parsed(scraping.S3CredentialsConfig),
    runtime_config: std.json.Parsed(InferenceRuntimeConfig),
    owned_models_dir: ?[]u8,
    owned_ml_dir: ?[]u8,
    resource_budget_context: ?*LinkedResourceBudgetContext = null,
    routes: std.ArrayListUnmanaged(*RouteState) = .empty,
    route_manifest: std.ArrayListUnmanaged(inference_bridge.RouteManifestEntry) = .empty,
    route_validator: httpx.Router,
    route_manifest_mutex: std.atomic.Mutex = .unlocked,
    route_manifest_ready: bool = false,
    /// Model-free invocation seam used by ABI conformance tests. Production
    /// states leave this null and dispatch directly to `node`.
    read_encoded_images_override: ?ReadEncodedImagesHandler = null,
    read_raster_images_override: ?ReadRasterImagesHandler = null,
    /// Observe the fully decoded request at its dispatch site. This field and
    /// all probes disappear from production builds.
    chunk_request_probe: if (@import("builtin").is_test) ?ChunkRequestProbe else void = if (@import("builtin").is_test) null else {},
};

const ChunkRequestProbe = struct {
    const Dispatch = enum { input, page, replay };
    context: *anyopaque,
    inspect: *const fn (*anyopaque, inference.server.chunk_response.Request, Dispatch, ?chunking_types.Replay) anyerror!void,
};

/// Stable, ref-counted copy of the standalone resource-owner capability. The
/// inference Node and any tokenizer resource domain may outlive the configure
/// call and LinkedInferenceState fields, but never this context.
const LinkedResourceBudgetContext = struct {
    alloc: std.mem.Allocator,
    budget: inference_bridge.ResourceBudget,
    references: std.atomic.Value(usize) = .init(1),

    fn create(
        alloc: std.mem.Allocator,
        budget: inference_bridge.ResourceBudget,
    ) !*@This() {
        if (budget.retain_context(budget.context) == 0)
            return error.ResourceOwnerShuttingDown;
        errdefer budget.release_context(budget.context);
        const self = try alloc.create(@This());
        self.* = .{ .alloc = alloc, .budget = budget };
        return self;
    }

    fn retain(self: *@This()) bool {
        var current = self.references.load(.acquire);
        while (current != 0 and current != std.math.maxInt(usize)) {
            if (self.references.cmpxchgWeak(
                current,
                current + 1,
                .acq_rel,
                .acquire,
            )) |observed| {
                current = observed;
            } else return true;
        }
        return false;
    }

    fn release(self: *@This()) void {
        const previous = self.references.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous == 1) {
            self.budget.release_context(self.budget.context);
            self.alloc.destroy(self);
        }
    }
};

const InferenceRuntimeConfig = struct {
    audio_readers: []const @import("antfly_transcribing").NamedConfig = &.{},
    embedded_enabled: bool = true,
    /// Environment forwarded only when a server host launches its worker.
    worker_executable: ?[]const u8 = null,
    worker_environment: []const worker_runtime.EnvironmentEntry = &.{},
    resources: inference.platform.resource_policy.Resources = .{},
    generation_batching: inference.platform.inference_settings.GenerationBatching = .{},
    cooperative_execution: inference.platform.inference_settings.CooperativeExecution = .{},
    kernel_jit: inference.graph.kernel_jit.Config = .{},
    prompt_cache: inference.server.PromptCacheConfig = .{},
};

const RouteState = struct {
    owner: *LinkedInferenceState,
    handler: httpx.Handler,
    path: []const u8 = "",
};

const HttpResponseState = struct {
    alloc: std.mem.Allocator,
    response: httpx.Response,
    header_views: []http_abi.HeaderView,
};

const ProviderResponseState = struct {
    alloc: std.mem.Allocator,
    json: ?[]u8 = null,
    vectors: ?[][]f32 = null,
    rows: ?[]inference_bridge.NumericRow = null,
};

pub const ReadEncodedImagesHandler = struct {
    ptr: *anyopaque,
    read_fn: *const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
    ) anyerror![]readers.Result,

    pub fn read(
        self: @This(),
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
    ) ![]readers.Result {
        return try self.read_fn(self.ptr, alloc, model, request);
    }
};

pub const ReadRasterImagesHandler = struct {
    ptr: *anyopaque,
    read_fn: *const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.RasterRequest,
    ) anyerror!readers.BatchResult,

    pub fn read(
        self: @This(),
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.RasterRequest,
    ) !readers.BatchResult {
        return try self.read_fn(self.ptr, alloc, model, request);
    }
};

test "standalone linked inference ABI validates the supported function-table prefix" {
    try std.testing.expect(inference_bridge.validContext(
        inference_bridge.RouteManifestContext,
        inference_bridge.abi_version,
        @sizeOf(inference_bridge.RouteManifestContext),
    ));
    try std.testing.expect(!inference_bridge.validContext(
        inference_bridge.RouteManifestContext,
        inference_bridge.abi_version - 1,
        @sizeOf(inference_bridge.RouteManifestContext),
    ));

    var table: inference_bridge.FunctionTable = undefined;
    table.abi_version = inference_bridge.abi_version;
    table.struct_size = @sizeOf(inference_bridge.FunctionTable);
    table.capabilities = inference_bridge.Capability.provider;
    try std.testing.expect(inference_bridge.validFunctionTable(&table, inference_bridge.Capability.provider));
    try std.testing.expect(!inference_bridge.validFunctionTable(&table, inference_bridge.Capability.route_manifest));
    table.struct_size = inference_bridge.requiredFunctionTableSize(inference_bridge.Capability.provider).? - 1;
    try std.testing.expect(!inference_bridge.validFunctionTable(&table, inference_bridge.Capability.provider));
    table.struct_size = inference_bridge.requiredFunctionTableSize(inference_bridge.Capability.provider).?;
    try std.testing.expect(inference_bridge.validFunctionTable(&table, inference_bridge.Capability.provider));
}

test "standalone provider ABI rejects cancellation before dispatch" {
    const Canceled = struct {
        fn requested(_: ?*const anyopaque) callconv(.c) u8 {
            return 1;
        }
    };
    var marker: u8 = 0;
    var response_handle: ?*anyopaque = null;
    var response_json: inference_bridge.String = undefined;
    const context = inference_bridge.ProviderInvokeContext{
        .abi_version = inference_bridge.abi_version,
        .handle = undefined,
        .operation = 0,
        .request_json = inference_bridge.String.init(""),
        .deadline_ns = std.math.maxInt(u64),
        .has_deadline = 1,
        .out_response_handle = &response_handle,
        .out_response_json = &response_json,
        .cancellation = .{ .context = &marker, .is_cancelled = Canceled.requested },
    };
    try std.testing.expectError(error.Canceled, linkedInferenceInvokeProvider(&context));
}

const ModelTextsRequest = struct {
    model_identity: ?[]const u8 = null,
    model_revision: ?[32]u8 = null,
    dimensions: ?u32 = null,
    model: []const u8,
    texts: []const []const u8,
    task_type: ?[]const u8 = null,
    instruction: ?[]const u8 = null,
};

const ModelPartsRequest = @import("antfly_inference_embedding_wire").Request(template_content.ContentPart);

fn validateProviderAttachmentRefs(
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) !void {
    if (ref_len != payload_len) return error.InvalidArguments;
    if (ref_len > 0 and ref_ptr == null) return error.InvalidArguments;
    const refs = if (ref_ptr) |ptr| ptr[0..ref_len] else &.{};
    for (refs, 0..) |ref, i| {
        if (ref.attachment_index >= payload_len) return error.InvalidArguments;
        for (refs[0..i]) |prior| {
            if (prior.attachment_index == ref.attachment_index) return error.InvalidArguments;
        }
    }
}

fn providerAttachmentRefForAttachment(
    refs: [*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
    attachment_index: usize,
) ?inference_bridge.ProviderAttachmentRef {
    for (refs[0..ref_len]) |ref| if (ref.attachment_index == attachment_index) return ref;
    return null;
}

fn providerAttachmentRefForItem(
    refs: [*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
    item_index: usize,
) ?inference_bridge.ProviderAttachmentRef {
    for (refs[0..ref_len]) |ref| if (ref.item_index == item_index) return ref;
    return null;
}

fn decodeProviderEmbeddingParts(
    alloc: std.mem.Allocator,
    parts: []const template_content.ContentPart,
    expected_count: usize,
    payload_ptr: ?[*]const inference_bridge.ProviderBinaryPayload,
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) ![]template_content.ContentPart {
    if (expected_count != payload_len or ref_len != payload_len) return error.InvalidArguments;
    if (payload_len > 0 and payload_ptr == null) return error.InvalidArguments;
    try validateProviderAttachmentRefs(payload_len, ref_ptr, ref_len);
    const out = try alloc.alloc(template_content.ContentPart, parts.len);
    errdefer alloc.free(out);
    var payload_index: usize = 0;
    for (parts, out, 0..) |part, *decoded, item_index| switch (part) {
        .binary => |binary| {
            if (payload_len == 0) {
                decoded.* = part;
                continue;
            }
            if (binary.data.len != 0 or payload_index >= payload_len) return error.InvalidArguments;
            const ref = providerAttachmentRefForItem(ref_ptr.?, ref_len, item_index) orelse return error.InvalidArguments;
            const payload = payload_ptr.?[ref.attachment_index];
            const attachment = inference_work.Attachment{
                .bytes = payload.bytes.slice(),
                .content_type = payload.content_type.slice(),
            };
            try attachment.validate();
            if (!mimeDeclarationsCompatible(binary.mime_type, attachment.content_type)) return error.InvalidArguments;
            decoded.* = .{ .binary = .{
                .mime_type = attachment.content_type,
                .data = attachment.bytes,
            } };
            payload_index += 1;
        },
        else => decoded.* = part,
    };
    if (payload_index != payload_len) return error.InvalidArguments;
    return out;
}

test "standalone embedding ABI reconstructs borrowed binary parts" {
    const raw = [_]u8{ 1, 2, 3, 4 };
    const parts = [_]template_content.ContentPart{
        .{ .text = "caption" },
        .{ .binary = .{ .mime_type = "image/png", .data = &.{} } },
    };
    const payloads = [_]inference_bridge.ProviderBinaryPayload{.{
        .bytes = inference_bridge.String.init(&raw),
        .content_type = inference_bridge.String.init("image/png"),
    }};
    const refs = [_]inference_bridge.ProviderAttachmentRef{.{ .attachment_index = 0, .item_index = 1 }};
    const decoded = try decodeProviderEmbeddingParts(std.testing.allocator, &parts, 1, &payloads, 1, &refs, 1);
    defer std.testing.allocator.free(decoded);
    try std.testing.expectEqualStrings("caption", decoded[0].text);
    try std.testing.expectEqual(@intFromPtr(raw[0..].ptr), @intFromPtr(decoded[1].binary.data.ptr));
    try std.testing.expectEqualSlices(u8, &raw, decoded[1].binary.data);
    try std.testing.expectError(
        error.InvalidArguments,
        decodeProviderEmbeddingParts(std.testing.allocator, &parts, 2, &payloads, 1, &refs, 1),
    );
}

test "standalone attachment ABI maps several payloads to one generator item" {
    const first = [_]u8{1};
    const second = [_]u8{2};
    const payloads = [_]inference_bridge.ProviderBinaryPayload{
        .{ .bytes = inference_bridge.String.init(&first), .content_type = inference_bridge.String.init("image/png") },
        .{ .bytes = inference_bridge.String.init(&second), .content_type = inference_bridge.String.init("image/png") },
    };
    const refs = [_]inference_bridge.ProviderAttachmentRef{
        .{ .attachment_index = 1, .item_index = 0, .item_id = inference_bridge.OptionalString.init("request-7") },
        .{ .attachment_index = 0, .item_index = 0, .item_id = inference_bridge.OptionalString.init("request-7") },
    };
    const attachments = try decodeProviderAttachments(std.testing.allocator, 2, &payloads, 2, &refs, 2);
    defer std.testing.allocator.free(attachments);
    try std.testing.expectEqualSlices(u8, &first, attachments[0].bytes);
    try std.testing.expectEqualSlices(u8, &second, attachments[1].bytes);
    try std.testing.expectEqualStrings("request-7", attachments[0].identity.item_id);
    try std.testing.expectEqual(@as(usize, 0), refs[0].item_index);
}

const RerankDocumentsRequest = struct {
    model: []const u8,
    query: []const u8,
    documents: []const []const template_content.ContentPart,
    attachment_count: usize = 0,
};

/// Convert decoded linked-provider parts into the content-part JSON the
/// inference server's rerank core accepts. Binary parts become
/// `attachment:N` media references into the returned attachment list; all
/// strings and bytes stay borrowed from `documents`.
fn rerankDocumentValuesAlloc(
    arena: std.mem.Allocator,
    documents: []const []const template_content.ContentPart,
) !struct { values: []std.json.Value, attachments: []httpx.attachment_envelope.Attachment } {
    var attachments = std.ArrayListUnmanaged(httpx.attachment_envelope.Attachment).empty;
    const values = try arena.alloc(std.json.Value, documents.len);
    for (documents, values) |document, *value| {
        var parts = std.json.Array.init(arena);
        for (document) |part| {
            var object: std.json.ObjectMap = .empty;
            switch (part) {
                .text => |text| {
                    try object.put(arena, "type", .{ .string = "text" });
                    try object.put(arena, "text", .{ .string = text });
                },
                .media_url => |url| {
                    var image_url: std.json.ObjectMap = .empty;
                    try image_url.put(arena, "url", .{ .string = url });
                    try object.put(arena, "type", .{ .string = "image_url" });
                    try object.put(arena, "image_url", .{ .object = image_url });
                },
                .binary => |binary| {
                    try object.put(arena, "type", .{ .string = "media" });
                    try object.put(arena, "mime_type", .{ .string = binary.mime_type });
                    try object.put(arena, "data", .{ .string = try std.fmt.allocPrint(arena, "attachment:{d}", .{attachments.items.len}) });
                    try attachments.append(arena, .{ .mime_type = binary.mime_type, .data = binary.data });
                },
            }
            try parts.append(.{ .object = object });
        }
        value.* = .{ .array = parts };
    }
    return .{ .values = values, .attachments = attachments.items };
}

test "linked rerank documents become server content parts with attachment references" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const png = [_]u8{ 0x89, 'P', 'N', 'G' };
    const with_image = [_]template_content.ContentPart{
        .{ .text = "page one" },
        .{ .binary = .{ .mime_type = "image/png", .data = &png } },
        .{ .media_url = "https://example.invalid/page.png" },
    };
    const text_only = [_]template_content.ContentPart{.{ .text = "plain" }};
    const converted = try rerankDocumentValuesAlloc(arena_state.allocator(), &.{ &with_image, &text_only });
    try std.testing.expectEqual(@as(usize, 2), converted.values.len);
    try std.testing.expectEqual(@as(usize, 1), converted.attachments.len);
    try std.testing.expect(converted.attachments[0].data.ptr == &png);
    const first = converted.values[0].array.items;
    try std.testing.expectEqualStrings("text", first[0].object.get("type").?.string);
    try std.testing.expectEqualStrings("media", first[1].object.get("type").?.string);
    try std.testing.expectEqualStrings("attachment:0", first[1].object.get("data").?.string);
    try std.testing.expectEqualStrings("https://example.invalid/page.png", first[2].object.get("image_url").?.object.get("url").?.string);
    try std.testing.expectEqualStrings("plain", converted.values[1].array.items[0].object.get("text").?.string);
    try std.testing.expectEqual(error.InvalidArguments, rerankDocumentsStatusError(400));
    try std.testing.expectEqual(error.ModelNotFound, rerankDocumentsStatusError(404));
    try std.testing.expectEqual(error.QueueFull, rerankDocumentsStatusError(503));
}

/// Map a non-success rerank core response onto the stable provider ABI.
fn rerankDocumentsStatusError(status: u16) anyerror {
    return switch (status) {
        400, 403, 413 => error.InvalidArguments,
        404 => error.ModelNotFound,
        408, 504 => error.Timeout,
        429, 503 => error.QueueFull,
        else => error.InferenceProviderFailure,
    };
}

const RerankTextsRequest = struct {
    model: []const u8,
    query: []const u8,
    documents: []const []const u8,
};

const GenerateTextRequest = inference_types.GenerateTextRequest;
const GenerateMessagesRequest = inference_types.GenerateMessagesRequest;

const GenerateMessagesWithAttachmentsRequest = struct {
    model: []const u8,
    messages: []const inference_types.ChatMessage,
    attachment_count: usize,
};

const ModelCapabilitiesRequest = struct {
    model: []const u8,
    task: inference_work.Task,
};

const ReadImagesRequest = struct {
    expected_reader_publication: ?[32]u8 = null,
    model: []const u8,
    request: readers.Request,
};

const ReadEncodedImagesRequest = inference_bridge.ReadEncodedImagesRequest;
const ReadRasterImagesRequest = inference_bridge.ReadRasterImagesRequest;

pub const DecodedReadEncodedImagesRequest = struct {
    metadata: std.json.Parsed(ReadEncodedImagesRequest),
    images: []readers.EncodedImage,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.images);
        self.metadata.deinit();
        self.* = undefined;
    }
};

pub const DecodedReadRasterImagesRequest = struct {
    metadata: std.json.Parsed(ReadRasterImagesRequest),
    images: []readers.RasterImage,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.images);
        self.metadata.deinit();
        self.* = undefined;
    }
};

/// Decode the exact JSON-plus-borrowed-binary representation used by the
/// standalone provider ABI. The redundant image count prevents a malformed
/// context from silently changing request cardinality.
pub fn decodeReadEncodedImagesProviderRequest(
    alloc: std.mem.Allocator,
    request_json: []const u8,
    payload_ptr: ?[*]const inference_bridge.ProviderBinaryPayload,
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) !DecodedReadEncodedImagesRequest {
    var metadata = try std.json.parseFromSlice(ReadEncodedImagesRequest, alloc, request_json, .{
        .ignore_unknown_fields = true,
    });
    errdefer metadata.deinit();
    if (metadata.value.image_count != payload_len or ref_len != payload_len) return error.InvalidArguments;
    if (payload_len > 0 and payload_ptr == null) return error.InvalidArguments;
    try validateProviderAttachmentRefs(payload_len, ref_ptr, ref_len);

    const images = try alloc.alloc(readers.EncodedImage, payload_len);
    errdefer alloc.free(images);
    if (payload_ptr) |payloads| {
        for (images, 0..) |*image, i| {
            const ref = providerAttachmentRefForItem(ref_ptr.?, ref_len, i) orelse return error.InvalidArguments;
            const payload = payloads[ref.attachment_index];
            image.* = .{
                .bytes = payload.bytes.slice(),
                .mime_type = payload.content_type.slice(),
                .item_id = ref.item_id.slice() orelse "",
                .source_fingerprint = ref.source_fingerprint.slice(),
                .page_number = if (ref.has_page_number != 0) ref.page_number else null,
            };
        }
    }
    try readers.validateEncodedRequest(.{ .images = images });
    return .{ .metadata = metadata, .images = images };
}

pub fn decodeReadRasterImagesProviderRequest(
    alloc: std.mem.Allocator,
    request_json: []const u8,
    payload_ptr: ?[*]const inference_bridge.ProviderBinaryPayload,
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) !DecodedReadRasterImagesRequest {
    var metadata = try std.json.parseFromSlice(ReadRasterImagesRequest, alloc, request_json, .{
        .ignore_unknown_fields = true,
    });
    errdefer metadata.deinit();
    if (metadata.value.raster_count != payload_len or
        metadata.value.rasters.len != payload_len or ref_len != payload_len)
        return error.InvalidArguments;
    if (payload_len > 0 and payload_ptr == null) return error.InvalidArguments;
    try validateProviderAttachmentRefs(payload_len, ref_ptr, ref_len);
    const refs = if (ref_ptr) |ptr| ptr[0..ref_len] else &.{};
    for (refs, 0..) |ref, index| {
        if (ref.item_index >= payload_len) return error.InvalidArguments;
        for (refs[0..index]) |prior| {
            if (prior.item_index == ref.item_index) return error.InvalidArguments;
        }
    }

    const images = try alloc.alloc(readers.RasterImage, payload_len);
    errdefer alloc.free(images);
    if (payload_ptr) |payloads| {
        for (images, metadata.value.rasters, 0..) |*image, raster, i| {
            const ref = providerAttachmentRefForItem(ref_ptr.?, ref_len, i) orelse
                return error.InvalidArguments;
            const payload = payloads[ref.attachment_index];
            image.* = .{
                .bytes = payload.bytes.slice(),
                .width = raster.width,
                .height = raster.height,
                .stride_bytes = raster.stride_bytes,
                .format = raster.format,
                .mime_type = payload.content_type.slice(),
                .item_id = ref.item_id.slice() orelse "",
                .source_fingerprint = ref.source_fingerprint.slice(),
                .page_number = if (ref.has_page_number != 0) ref.page_number else null,
            };
        }
    }
    try readers.validateRasterRequest(.{ .images = images });
    return .{ .metadata = metadata, .images = images };
}

fn decodeProviderAttachments(
    alloc: std.mem.Allocator,
    expected_count: usize,
    payload_ptr: ?[*]const inference_bridge.ProviderBinaryPayload,
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) ![]inference_work.Attachment {
    if (expected_count != payload_len or ref_len != payload_len) return error.InvalidArguments;
    if (payload_len > 0 and payload_ptr == null) return error.InvalidArguments;
    try validateProviderAttachmentRefs(payload_len, ref_ptr, ref_len);
    const attachments = try alloc.alloc(inference_work.Attachment, payload_len);
    errdefer alloc.free(attachments);
    if (payload_ptr) |payloads| {
        for (attachments, 0..) |*attachment, i| {
            const ref = providerAttachmentRefForAttachment(ref_ptr.?, ref_len, i) orelse return error.InvalidArguments;
            const payload = payloads[ref.attachment_index];
            attachment.* = .{
                .bytes = payload.bytes.slice(),
                .content_type = payload.content_type.slice(),
                .identity = .{
                    .item_id = ref.item_id.slice() orelse "",
                    .source_fingerprint = ref.source_fingerprint.slice(),
                    .page_number = if (ref.has_page_number != 0) ref.page_number else null,
                },
            };
            try attachment.validate();
        }
    }
    return attachments;
}

const TranscribeAudioRequest = struct {
    model: []const u8,
    request: transcribing.Request,
};

const ExtractRequest = struct {
    model: []const u8,
    request: extracting.Request,
    attachment_count: usize = 0,
};

fn decodeExtractionAttachments(
    alloc: std.mem.Allocator,
    input_count: usize,
    expected_count: usize,
    payload_ptr: ?[*]const inference_bridge.ProviderBinaryPayload,
    payload_len: usize,
    ref_ptr: ?[*]const inference_bridge.ProviderAttachmentRef,
    ref_len: usize,
) ![]extracting.Attachment {
    if (expected_count != payload_len or ref_len != payload_len) return error.InvalidArguments;
    if (payload_len > 0 and (payload_ptr == null or ref_ptr == null)) return error.InvalidArguments;
    try validateProviderAttachmentRefs(payload_len, ref_ptr, ref_len);
    const attachments = try alloc.alloc(extracting.Attachment, payload_len);
    errdefer alloc.free(attachments);
    if (payload_ptr) |payloads| for (attachments, 0..) |*attachment, i| {
        const ref = providerAttachmentRefForAttachment(ref_ptr.?, ref_len, i) orelse return error.InvalidArguments;
        if (ref.item_index >= input_count) return error.InvalidArguments;
        const payload = payloads[ref.attachment_index];
        if (payload.content_type.len == 0) return error.InvalidArguments;
        attachment.* = .{
            .input_index = ref.item_index,
            .bytes = payload.bytes.slice(),
            .mime_type = payload.content_type.slice(),
        };
    };
    return attachments;
}

const ChunkInputRequest = struct {
    model: []const u8,
    input: inference_chunker.Input,
    config: chunking_types.Config,
    attachment_count: usize = 0,
};

// Native requests have no client-supplied operational ceilings. Start from the
// node's configured limits, just like HTTP, rather than Request's defaults.
// Keep the server's admission, bounded allocator and downward clamps in charge.
fn nativeModelChunkRequest(limits: @FieldType(inference.server.chunk_response.Request, "limits"), input: inference_chunker.Input, cfg: chunking_types.Config, outputs: ?inference_chunker.outputs.Config, execute: bool) !inference.server.chunk_response.Request {
    const wire = inference.server.chunk_response;
    return .{
        .limits = limits,
        .max_working_bytes = limits.max_working_bytes,
        .input = input,
        .outputs = outputs,
        .policy = try wire.parsePolicy(if (cfg.policy) |policy| converted: {
            var value = wire.WirePolicy{};
            inline for (@typeInfo(wire.WirePolicy).@"struct".field_names) |name| @field(value, name) = @field(policy, name);
            break :converted value;
        } else null),
        .max_chunks = cfg.max_chunks,
        .native_content = true,
        .execute_outputs = execute,
        .execute = execute,
        .allow_partial = cfg.page,
        .observe_only = cfg.page and cfg.observe_only,
        .source_version = if (cfg.replay) |position| position.source_version else "",
    };
}

test "native model chunk requests inherit configured ceilings for pages full input and replay" {
    const Limits = @FieldType(inference.server.chunk_response.Request, "limits");
    for ([_]usize{ 128, 512, 1024 }) |mib| {
        var limits = Limits{ .max_working_bytes = mib * 1024 * 1024 };
        // Cover other configurable ceilings too: native requests must not
        // silently retain any default when an operator raises a node ceiling.
        limits.max_chunks *= 2;
        limits.max_index_packets *= 2;
        limits.remote_fetched_bytes *= 2;
        try limits.validate();
        for ([_]bool{ false, true }) |page| {
            for ([_]bool{ false, true }) |replay| {
                const cfg = chunking_types.Config{
                    .provider = .antfly,
                    .page = page,
                    .max_chunks = 2,
                    .replay = if (replay) .{ .plan_id = "plan", .source_fingerprint = "source", .source_version = "version", .ordinal = 1 } else null,
                };
                const request = try nativeModelChunkRequest(limits, .{ .text = "fixture" }, cfg, null, false);
                try std.testing.expectEqualDeep(limits, request.limits);
                try std.testing.expectEqual(limits.max_working_bytes, request.max_working_bytes);
                try std.testing.expectEqual(page, request.allow_partial);
                try std.testing.expectEqualStrings(if (replay) "version" else "", request.source_version);
                try std.testing.expect(!request.execute and !request.execute_outputs);
                try std.testing.expect(request.native_content and !request.include_content);
            }
        }
    }
}

const RewriteTextsRequest = struct {
    model: []const u8,
    inputs: []const []const u8,
};

const ClassifyTextsRequest = struct {
    model: []const u8,
    request: request_types.ClassificationRequest,
};

const ResolvedWarmModels = struct {
    items: []const inference.server.WarmModel,

    pub fn deinit(self: *ResolvedWarmModels, alloc: std.mem.Allocator) void {
        if (self.items.len != 0) alloc.free(self.items);
        self.* = undefined;
    }
};

fn parseWarmModelKind(value: []const u8) ?inference.server.WarmModelKind {
    inline for (@typeInfo(inference.server.WarmModelKind).@"enum".field_names, @typeInfo(inference.server.WarmModelKind).@"enum".field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, value, reflected_name)) return @fromBackingInt(field_value);
    }
    return null;
}

fn convertWarmModels(
    alloc: std.mem.Allocator,
    context: *const inference_bridge.CreateContext,
) !ResolvedWarmModels {
    if (context.preload_ptr) |preload_ptr| {
        const specs = preload_ptr[0..context.preload_len];
        if (specs.len != 0) {
            const out = try alloc.alloc(inference.server.WarmModel, specs.len);
            errdefer alloc.free(out);
            for (specs, 0..) |model, i| {
                out[i] = .{
                    .kind = parseWarmModelKind(model.kind.slice()) orelse return error.InvalidArguments,
                    .name = model.name.slice(),
                    .cuda_precision = if (model.cuda_precision.slice()) |value| std.meta.stringToEnum(@typeInfo(@FieldType(inference.server.WarmModel, "cuda_precision")).optional.child, value) orelse return error.InvalidArguments else null,
                    .backend = inference.backends.BackendType.parseOptional(model.backend.slice()) catch
                        return error.InvalidArguments,
                    .format = model.format.slice(),
                    .quantization = model.quantization.slice(),
                    .residency_mode = switch (model.residency_mode) {
                        .auto => .auto,
                        .resident => .resident,
                        .streamed => .streamed,
                    },
                    .memory_budget_mb = model.memory_budget_mb,
                };
            }
            return .{ .items = out };
        }
    }

    return .{ .items = &.{} };
}

test "standalone preload bridge preserves A4B residency controls" {
    const wire_model = inference_bridge.WarmModel{
        .kind = inference_bridge.String.init("generator"),
        .name = inference_bridge.String.init("gemma4-a4b"),
        .backend = inference_bridge.OptionalString.init("metal"),
        .residency_mode = .streamed,
        .memory_budget_mb = 4096,
    };
    var context: inference_bridge.CreateContext = undefined;
    context.preload_ptr = @ptrCast(&wire_model);
    context.preload_len = 1;

    var resolved = try convertWarmModels(std.testing.allocator, &context);
    defer resolved.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), resolved.items.len);
    try std.testing.expectEqual(inference.ops.A4bResidencyMode.streamed, resolved.items[0].residency_mode.?);
    try std.testing.expectEqual(@as(?u32, 4096), resolved.items[0].memory_budget_mb);

    var decision_model = inference_bridge.WarmModel{
        .kind = .init("extractor"),
        .name = .init("fastino/GLiNER2.5-Decide-1B"),
        .backend = .init("cuda"),
        .cuda_precision = .init("fp32"),
    };
    context.preload_ptr = @ptrCast(&decision_model);
    var decision = try convertWarmModels(std.testing.allocator, &context);
    defer decision.deinit(std.testing.allocator);
    try std.testing.expectEqual(.fp32, decision.items[0].cuda_precision.?);
    decision_model.cuda_precision = .init("int4");
    try std.testing.expectError(error.InvalidArguments, convertWarmModels(std.testing.allocator, &context));
}

pub const parseKeepAliveMs = inference.platform.inference_settings.parseKeepAliveMs;

test "standalone inference keep alive parses compound durations and zero" {
    try std.testing.expectEqual(@as(u64, 0), try parseKeepAliveMs("0"));
    try std.testing.expectEqual(@as(u64, 0), try parseKeepAliveMs("0s"));
    try std.testing.expectEqual(@as(u64, 90_000), try parseKeepAliveMs("1m30s"));
    try std.testing.expectError(
        error.InvalidInferenceModelCacheConfig,
        parseKeepAliveMs("forever"),
    );
}

test "standalone data directory does not change the default models directory" {
    const first = try runtime_paths.defaultModelsDirForDataDirAlloc(std.testing.allocator, "/tmp/antfly-data-a");
    defer std.testing.allocator.free(first);
    const second = try runtime_paths.defaultModelsDirForDataDirAlloc(std.testing.allocator, "/tmp/antfly-data-b");
    defer std.testing.allocator.free(second);

    try std.testing.expectEqualStrings(first, second);
    try std.testing.expect(!std.mem.startsWith(u8, first, "/tmp/antfly-data-"));

    const first_ml = try runtime_paths.defaultMlDirForDataDirAlloc(std.testing.allocator, "/tmp/antfly-data-a");
    defer std.testing.allocator.free(first_ml);
    const second_ml = try runtime_paths.defaultMlDirForDataDirAlloc(std.testing.allocator, "/tmp/antfly-data-b");
    defer std.testing.allocator.free(second_ml);

    try std.testing.expectEqualStrings(first_ml, second_ml);
    try std.testing.expect(!std.mem.startsWith(u8, first_ml, "/tmp/antfly-data-"));
}

/// Creates the standalone inference implementation inside its focused codegen
/// unit. The caller passes only ABI-safe launch settings, never CliConfig.
pub fn linkedInferenceCreate(context: *const inference_bridge.CreateContext) !*anyopaque {
    return linkedInferenceCreateLocal(context, false);
}

pub fn linkedInferenceCreateLocal(context: *const inference_bridge.CreateContext, supervised: bool) !*anyopaque {
    const data_dir = context.data_dir_ptr[0..context.data_dir_len];
    const alloc = std.heap.c_allocator;
    const executor = try context.executor.receive();

    var content_security = if (context.content_security_json.slice()) |json|
        try std.json.parseFromSlice(scraping.ContentSecurityConfig, alloc, json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always })
    else
        null;
    errdefer if (content_security) |*parsed| parsed.deinit();
    var s3_credentials = if (context.s3_credentials_json.slice()) |json|
        try std.json.parseFromSlice(scraping.S3CredentialsConfig, alloc, json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always })
    else
        null;
    errdefer if (s3_credentials) |*parsed| parsed.deinit();
    var runtime_config = try std.json.parseFromSlice(
        InferenceRuntimeConfig,
        alloc,
        context.runtime_config_json.slice(),
        .{ .ignore_unknown_fields = false, .allocate = .alloc_always },
    );
    errdefer runtime_config.deinit();
    try runtime_config.value.kernel_jit.validate();
    try runtime_config.value.prompt_cache.validate();
    const use_worker = !supervised and !@import("builtin").is_test and
        runtime_config.value.embedded_enabled and
        context.execution_host == .server and
        (inference.backends.BackendRuntime.availableHasUninterruptibleCalls() or
            context.content_security_source.acquire != null or
            (if (content_security) |parsed| if (parsed.value.allowed_paths) |paths| paths.len != 0 else false else false));

    const state = try alloc.create(LinkedInferenceState);
    errdefer alloc.destroy(state);
    var warm_models = try convertWarmModels(alloc, context);
    errdefer warm_models.deinit(alloc);
    const owned_models_dir = if (context.models_dir.slice() == null)
        try runtime_paths.defaultModelsDirForDataDirAlloc(alloc, data_dir)
    else
        null;
    errdefer if (owned_models_dir) |path| alloc.free(path);
    const owned_ml_dir = if (context.ml_dir.slice() == null)
        try runtime_paths.defaultMlDirForDataDirAlloc(alloc, data_dir)
    else
        null;
    errdefer if (owned_ml_dir) |path| alloc.free(path);

    var node_config = inference.server.NodeConfig{
        .audio_readers = runtime_config.value.audio_readers,
        .models_dir = context.models_dir.slice() orelse owned_models_dir.?,
        .ml_dir = context.ml_dir.slice() orelse owned_ml_dir.?,
        .generation_budget_overrides = .{
            .host_limit_bytes = context.host_limit_bytes,
            .backend_limit_bytes = context.backend_limit_bytes,
            .combined_limit_bytes = context.combined_limit_bytes,
            .kv_limit_bytes = context.kv_limit_bytes,
            .scratch_limit_bytes = context.scratch_limit_bytes,
        },
        .preload = warm_models.items,
        .process_memory_limit_bytes = context.process_memory_limit_bytes,
        .process_memory_limit_provenance = switch (context.process_memory_limit_provenance) {
            .automatic => .automatic,
            .explicit => .explicit,
            .cgroup_v2 => .cgroup_v2,
            .cgroup_v1 => .cgroup_v1,
            .host => .host,
            .unavailable => .unavailable,
        },
        .resource_ownership = .external_required,
        .process_termination_available = supervised,
        .native_call_policy = if (context.execution_host == .embedded) .in_process else .require_supervision,
        .inference_proxy = use_worker,
        .tokenizer_cache = .{
            .bulk_slots_per_shard = 16 * 1024,
        },
        .kernel_jit = runtime_config.value.kernel_jit,
        .prompt_cache = runtime_config.value.prompt_cache,
    };
    std.log.info("standalone inference paths models_dir={s} ml_dir={s}", .{
        node_config.models_dir,
        node_config.ml_dir,
    });
    if (content_security) |*parsed| node_config.content_security = parsed.value;
    if (s3_credentials) |*parsed| node_config.s3_credentials = parsed.value;
    if (context.keep_alive.slice()) |value| node_config.keep_alive_ms = try parseKeepAliveMs(value);
    if (context.has_max_loaded_models != 0)
        node_config.max_loaded_models = std.math.cast(usize, context.max_loaded_models) orelse
            return error.InvalidInferenceModelCacheConfig;
    try runtime_config.value.resources.validate();
    const policy = runtime_config.value.resources.inference;
    node_config.max_concurrent_requests = policy.admission.max_concurrent_requests;
    node_config.max_work_units = policy.admission.workCapacity();
    node_config.request_limits = policy.request_limits;
    node_config.cooperative_execution = inference.server.CooperativeExecutionConfig.fromSettings(runtime_config.value.cooperative_execution);
    node_config.generation_batching = inference.server.GenerationBatchingConfig.fromSettings(runtime_config.value.generation_batching);
    const configured_limits = policy.memory.limits(inference.runtime.tier.memory.Limits);
    // CLI/bridge overrides take precedence field by field, while physical caps
    // are applied by ModelManager after backend discovery.
    inline for (comptime std.meta.fieldNames(inference.runtime.tier.memory.Limits)) |field| {
        if (@field(node_config.generation_budget_overrides, field) == 0)
            @field(node_config.generation_budget_overrides, field) = @field(configured_limits, field);
    }

    state.* = .{
        .alloc = alloc,
        .executor = executor,
        .io = undefined,
        .node = undefined,
        .warm_models = warm_models,
        .content_security = content_security,
        .content_security_source = context.content_security_source,
        .s3_credentials = s3_credentials,
        .runtime_config = runtime_config,
        .owned_models_dir = owned_models_dir,
        .owned_ml_dir = owned_ml_dir,
        .route_validator = httpx.Router.init(alloc),
    };
    errdefer state.route_validator.deinit();
    state.io = state.executor.io();
    state.node = try inference.server.Node.init(alloc, node_config);
    errdefer state.node.deinit();
    try state.node.attachIo(state.io);
    if (use_worker) {
        var resolved = context.*;
        resolved.models_dir = .init(state.node.config.models_dir);
        resolved.ml_dir = .init(state.node.config.ml_dir);
        state.worker = try worker_runtime.Client.create(alloc, state.io, &resolved);
    }
    return state;
}

pub fn linkedInferenceConfigure(context: *const inference_bridge.ConfigureContext) !void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(context.handle));
    if (!inference_bridge.validContext(
        inference_bridge.ResourceBudget,
        context.resource_budget.abi_version,
        context.resource_budget.struct_size,
    ))
        return error.UnsupportedVersion;
    if (state.resource_budget_context != null)
        return error.ExternalResourceBudgetsAlreadyConfigured;
    const resource_context = try LinkedResourceBudgetContext.create(
        state.alloc,
        context.resource_budget.*,
    );
    state.resource_budget_context = resource_context;
    state.node.config.prompt_cache_resource_usage_observer = promptCacheResourceUsageObserver(state);
    state.node.configureExternalResourceBudgets(
        inferenceAdmissionResourceBudget(resource_context),
        tokenizerCacheResourceBudget(resource_context),
    ) catch |err| {
        state.resource_budget_context = null;
        resource_context.release();
        return err;
    };
    if (state.worker) |worker| {
        try worker.configure(context.resource_budget.*);
        state.node.startup_preloads_materialized = true;
        return;
    }
    state.node.warmConfiguredModelsBeforeServing(state.alloc) catch |err| {
        std.log.err("standalone startup failed step=warm_inference_models err={}", .{err});
        return err;
    };
}

pub fn linkedInferenceInvokeProvider(context: *const inference_bridge.ProviderInvokeContext) !void {
    try checkProviderInvokeControls(context);
    const state: *LinkedInferenceState = @ptrCast(@alignCast(context.handle));
    if (state.worker) |worker| {
        // Mirror the shared local request gate before crossing the transport.
        if (!state.node.tryAcquireRequestSlot()) return error.QueueFull;
        defer state.node.releaseRequestSlot();
        const result = try worker_runtime.invokeProvider(worker, context);
        var json = switch (result) {
            .json => |json| json,
            .numeric => |numeric| {
                errdefer {
                    for (numeric.rows) |row| state.alloc.free(row);
                    state.alloc.free(numeric.rows);
                }
                try publishNumericProviderResponse(context, state.alloc, numeric.rows, numeric.kind);
                return;
            },
        };
        errdefer state.alloc.free(json);
        if (context.operation == @backingInt(inference_bridge.ProviderOperation.model_capabilities)) {
            var capabilities = try std.json.parseFromSlice(inference_work.InferenceCapabilities, state.alloc, json, .{});
            defer capabilities.deinit();
            const constrained = worker_runtime.wire.constrainCapabilities(capabilities.value);
            const updated = try std.json.Stringify.valueAlloc(state.alloc, constrained, .{});
            state.alloc.free(json);
            json = updated;
        }
        const response = try state.alloc.create(ProviderResponseState);
        response.* = .{ .alloc = state.alloc, .json = json };
        context.out_response_handle.* = response;
        context.out_response_json.* = .init(json);
        return;
    }
    const owned_security = if (context.content_security_json.slice() == null) try state.content_security_source.copy(state.alloc) else null;
    defer if (owned_security) |bytes| state.alloc.free(bytes);
    const security_json = context.content_security_json.slice() orelse owned_security;
    const operation = std.enums.fromInt(inference_bridge.ProviderOperation, context.operation) orelse
        return error.UnsupportedOperation;
    const request_json = context.request_json.slice();
    const deadline_ns = if (context.has_deadline != 0) context.deadline_ns else null;
    const alloc = state.alloc;
    const CancellationAdapter = struct {
        view: http_abi.CancellationView,

        fn requested(raw: ?*anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return self.view.requested();
        }
    };
    var cancellation_adapter = CancellationAdapter{ .view = context.cancellation };
    const ProgressAdapter = struct {
        view: inference_bridge.ProgressView,

        fn update(raw: ?*anyopaque, progress: inference.execution_control.Progress) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.view.update(
                @backingInt(progress.phase),
                progress.completed,
                progress.total,
                progress.model,
                progress.backend,
            );
        }
    };
    var progress_adapter = ProgressAdapter{ .view = context.progress };
    const execution_control = inference.InferenceExecutionControl{
        .content_security_json = security_json,
        .document_store = context.document_store,
        .deadline_ns = deadline_ns,
        // Give any model's current native call time to reach a safe boundary
        // before a cancelled request forces the supervisor to replace it.
        .cancellation_grace_ns = 5 * std.time.ns_per_s,
        .cancellation = if (context.cancellation.is_cancelled != null)
            .{ .ptr = &cancellation_adapter, .is_cancelled_fn = CancellationAdapter.requested }
        else
            null,
        .progress = if (context.progress.update_progress != null)
            .{ .ptr = &progress_adapter, .update_fn = ProgressAdapter.update }
        else
            null,
    };
    try execution_control.check();

    const response_json = switch (operation) {
        .embed_dense_texts, .embed_dense_texts_with_context => blk: {
            var parsed = try std.json.parseFromSlice(ModelTextsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            var identity_handle = if (parsed.value.model_identity) |expected| try state.node.pinEmbeddingModelIdentity(alloc, state.io, parsed.value.model, expected, execution_control) else null;
            defer if (identity_handle) |*handle| handle.release();
            const result = if (operation == .embed_dense_texts_with_context)
                try state.node.embedDenseTextsDirectWithExecutionControlAndTaskRevision(
                    state.alloc,
                    state.io,
                    execution_control,
                    parsed.value.model,
                    parsed.value.texts,
                    parsed.value.task_type,
                    parsed.value.instruction,
                    parsed.value.model_revision,
                )
            else
                try state.node.embedDenseTextsDirectWithExecutionControl(
                    state.alloc,
                    state.io,
                    execution_control,
                    parsed.value.model,
                    parsed.value.texts,
                );
            state.node.applyDenseEmbeddingDimensions(alloc, state.io, parsed.value.model, result, parsed.value.dimensions) catch |err| {
                for (result) |values| alloc.free(values);
                alloc.free(result);
                return err;
            };
            if (context.out_numeric_result != null) {
                errdefer {
                    for (result) |values| alloc.free(values);
                    alloc.free(result);
                }
                try publishNumericProviderResponse(context, alloc, result, .dense_vectors);
                return;
            }
            defer {
                for (result) |values| alloc.free(values);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .embed_sparse_texts, .embed_sparse_texts_with_context => blk: {
            var parsed = try std.json.parseFromSlice(ModelTextsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            var identity_handle = if (parsed.value.model_identity) |expected| try state.node.pinEmbeddingModelIdentity(alloc, state.io, parsed.value.model, expected, execution_control) else null;
            defer if (identity_handle) |*handle| handle.release();
            const result = try state.node.embedSparseTextsDirectWithControlAndRevision(alloc, parsed.value.model, parsed.value.texts, execution_control, if (operation == .embed_sparse_texts_with_context) parsed.value.model_revision else null);
            defer {
                for (result) |*item| item.deinit(alloc);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .embed_dense_parts, .embed_dense_parts_with_context => blk: {
            var parsed = try std.json.parseFromSlice(ModelPartsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const parts = try decodeProviderEmbeddingParts(
                alloc,
                parsed.value.parts,
                parsed.value.attachment_count,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer alloc.free(parts);
            var identity_handle = if (parsed.value.model_identity) |expected| try state.node.pinEmbeddingModelIdentity(alloc, state.io, parsed.value.model, expected, execution_control) else null;
            defer if (identity_handle) |*handle| handle.release();
            const result = try localAntflyEmbedDensePartsWithExecutionContext(
                &state.node,
                alloc,
                parsed.value.model,
                parts,
                parsed.value.grouped,
                parsed.value.model_revision,
                state.io,
                execution_control,
                if (operation == .embed_dense_parts_with_context) parsed.value.task_type else null,
                if (operation == .embed_dense_parts_with_context) parsed.value.instruction else null,
            );
            state.node.applyDenseEmbeddingDimensions(alloc, state.io, parsed.value.model, result, parsed.value.dimensions) catch |err| {
                for (result) |values| alloc.free(values);
                alloc.free(result);
                return err;
            };
            if (context.out_numeric_result != null) {
                errdefer {
                    for (result) |values| alloc.free(values);
                    alloc.free(result);
                }
                try publishNumericProviderResponse(context, alloc, result, .dense_vectors);
                return;
            }
            defer {
                for (result) |values| alloc.free(values);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .rerank_documents => blk: {
            var parsed = try std.json.parseFromSlice(RerankDocumentsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            var part_count: usize = 0;
            for (parsed.value.documents) |document| part_count += document.len;
            const flat_parts = try alloc.alloc(template_content.ContentPart, part_count);
            defer alloc.free(flat_parts);
            var offset: usize = 0;
            for (parsed.value.documents) |document| {
                @memcpy(flat_parts[offset .. offset + document.len], document);
                offset += document.len;
            }
            const decoded = try decodeProviderEmbeddingParts(
                alloc,
                flat_parts,
                parsed.value.attachment_count,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer alloc.free(decoded);
            var arena_state = std.heap.ArenaAllocator.init(alloc);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const documents = try arena.alloc([]const template_content.ContentPart, parsed.value.documents.len);
            offset = 0;
            for (parsed.value.documents, documents) |document, *decoded_document| {
                decoded_document.* = decoded[offset .. offset + document.len];
                offset += document.len;
            }
            const converted = try rerankDocumentValuesAlloc(arena, documents);
            var http_request = try httpx.Request.init(alloc, .POST, "/ai/v1/rerank");
            defer http_request.deinit();
            var http_context = httpx.Context.init(alloc, state.io, &http_request);
            defer http_context.deinit();
            var response = try state.node.rerankDocumentValues(
                &http_context,
                execution_control,
                parsed.value.model,
                parsed.value.query,
                converted.values,
                converted.attachments,
            );
            defer response.deinit();
            if (response.status.code != 200) return rerankDocumentsStatusError(response.status.code);
            const ScoresResponse = struct { data: []const struct { index: usize, score: f32 } };
            var scores_json = try std.json.parseFromSlice(ScoresResponse, alloc, response.body orelse return error.InferenceProviderFailure, .{ .ignore_unknown_fields = true });
            defer scores_json.deinit();
            if (scores_json.value.data.len != parsed.value.documents.len) return error.InferenceProviderFailure;
            const result = try alloc.alloc(f32, scores_json.value.data.len);
            for (scores_json.value.data) |item| {
                if (item.index >= result.len) {
                    alloc.free(result);
                    return error.InferenceProviderFailure;
                }
                result[item.index] = item.score;
            }
            if (context.out_numeric_result != null) {
                errdefer alloc.free(result);
                const rows = try alloc.alloc([]f32, 1);
                errdefer alloc.free(rows);
                rows[0] = result;
                try publishNumericProviderResponse(context, alloc, rows, .scores);
                return;
            }
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .rerank_texts => blk: {
            var parsed = try std.json.parseFromSlice(RerankTextsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try validateLinkedTextInvocation(&state.node, state.io, parsed.value.model, .rerank, parsed.value.documents, parsed.value.query.len, parsed.value.documents.len, 0);
            const result = try state.node.rerankTextsDirectWithContext(
                alloc,
                state.io,
                deadline_ns,
                execution_control,
                parsed.value.model,
                parsed.value.query,
                parsed.value.documents,
            );
            if (context.out_numeric_result != null) {
                errdefer alloc.free(result);
                const rows = try alloc.alloc([]f32, 1);
                errdefer alloc.free(rows);
                rows[0] = result;
                try publishNumericProviderResponse(context, alloc, rows, .scores);
                return;
            }
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .generate_text => blk: {
            var parsed = try std.json.parseFromSlice(GenerateTextRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try validateLinkedTextInvocation(&state.node, state.io, parsed.value.model, .generate, parsed.value.contents, 0, 0, 0);
            const outcome = try state.node.generateTextDirectForProvider(
                alloc,
                parsed.value.model,
                parsed.value.roles,
                parsed.value.contents,
                parsed.value.options.max_tokens,
                execution_control,
            );
            const result = try providerGenerationContent(outcome);
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .generate_messages => blk: {
            var parsed = try std.json.parseFromSlice(GenerateMessagesRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const result = try localAntflyGenerateMessages(
                &state.node,
                state.io,
                alloc,
                parsed.value.model,
                parsed.value.messages,
                parsed.value.options,
                execution_control,
            );
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .generate_messages_with_attachments => blk: {
            var parsed = try std.json.parseFromSlice(GenerateMessagesWithAttachmentsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const attachments = try decodeProviderAttachments(
                alloc,
                parsed.value.attachment_count,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer alloc.free(attachments);
            const result = try localAntflyGenerateMessagesWithAttachments(
                &state.node,
                state.io,
                alloc,
                parsed.value.model,
                parsed.value.messages,
                attachments,
            );
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .model_capabilities => blk: {
            var parsed = try std.json.parseFromSlice(ModelCapabilitiesRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const result = try localModelCapabilities(&state.node, state.io, parsed.value.model, parsed.value.task);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .document_read, .document_extract => blk: {
            break :blk if (operation == .document_read)
                try state.node.readDocumentsJsonWithControl(alloc, request_json, execution_control)
            else
                try state.node.extractDocumentsJsonWithControl(alloc, request_json, execution_control);
        },
        .read_images => blk: {
            var parsed = try std.json.parseFromSlice(ReadImagesRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            var read_control = execution_control;
            read_control.expected_reader_publication = parsed.value.expected_reader_publication;
            const result = try state.node.readImagesDirectWithControl(alloc, parsed.value.model, parsed.value.request, read_control);
            defer {
                for (result) |*item| readers.deinitResult(alloc, item);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .read_encoded_images, .read_encoded_images_reported => blk: {
            var decoded = try decodeReadEncodedImagesProviderRequest(
                alloc,
                request_json,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer decoded.deinit(alloc);
            const encoded_request = readers.EncodedRequest{
                .task = switch (decoded.metadata.value.task) {
                    .read => .read,
                    .detect => .detect,
                },
                .images = decoded.images,
                .prompt = decoded.metadata.value.prompt,
                .max_tokens = decoded.metadata.value.max_tokens,
                .source_fingerprint = decoded.metadata.value.source_fingerprint,
            };
            // The override is an injected test executor with no model catalog.
            // Every production path resolves and enforces the concrete model
            // contract inside this ABI boundary.
            if (state.read_encoded_images_override == null) {
                const read_capabilities = try localModelCapabilities(
                    &state.node,
                    state.io,
                    decoded.metadata.value.model,
                    .read,
                );
                try validateEncodedReadCapabilities(read_capabilities, encoded_request);
            }
            var read_control = execution_control;
            read_control.expected_reader_publication = decoded.metadata.value.expected_reader_publication;
            if (operation == .read_encoded_images_reported and state.read_encoded_images_override == null) {
                var batch = try state.node.readEncodedImagesReportedDirectWithControl(
                    alloc,
                    decoded.metadata.value.model,
                    encoded_request,
                    read_control,
                );
                defer batch.deinit(alloc);
                break :blk try std.json.Stringify.valueAlloc(alloc, batch, .{});
            }
            const result = if (state.read_encoded_images_override) |handler|
                try handler.read(alloc, decoded.metadata.value.model, encoded_request)
            else result: {
                const batch = try state.node.readEncodedImagesReportedDirectWithControl(
                    alloc,
                    decoded.metadata.value.model,
                    encoded_request,
                    read_control,
                );
                break :result batch.items;
            };
            if (operation == .read_encoded_images_reported) {
                var batch = readers.BatchResult{
                    .items = result,
                    .execution = .{ .requested_items = result.len, .serial_items = result.len },
                };
                defer batch.deinit(alloc);
                break :blk try std.json.Stringify.valueAlloc(alloc, batch, .{});
            }
            defer {
                for (result) |*item| readers.deinitResult(alloc, item);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .read_raster_images_reported => blk: {
            var decoded = try decodeReadRasterImagesProviderRequest(
                alloc,
                request_json,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer decoded.deinit(alloc);
            const raster_request = readers.RasterRequest{
                .images = decoded.images,
                .prompt = decoded.metadata.value.prompt,
                .max_tokens = decoded.metadata.value.max_tokens,
                .source_fingerprint = decoded.metadata.value.source_fingerprint,
            };
            const ReadCancellation = struct {
                fn requested(raw: *const anyopaque) bool {
                    const view: *const http_abi.CancellationView = @ptrCast(@alignCast(raw));
                    return view.requested();
                }
            };
            const executor_cancellation = inference.server.ExecutorCancellation{
                .ptr = &context.cancellation,
                .is_cancelled_fn = ReadCancellation.requested,
            };
            if (state.read_raster_images_override == null) {
                const capabilities = try localModelCapabilities(
                    &state.node,
                    state.io,
                    decoded.metadata.value.model,
                    .read,
                );
                if (!capabilities.borrowed_rasters) return error.BorrowedRasterUnsupported;
                var pixels: u64 = 0;
                var raw_bytes: usize = 0;
                for (decoded.images) |raster| {
                    raw_bytes = std.math.add(usize, raw_bytes, raster.bytes.len) catch return error.InferenceEncodedBytesExceeded;
                    pixels = std.math.add(u64, pixels, try raster.pixels()) catch
                        return error.InferenceDecodedPixelsExceeded;
                }
                try capabilities.validateInvocation(.read, .{
                    .item_count = decoded.images.len,
                    .modalities = .{ .image = true },
                    .text_bytes = if (raster_request.prompt) |prompt| prompt.len else 0,
                    .max_text_bytes_per_item = if (raster_request.prompt) |prompt| prompt.len else 0,
                    .requested_output_tokens_per_item = if (raster_request.max_tokens) |tokens|
                        if (tokens > 0) std.math.cast(usize, tokens) orelse std.math.maxInt(usize) else 0
                    else
                        0,
                    .decoded_pixels = pixels,
                    .raw_media_bytes = raw_bytes,
                    .max_media_parts_per_item = 1,
                });
            }
            var batch = if (state.read_raster_images_override) |handler|
                try handler.read(alloc, decoded.metadata.value.model, raster_request)
            else
                try state.node.readRasterImagesReportedDirectWithContext(
                    alloc,
                    decoded.metadata.value.model,
                    raster_request,
                    decoded.metadata.value.expected_reader_publication,
                    deadline_ns,
                    executor_cancellation,
                );
            defer batch.deinit(alloc);
            if (batch.items.len != raster_request.images.len)
                return error.InvalidReaderResponse;
            try batch.execution.validate(batch.items.len);
            break :blk try std.json.Stringify.valueAlloc(alloc, batch, .{});
        },
        .embed_dense_rasters => blk: {
            var decoded = try decodeReadRasterImagesProviderRequest(
                alloc,
                request_json,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer decoded.deinit(alloc);
            const capabilities = try localModelCapabilities(
                &state.node,
                state.io,
                decoded.metadata.value.model,
                .embed,
            );
            if (!capabilities.borrowed_rasters or !capabilities.supports(.{ .image = true }))
                return error.BorrowedRasterUnsupported;
            var pixels: u64 = 0;
            for (decoded.images) |raster| {
                pixels = std.math.add(u64, pixels, try raster.pixels()) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
            try capabilities.validateInvocation(.embed, .{
                .item_count = decoded.images.len,
                .modalities = .{ .image = true },
                .decoded_pixels = pixels,
                .max_media_parts_per_item = 1,
            });
            var identity_handle = if (decoded.metadata.value.model_identity) |expected| try state.node.pinEmbeddingModelIdentity(alloc, state.io, decoded.metadata.value.model, expected, execution_control) else null;
            defer if (identity_handle) |*handle| handle.release();
            const vectors = try state.node.embedDenseRastersDirectWithExecutionControl(
                alloc,
                state.io,
                execution_control,
                decoded.metadata.value.model,
                decoded.images,
            );
            state.node.applyDenseEmbeddingDimensions(alloc, state.io, decoded.metadata.value.model, vectors, decoded.metadata.value.dimensions) catch |err| {
                for (vectors) |vector| alloc.free(vector);
                alloc.free(vectors);
                return err;
            };
            if (context.out_numeric_result != null) {
                errdefer {
                    for (vectors) |vector| alloc.free(vector);
                    alloc.free(vectors);
                }
                try publishNumericProviderResponse(context, alloc, vectors, .dense_vectors);
                return;
            }
            defer {
                for (vectors) |vector| alloc.free(vector);
                alloc.free(vectors);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, vectors, .{});
        },
        .transcribe_audio => blk: {
            var parsed = try std.json.parseFromSlice(TranscribeAudioRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const transcribe_capabilities = try localModelCapabilities(&state.node, state.io, parsed.value.model, .transcribe);
            try transcribe_capabilities.validateInvocation(.transcribe, .{
                .item_count = 1,
                .modalities = .{ .audio = true },
            });
            var result = try state.node.transcribeAudioDirectWithControl(alloc, parsed.value.model, parsed.value.request, execution_control);
            defer transcribing.deinitResponse(alloc, &result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .extract => blk: {
            var parsed = try std.json.parseFromSlice(ExtractRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            if (parsed.value.request.attachments.len != 0) return error.InvalidArguments;
            const attachments = try decodeExtractionAttachments(
                alloc,
                parsed.value.request.inputs.len,
                parsed.value.attachment_count,
                context.binary_payloads,
                context.binary_payloads_len,
                context.attachment_refs,
                context.attachment_refs_len,
            );
            defer alloc.free(attachments);
            var request = parsed.value.request;
            request.attachments = attachments;
            var extract_shape = inference_work.InvocationShape{
                .item_count = request.inputs.len,
                .modalities = if (attachments.len > 0) .{ .image = true } else .{ .text = true },
                .schema_bytes = request.schema_json.len,
                .max_media_parts_per_item = if (attachments.len > 0) 1 else 0,
            };
            for (request.inputs) |input| {
                extract_shape.text_bytes = std.math.add(usize, extract_shape.text_bytes, input.content_json.len) catch
                    return error.InferenceTextBytesExceeded;
                extract_shape.max_text_bytes_per_item = @max(extract_shape.max_text_bytes_per_item, input.content_json.len);
            }
            const extract_capabilities = try localModelCapabilities(&state.node, state.io, parsed.value.model, .extract);
            for (attachments) |attachment| {
                try extract_capabilities.validateMimeType(attachment.mime_type);
                extract_shape.encoded_media_bytes = std.math.add(
                    usize,
                    extract_shape.encoded_media_bytes,
                    attachment.bytes.len,
                ) catch return error.InferenceEncodedBytesExceeded;
                const pixels = try inference_work.encodedImagePixels(attachment.mime_type, attachment.bytes);
                extract_shape.decoded_pixels = std.math.add(u64, extract_shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
            try extract_capabilities.validateInvocation(.extract, extract_shape);
            var result = try state.node.extractDirectWithControl(alloc, parsed.value.model, request, execution_control);
            defer result.deinit();
            break :blk try std.json.Stringify.valueAlloc(alloc, result.json, .{});
        },
        .chunk_input => blk: {
            var parsed = try std.json.parseFromSlice(ChunkInputRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            var input = parsed.value.input;
            switch (input) {
                .text, .source => if (parsed.value.attachment_count != 0 or context.binary_payloads_len != 0 or context.attachment_refs_len != 0)
                    return error.InvalidArguments,
                .binary => |*binary| {
                    if (parsed.value.attachment_count != 1 or context.binary_payloads_len != 1 or
                        context.attachment_refs_len != 1 or context.binary_payloads == null)
                        return error.InvalidArguments;
                    try validateProviderAttachmentRefs(1, context.attachment_refs, context.attachment_refs_len);
                    const ref = providerAttachmentRefForItem(context.attachment_refs.?, 1, 0) orelse return error.InvalidArguments;
                    const payload = context.binary_payloads.?[ref.attachment_index];
                    if (binary.data.len != 0 or !mimeDeclarationsCompatible(binary.mime_type, payload.content_type.slice()))
                        return error.InvalidArguments;
                    binary.data = payload.bytes.slice();
                },
            }
            const cfg = parsed.value.config;
            var output_config: ?std.json.Parsed(@import("inference_chunker").outputs.Config) = if (cfg.outputs_json.len != 0) try std.json.parseFromSlice(@import("inference_chunker").outputs.Config, alloc, cfg.outputs_json, .{}) else null;
            defer if (output_config) |*value| value.deinit();
            if (cfg.embedding) |legacy| if (output_config) |*value| {
                value.value = try value.value.includingEmbedding(value.arena.allocator(), .{ .name = "embedding", .kind = .embedding, .model = legacy.model, .model_identity = legacy.model_identity, .task_type = legacy.task_type orelse "RETRIEVAL_DOCUMENT", .dimensions = if (legacy.dimensions) |n| std.math.cast(usize, n) orelse return error.InvalidChunkOutputs else null });
            };
            const boundary = if (output_config) |value| try value.value.boundary() else null;
            const selected_target = cfg.embedding orelse if (boundary) |value| @typeInfo(@TypeOf(cfg.embedding)).optional.child{ .model = value.model, .model_identity = value.model_identity, .task_type = if (value.kind == .transcribe) "TRANSCRIBE" else value.task_type, .dimensions = if (value.dimensions) |n| @intCast(n) else null } else null;

            if (cfg.page) {
                const target = selected_target orelse return error.InvalidChunkPolicy;
                const cursor = if (cfg.replay) |position| try std.fmt.allocPrint(alloc, "{s}:{d}", .{ position.plan_id, position.ordinal }) else null;
                defer if (cursor) |value| alloc.free(value);
                var request = try nativeModelChunkRequest(state.node.config.chunking_limits, input, cfg, if (output_config) |value| value.value else null, target.execute orelse true);
                request.continuation = cursor;
                if (@import("builtin").is_test) if (state.chunk_request_probe) |probe| try probe.inspect(probe.context, request, .page, cfg.replay);
                var page = try state.node.chunkModelPageDirect(alloc, state.io, execution_control, request, .{ .model = target.model, .model_identity = target.model_identity, .task_type = target.task_type orelse "RETRIEVAL_DOCUMENT", .dimensions = if (target.dimensions) |d| std.math.cast(usize, d) orelse return error.InvalidArguments else null });
                defer page.deinit(alloc);
                if (cfg.replay) |position| if (!std.mem.eql(u8, position.plan_id, page.plan_id) or !std.mem.eql(u8, position.source_fingerprint, page.source_fingerprint) or !std.mem.eql(u8, position.source_version, page.source_version)) return error.StaleChunkContinuation;
                break :blk try std.json.Stringify.valueAlloc(alloc, page, .{});
            }
            const result = if (selected_target) |target| aware: {
                const wire = inference.server.chunk_response;
                const model_request = try nativeModelChunkRequest(state.node.config.chunking_limits, input, cfg, if (output_config) |value| value.value else null, target.execute orelse true);
                const model_target = wire.Target{ .model = target.model, .model_identity = target.model_identity, .task_type = target.task_type orelse "RETRIEVAL_DOCUMENT", .dimensions = if (target.dimensions) |d| std.math.cast(usize, d) orelse return error.InvalidArguments else null };
                if (cfg.replay) |replay| {
                    if (@import("builtin").is_test) if (state.chunk_request_probe) |probe| try probe.inspect(probe.context, model_request, .replay, replay);
                    break :aware try state.node.replayModelChunkDirect(alloc, state.io, execution_control, model_request, model_target, replay.plan_id, replay.source_fingerprint, replay.ordinal);
                }
                if (@import("builtin").is_test) if (state.chunk_request_probe) |probe| try probe.inspect(probe.context, model_request, .input, null);
                break :aware try state.node.chunkModelInputDirect(alloc, state.io, execution_control, model_request, model_target);
            } else legacy: {
                const chunk_capabilities = try localModelCapabilities(&state.node, state.io, parsed.value.model, .chunk);
                var chunk_shape = inference_work.InvocationShape{ .item_count = 1 };
                switch (input) {
                    .source => return error.ModelAwareChunkProviderRequired,
                    .text => |text_value| {
                        chunk_shape.modalities.text = true;
                        chunk_shape.text_bytes = text_value.len;
                        chunk_shape.max_text_bytes_per_item = text_value.len;
                        try chunk_capabilities.validateMimeType("text/plain");
                    },
                    .binary => |binary| {
                        chunk_shape.encoded_media_bytes = binary.data.len;
                        chunk_shape.max_media_parts_per_item = 1;
                        const essence = inference_work.mimeTypeEssence(binary.mime_type) catch
                            return error.UnsupportedInferenceMimeType;
                        if (std.ascii.startsWithIgnoreCase(essence, "audio/"))
                            chunk_shape.modalities.audio = true
                        else if (std.ascii.startsWithIgnoreCase(essence, "image/"))
                            chunk_shape.modalities.image = true
                        else
                            chunk_shape.modalities.document = true;
                        try chunk_capabilities.validateMimeType(binary.mime_type);
                    },
                }
                try chunk_capabilities.validateInvocation(.chunk, chunk_shape);
                break :legacy try state.node.chunkInputDirectWithContext(deadline_ns, alloc, parsed.value.model, input, .{
                    .model = if (cfg.model.len > 0) cfg.model else "fixed",
                    .max_chunks = @intCast(cfg.max_chunks), // 0 = unlimited
                    .threshold = cfg.threshold,
                    .text = .{
                        .target_tokens = cfg.defaultedTargetTokens(),
                        .overlap_tokens = cfg.defaultedOverlapTokens(),
                        .min_chars = cfg.text.min_chars,
                        .hard_separator = cfg.text.hard_separator,
                        .separator = cfg.defaultedSeparator(),
                    },
                    .audio = .{
                        .window_duration_ms = if (cfg.audio.window_duration_ms > 0) cfg.audio.window_duration_ms else 30_000,
                        .overlap_duration_ms = cfg.audio.overlap_duration_ms,
                    },
                });
            };
            defer inference_chunker.types.freeChunks(alloc, result);
            // JSON parsing allocates text/data in the receiving allocator. Mark
            // the wire copy as owning those allocations, then restore the
            // borrowed direct result before its local destructor runs.
            const ownership = try alloc.alloc(struct { mime_type: bool, text: bool, data: bool, metadata: bool }, result.len);
            defer alloc.free(ownership);
            for (result, ownership) |*chunk, *original| {
                original.* = .{
                    .mime_type = chunk.owns_mime_type,
                    .text = chunk.owns_text,
                    .data = chunk.owns_data,
                    .metadata = chunk.owns_metadata,
                };
                chunk.owns_metadata = chunk.metadata != null;
                chunk.owns_mime_type = true;
                chunk.owns_text = chunk.text != null;
                chunk.owns_data = chunk.data != null;
            }
            defer for (result, ownership) |*chunk, original| {
                chunk.owns_metadata = original.metadata;
                chunk.owns_mime_type = original.mime_type;
                chunk.owns_text = original.text;
                chunk.owns_data = original.data;
            };
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .rewrite_texts => blk: {
            var parsed = try std.json.parseFromSlice(RewriteTextsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try validateLinkedTextInvocation(&state.node, state.io, parsed.value.model, .rewrite, parsed.value.inputs, 0, 0, 0);
            const result = try state.node.rewriteTextsDirect(alloc, parsed.value.model, parsed.value.inputs);
            defer {
                for (result) |item| alloc.free(item);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .classify_texts => blk: {
            var parsed = try std.json.parseFromSlice(ClassifyTextsRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const request = parsed.value.request;
            // Classification is an internal extraction executor, not a public
            // inference task. Resolve the physical classifier bucket while
            // enforcing the canonical extraction contract.
            try validateLinkedTextInvocationInScope(
                &state.node,
                state.io,
                parsed.value.model,
                .extract,
                "classifiers",
                request.texts,
                0,
                request.labels.len,
                0,
            );
            const result = try state.node.classifyTextsDirect(
                alloc,
                parsed.value.model,
                request.texts,
                request.labels,
                request.hypothesis_template,
                request.multi_label,
            );
            defer {
                for (result) |item| alloc.free(item);
                alloc.free(result);
            }
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        .list_models_json => blk: {
            const result = try state.node.listModelsJsonAlloc(alloc, state.io);
            defer alloc.free(result);
            break :blk try std.json.Stringify.valueAlloc(alloc, result, .{});
        },
    };
    errdefer alloc.free(response_json);
    try checkProviderInvokeControls(context);
    try execution_control.update(.serializing, 1, 1);
    const response = try alloc.create(ProviderResponseState);
    response.* = .{ .alloc = alloc, .json = response_json };
    context.out_response_handle.* = response;
    context.out_response_json.* = inference_bridge.String.init(response_json);
}

fn checkProviderInvokeControls(context: *const inference_bridge.ProviderInvokeContext) !void {
    if (context.cancellation.requested()) return error.Canceled;
    if (context.has_deadline != 0 and platform_time.monotonicNs() >= context.deadline_ns)
        return error.Timeout;
}

fn providerGenerationContent(outcome: inference.server.ProviderGenerationOutcome) ![]u8 {
    return switch (outcome) {
        .content => |content| content,
        .incompatible_model => error.IncompatibleModel,
        .unsupported_generator_provider => error.UnsupportedGeneratorProvider,
    };
}

pub fn linkedInferenceDestroyProviderResponse(handle: *anyopaque) void {
    const response: *ProviderResponseState = @ptrCast(@alignCast(handle));
    const alloc = response.alloc;
    if (response.json) |json| alloc.free(json);
    if (response.vectors) |vectors| {
        for (vectors) |vector| alloc.free(vector);
        alloc.free(vectors);
    }
    if (response.rows) |rows| alloc.free(rows);
    alloc.destroy(response);
}

/// Takes ownership only on success. Native result rows are retained directly;
/// the caller copies them once into its own admitted allocator before destroy.
fn publishNumericProviderResponse(context: *const inference_bridge.ProviderInvokeContext, alloc: std.mem.Allocator, vectors: [][]f32, kind: @FieldType(inference_bridge.NumericResult, "kind")) !void {
    const out = context.out_numeric_result orelse return error.InvalidInferenceNumericResult;
    try checkProviderInvokeControls(context);
    const rows = try alloc.alloc(inference_bridge.NumericRow, vectors.len);
    errdefer alloc.free(rows);
    for (vectors, rows) |vector, *row| row.* = .{ .values = vector.ptr, .len = vector.len };
    const response = try alloc.create(ProviderResponseState);
    response.* = .{ .alloc = alloc, .vectors = vectors, .rows = rows };
    context.out_response_json.* = inference_bridge.String.init("");
    out.* = .{ .kind = kind, .rows = rows.ptr, .len = rows.len };
    context.out_response_handle.* = response;
}

test "standalone raster embedding control rejects cancellation before model resolution" {
    var node: inference.server.Node = undefined;
    node.hard_cancellation_watchdog = null;
    const Canceled = struct {
        fn requested(_: ?*anyopaque) bool {
            return true;
        }
    };
    try std.testing.expectError(error.Cancelled, node.embedDenseRastersDirectWithExecutionControl(
        std.testing.allocator,
        std.testing.io,
        .{ .cancellation = .{ .is_cancelled_fn = Canceled.requested } },
        "must-not-be-resolved",
        &.{},
    ));
    try std.testing.expectError(error.Timeout, node.embedDenseRastersDirectWithContext(
        std.testing.allocator,
        std.testing.io,
        0,
        "must-not-be-resolved",
        &.{},
    ));
}

test "standalone numeric result ABI retains native rows until response destruction" {
    const alloc = std.testing.allocator;
    const vectors = try alloc.alloc([]f32, 2);
    vectors[0] = try alloc.dupe(f32, &.{ 0.25, 0.5 });
    vectors[1] = try alloc.dupe(f32, &.{-0.125});
    var response: ?*anyopaque = null;
    var json: inference_bridge.String = undefined;
    var numeric = inference_bridge.NumericResult{};
    const context = inference_bridge.ProviderInvokeContext{
        .abi_version = inference_bridge.abi_version,
        .handle = undefined,
        .operation = @backingInt(inference_bridge.ProviderOperation.embed_dense_rasters),
        .request_json = inference_bridge.String.init("{}"),
        .deadline_ns = 0,
        .has_deadline = 0,
        .out_response_handle = &response,
        .out_response_json = &json,
        .out_numeric_result = &numeric,
    };
    try publishNumericProviderResponse(&context, alloc, vectors, .dense_vectors);
    try std.testing.expectEqual(@as(usize, 0), json.slice().len);
    try std.testing.expect(numeric.rows.?[0].values.? == vectors[0].ptr);
    const copied = try numeric.copyRows(alloc);
    defer {
        for (copied) |row| alloc.free(row);
        alloc.free(copied);
    }
    try std.testing.expect(copied[0].ptr != vectors[0].ptr);
    linkedInferenceDestroyProviderResponse(response.?);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5 }, copied[0]);
    try std.testing.expectEqualSlices(f32, &.{-0.125}, copied[1]);
    const invalid_row = inference_bridge.NumericRow{ .values = null, .len = 1 };
    try std.testing.expectError(error.InvalidInferenceNumericResult, (inference_bridge.NumericResult{ .kind = .scores, .rows = @ptrCast(&invalid_row), .len = 1 }).copyRows(alloc));
}

pub fn linkedInferenceRegisterRoutesOn(handle: *anyopaque, server: *httpx.Server) !void {
    return linkedInferenceRegisterRoutesOnExcept(handle, server, &.{});
}

pub fn linkedInferenceRegisterRoutesOnExcept(handle: *anyopaque, server: *httpx.Server, excluded: []const []const u8) !void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    if (state.worker != null) {
        var entries: ?[*]const inference_bridge.RouteManifestEntry = null;
        var length: usize = 0;
        try linkedInferenceRouteManifest(&.{ .abi_version = inference_bridge.abi_version, .handle = handle, .out_entries = &entries, .out_len = &length });
        for (state.route_manifest.items) |entry| {
            if (excludedRoute(entry.path.slice(), excluded)) continue;
            const method: httpx.Method = switch (entry.method) {
                .get => .GET,
                .post => .POST,
                .put => .PUT,
                .delete => .DELETE,
                .patch => .PATCH,
            };
            if (entry.request_body == .streaming_raw) {
                try server.routeStreamingRawWithData(method, entry.path.slice(), localInferenceHttpHandler, entry.route_handle);
            } else {
                try server.routeWithData(method, entry.path.slice(), localInferenceHttpHandler, entry.route_handle);
            }
        }
        return;
    }
    var registrar = DirectServer{ .owner = state, .server = server, .excluded = excluded };
    try state.node.registerRoutesOn(inference.server.public_api_prefix, &registrar);
    try state.node.registerAiRoutesOn(inference.server.ai_api_prefix, &registrar);
}

pub fn linkedInferenceRouteManifest(context: *const inference_bridge.RouteManifestContext) !void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(context.handle));
    platform_sync.lockYielding(&state.route_manifest_mutex);
    defer state.route_manifest_mutex.unlock();
    if (!state.route_manifest_ready) {
        const routes_start = state.routes.items.len;
        const manifest_start = state.route_manifest.items.len;
        var manifest = ManifestServer{ .owner = state };
        state.node.registerRoutesOn(inference.server.public_api_prefix, &manifest) catch |err| {
            rollbackRouteManifest(state, routes_start, manifest_start);
            return err;
        };
        state.node.registerAiRoutesOn(inference.server.ai_api_prefix, &manifest) catch |err| {
            rollbackRouteManifest(state, routes_start, manifest_start);
            return err;
        };
        state.route_manifest_ready = true;
    }
    context.out_entries.* = if (state.route_manifest.items.len == 0) null else state.route_manifest.items.ptr;
    context.out_len.* = state.route_manifest.items.len;
}

fn rollbackRouteManifest(state: *LinkedInferenceState, routes_start: usize, manifest_start: usize) void {
    for (state.routes.items[routes_start..]) |route| state.alloc.destroy(route);
    state.routes.shrinkRetainingCapacity(routes_start);
    state.route_manifest.shrinkRetainingCapacity(manifest_start);
    state.route_validator.deinit();
    state.route_validator = httpx.Router.init(state.alloc);
}

const ManifestServer = struct {
    owner: *LinkedInferenceState,

    fn register(self: *const ManifestServer, method: http_abi.HttpMethod, comptime path: []const u8, handler: httpx.Handler) !void {
        const metadata = routeMetadata(method, path);
        self.owner.route_validator.add(switch (method) {
            .get => .GET,
            .post => .POST,
            .put => .PUT,
            .delete => .DELETE,
            .patch => .PATCH,
        }, path, handler) catch |err| {
            std.log.err("linked inference route manifest rejected method={s} path={s} err={}", .{
                @tagName(method),
                path,
                err,
            });
            return err;
        };
        const route = try self.owner.alloc.create(RouteState);
        errdefer self.owner.alloc.destroy(route);
        route.* = .{ .owner = self.owner, .handler = handler, .path = path };
        try self.owner.routes.append(self.owner.alloc, route);
        errdefer _ = self.owner.routes.pop();
        try self.owner.route_manifest.append(self.owner.alloc, .{
            .route_handle = route,
            .method = method,
            .path = http_abi.Bytes.init(path),
            .request_body = metadata.request_body,
            .streaming_response = @intFromBool(metadata.streaming_response),
        });
    }

    pub fn get(self: *const ManifestServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.get, path, handler);
    }

    pub fn post(self: *const ManifestServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.post, path, handler);
    }

    pub fn put(self: *const ManifestServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.put, path, handler);
    }

    pub fn delete(self: *const ManifestServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.delete, path, handler);
    }

    pub fn patch(self: *const ManifestServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.patch, path, handler);
    }
};

const RouteMetadata = struct {
    request_body: http_abi.RequestBodyMode,
    streaming_response: bool,
};

fn routeMetadata(method: http_abi.HttpMethod, path: []const u8) RouteMetadata {
    if (method == .post and (std.mem.endsWith(u8, path, "/read/execute") or std.mem.endsWith(u8, path, "/extract/execute"))) return .{ .request_body = .streaming_raw, .streaming_response = true };
    if (method == .post and std.mem.endsWith(u8, path, "/stream") and std.mem.indexOf(u8, path, "/transcription/sessions/") != null) return .{ .request_body = .streaming_raw, .streaming_response = true };
    const method_name = switch (method) {
        .get => "GET",
        .post => "POST",
        .put => "PUT",
        .delete => "DELETE",
        .patch => "PATCH",
    };
    const relative_path = if (std.mem.startsWith(u8, path, inference.server.public_api_prefix))
        path[inference.server.public_api_prefix.len..]
    else if (std.mem.startsWith(u8, path, inference.server.ai_api_prefix))
        path[inference.server.ai_api_prefix.len..]
    else
        path;
    for (inference_api.server.routes) |route| {
        if (std.mem.eql(u8, route.method, method_name) and routeTemplateMatches(route.path, relative_path)) {
            return .{
                .request_body = switch (route.request_body) {
                    .none => .none,
                    .buffered => .buffered,
                },
                .streaming_response = route.streaming_response,
            };
        }
    }
    return .{
        .request_body = if (method == .get) .none else .buffered,
        .streaming_response = false,
    };
}

/// The generated route table keeps OpenAPI templates (`/x/{id}`) while the
/// router registers httpx patterns (`/x/:id`). Compare segment by segment so
/// path-parameter routes keep their declared body and streaming modes.
fn routeTemplateMatches(template: []const u8, registered: []const u8) bool {
    var template_segments = std.mem.splitScalar(u8, template, '/');
    var registered_segments = std.mem.splitScalar(u8, registered, '/');
    while (true) {
        const expected = template_segments.next();
        const actual = registered_segments.next();
        if (expected == null or actual == null) return expected == null and actual == null;
        const t = expected.?;
        const r = actual.?;
        const t_is_param = t.len >= 2 and t[0] == '{' and t[t.len - 1] == '}';
        const r_is_param = r.len >= 1 and r[0] == ':';
        if (t_is_param and r_is_param) {
            if (!std.mem.eql(u8, t[1 .. t.len - 1], r[1..])) return false;
            continue;
        }
        if (!std.mem.eql(u8, t, r)) return false;
    }
}

test "document execution manifests retain raw duplex body mode" {
    for ([_][]const u8{ "/ai/v1/read/execute", "/ai/v1/extract/execute", "/api/v1/read/execute" }) |path| {
        const metadata = routeMetadata(.post, path);
        try std.testing.expectEqual(http_abi.RequestBodyMode.streaming_raw, metadata.request_body);
        try std.testing.expect(metadata.streaming_response);
    }
}

test "route templates match registered path-parameter patterns" {
    try std.testing.expect(routeTemplateMatches("/read", "/read"));
    try std.testing.expect(routeTemplateMatches("/transcription/sessions/{session_id}/audio", "/transcription/sessions/:session_id/audio"));
    try std.testing.expect(!routeTemplateMatches("/transcription/sessions/{session_id}", "/transcription/sessions/:other"));
    try std.testing.expect(!routeTemplateMatches("/transcription/sessions/{session_id}", "/transcription/sessions"));
    try std.testing.expect(!routeTemplateMatches("/a", "/a/b"));
    const metadata = routeMetadata(.post, inference.server.ai_api_prefix ++ "/transcription/sessions/:session_id/audio");
    try std.testing.expectEqual(http_abi.RequestBodyMode.buffered, metadata.request_body);
    try std.testing.expect(!metadata.streaming_response);
    const dictate = routeMetadata(.post, inference.server.ai_api_prefix ++ "/dictate");
    try std.testing.expect(dictate.streaming_response);
    const status = routeMetadata(.get, inference.server.ai_api_prefix ++ "/transcription/sessions/:session_id");
    try std.testing.expectEqual(http_abi.RequestBodyMode.none, status.request_body);
}

fn excludedRoute(path: []const u8, excluded: []const []const u8) bool {
    for (excluded) |entry| if (std.mem.eql(u8, path, entry)) return true;
    return false;
}

const DirectServer = struct {
    excluded: []const []const u8 = &.{},
    owner: *LinkedInferenceState,
    server: *httpx.Server,

    fn register(self: *const DirectServer, method: http_abi.HttpMethod, comptime path: []const u8, handler: httpx.Handler) !void {
        if (excludedRoute(path, self.excluded)) return;
        const route = try self.owner.alloc.create(RouteState);
        errdefer self.owner.alloc.destroy(route);
        route.* = .{ .owner = self.owner, .handler = handler };
        try self.owner.routes.append(self.owner.alloc, route);
        errdefer _ = self.owner.routes.pop();
        const http_method: httpx.Method = switch (method) {
            .get => .GET,
            .post => .POST,
            .put => .PUT,
            .delete => .DELETE,
            .patch => .PATCH,
        };
        if (routeMetadata(method, path).request_body == .streaming_raw) {
            try self.server.routeStreamingRawWithData(http_method, path, localInferenceHttpHandler, route);
        } else {
            try self.server.routeWithData(http_method, path, localInferenceHttpHandler, route);
        }
    }

    pub fn get(self: *const DirectServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.get, path, handler);
    }

    pub fn post(self: *const DirectServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.post, path, handler);
    }

    pub fn put(self: *const DirectServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.put, path, handler);
    }

    pub fn delete(self: *const DirectServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.delete, path, handler);
    }

    pub fn patch(self: *const DirectServer, comptime path: []const u8, handler: httpx.Handler) !void {
        try self.register(.patch, path, handler);
    }
};

fn localInferenceHttpHandler(context: *httpx.Context) anyerror!httpx.Response {
    const route: *RouteState = @ptrCast(@alignCast(context.route_data orelse return error.InferenceRouteUnavailable));
    if (route.owner.worker != null) {
        var arena = std.heap.ArenaAllocator.init(context.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();
        const headers = try alloc.alloc(http_abi.HeaderView, context.request.headers.iterator().len);
        for (context.request.headers.iterator(), headers) |header, *out| out.* = .{ .name = .init(header.name), .value = .init(header.value) };
        const params = try alloc.alloc(http_abi.RouteParamView, context.params.len);
        for (context.params, params) |param, *out| out.* = .{ .name = .init(param.name), .value = .init(param.value) };
        const request: http_abi.HttpRequestView = .{
            .method = switch (context.request.method) {
                .GET => .get,
                .POST => .post,
                .PUT => .put,
                .DELETE => .delete,
                .PATCH => .patch,
                else => return error.UnsupportedOperation,
            },
            .path = .init(context.request.uri.path),
            .query = .init(context.request.uri.query),
            .headers_ptr = headers.ptr,
            .headers_len = headers.len,
            .params_ptr = params.ptr,
            .params_len = params.len,
            .body = .init(context.request.body),
        };
        var transport = runtime_http_bridge.Outbound{ .context = context };
        var response_handle: ?*anyopaque = null;
        var response_view: http_abi.HttpResponseView = undefined;
        try linkedInferenceHandleHttp(&.{
            .abi_version = inference_bridge.abi_version,
            .route_handle = route,
            .request = &request,
            .cancellation = transport.cancellation(),
            .body_source = transport.bodySource(),
            .stream = transport.stream(),
            .out_response_handle = &response_handle,
            .out_response = &response_view,
        });
        const response: *HttpResponseState = @ptrCast(@alignCast(response_handle.?));
        defer response.alloc.destroy(response);
        defer response.alloc.free(response.header_views);
        return response.response;
    }
    const owned_security = try route.owner.content_security_source.copy(context.allocator);
    defer if (owned_security) |bytes| context.allocator.free(bytes);
    var security_json = owned_security;
    if (security_json) |*bytes| try context.setData("antfly.content_security_json", @ptrCast(bytes), null);
    defer if (security_json != null) {
        if (context.data) |*data| _ = data.remove("antfly.content_security_json");
    };
    return route.handler.invoke(context);
}

pub fn linkedInferenceHandleHttp(context: *const inference_bridge.HttpHandleContext) !void {
    const route: *RouteState = @ptrCast(@alignCast(context.route_handle));
    const state = route.owner;
    const alloc = state.alloc;
    const request = context.request;
    const query = request.query.slice();
    const target = if (query) |value|
        try std.fmt.allocPrint(alloc, "{s}?{s}", .{ request.path.slice(), value })
    else
        try alloc.dupe(u8, request.path.slice());
    defer alloc.free(target);

    var http_request = try httpx.Request.init(alloc, switch (request.method) {
        .get => .GET,
        .post => .POST,
        .put => .PUT,
        .delete => .DELETE,
        .patch => .PATCH,
    }, target);
    defer http_request.deinit();
    const input_headers = if (request.headers_ptr) |ptr| ptr[0..request.headers_len] else &.{};
    for (input_headers) |header| try http_request.headers.append(header.name.slice(), header.value.slice());
    http_request.body = request.body.slice();

    const input_params = if (request.params_ptr) |ptr| ptr[0..request.params_len] else &.{};
    const params = try alloc.alloc(httpx.RouteParam, input_params.len);
    defer alloc.free(params);
    for (input_params, 0..) |param, i| {
        params[i] = .{ .name = param.name.slice(), .value = param.value.slice() };
    }

    var http_context = httpx.Context.init(alloc, state.io, &http_request);
    defer http_context.deinit();
    http_context.params = params;
    const owned_security = if (context.content_security_json.slice() == null and state.worker == null) try state.content_security_source.copy(alloc) else null;
    defer if (owned_security) |bytes| alloc.free(bytes);
    var security_json = context.content_security_json.slice() orelse owned_security;
    if (security_json) |*bytes| try http_context.setData("antfly.content_security_json", @ptrCast(@constCast(bytes)), null);
    if (context.document_store.configured()) try http_context.setData("antfly.document_store", @ptrCast(@constCast(&context.document_store)), null);
    runtime_http_bridge.installInbound(&http_context, &context.cancellation, &context.body_source, &context.stream);
    var response = if (state.worker) |worker| remote: {
        // Preserve admission-before-upload, including lazy streaming bodies.
        const admitted = request.method != .get;
        if (admitted and !state.node.tryAcquireRequestSlot()) {
            var overloaded = httpx.Response.init(alloc, 503);
            errdefer overloaded.deinit();
            try overloaded.headers.append("content-type", "application/json");
            try overloaded.headers.append("retry-after", "1");
            overloaded.body = "{\"error\":\"inference request capacity exceeded\"}";
            break :remote overloaded;
        }
        defer if (admitted) state.node.releaseRequestSlot();
        break :remote try worker_runtime.invokeHttp(worker, route.path, context);
    } else try route.handler.invoke(&http_context);
    errdefer response.deinit();

    const response_state = try alloc.create(HttpResponseState);
    errdefer alloc.destroy(response_state);
    const response_headers = response.headers.iterator();
    const header_views = try alloc.alloc(http_abi.HeaderView, response_headers.len);
    errdefer alloc.free(header_views);
    for (response_headers, 0..) |header, i| {
        header_views[i] = .{
            .name = http_abi.Bytes.init(header.name),
            .value = http_abi.Bytes.init(header.value),
        };
    }
    response_state.* = .{ .alloc = alloc, .response = response, .header_views = header_views };
    context.out_response_handle.* = response_state;
    context.out_response.* = .{
        .status = response.status.code,
        .content_type = http_abi.OptionalBytes.init(response.contentType()),
        .headers_ptr = if (header_views.len == 0) null else header_views.ptr,
        .headers_len = header_views.len,
        .body = http_abi.Bytes.init(response.body orelse ""),
    };
}

pub fn linkedInferenceDestroyHttpResponse(handle: *anyopaque) void {
    const state: *HttpResponseState = @ptrCast(@alignCast(handle));
    const alloc = state.alloc;
    state.response.deinit();
    alloc.free(state.header_views);
    alloc.destroy(state);
}

pub fn linkedInferenceTryAcquireRequest(handle: *anyopaque) bool {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    return state.node.tryAcquireRequestSlot();
}

pub fn linkedInferenceReleaseRequest(handle: *anyopaque) void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    state.node.releaseRequestSlot();
}

pub fn linkedInferenceRequestAdmissionStats(handle: *anyopaque) inference_bridge.RequestAdmissionStats {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    const stats = state.node.inference_admission.stats();
    return .{
        .capacity = stats.capacity_requests,
        .in_flight = stats.in_flight_requests,
        .peak_in_flight = stats.peak_in_flight_requests,
        .rejected_total = stats.rejected_requests_total,
    };
}

pub fn linkedInferenceMemoryAdmissionStats(handle: *anyopaque) !inference_bridge.MemoryAdmissionStats {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    // A proxy's empty controller cannot describe the child's memory pressure.
    if (state.worker != null) return error.UnsupportedOperation;
    const diagnostic = state.node.model_manager.memoryAdmissionDiagnostic();
    return .{
        .pressure = std.meta.stringToEnum(@FieldType(inference_bridge.MemoryAdmissionStats, "pressure"), diagnostic.pressure) orelse .unknown,
        .denied_count = diagnostic.denied_count,
        .last_denied_ns = diagnostic.last_denied_ns,
        .request_count = diagnostic.request_count,
        .requested_host_bytes = diagnostic.requested_host_bytes,
        .requested_backend_bytes = diagnostic.requested_backend_bytes,
        .requested_kv_bytes = diagnostic.requested_kv_bytes,
        .requested_scratch_bytes = diagnostic.requested_scratch_bytes,
        .admitted_host_bytes = diagnostic.admitted_host_bytes,
        .admitted_backend_bytes = diagnostic.admitted_backend_bytes,
        .host_limit_bytes = diagnostic.host_limit_bytes,
        .backend_limit_bytes = diagnostic.backend_limit_bytes,
        .combined_limit_bytes = diagnostic.combined_limit_bytes,
        .available_memory_bytes = diagnostic.available_memory_bytes,
    };
}

pub fn linkedInferenceDestroy(handle: *anyopaque) void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    const alloc = state.alloc;
    if (state.worker) |worker| worker.deinit();
    state.node.detachPromptCacheResourceUsageObserver();
    state.node.deinit();
    if (state.resource_budget_context) |context| context.release();
    state.resource_budget_context = null;
    for (state.routes.items) |route| alloc.destroy(route);
    state.routes.deinit(alloc);
    state.route_manifest.deinit(alloc);
    state.route_validator.deinit();
    state.warm_models.deinit(alloc);
    if (state.content_security) |*parsed| parsed.deinit();
    if (state.s3_credentials) |*parsed| parsed.deinit();
    state.runtime_config.deinit();
    if (state.owned_models_dir) |path| alloc.free(path);
    if (state.owned_ml_dir) |path| alloc.free(path);
    alloc.destroy(state);
}

fn promptCacheResourceUsageObserver(state: *LinkedInferenceState) inference.runtime.kv.prompt_cache.ResourceUsageObserver {
    return .{
        .context = state,
        .update = observePromptCacheResourceUsage,
    };
}

fn inferenceAdmissionResourceBudget(
    context: *LinkedResourceBudgetContext,
) inference.runtime.tier.memory.AdmissionResourceBudget {
    return .{
        .context = context,
        .retain_context = retainLinkedResourceBudgetContext,
        .release_context = releaseLinkedResourceBudgetContext,
        .try_reserve = reserveInferenceAdmissionResources,
        .retain = retainInferenceAdmissionResources,
        .release = releaseInferenceAdmissionResources,
    };
}

fn retainLinkedResourceBudgetContext(context: *anyopaque) bool {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    return resource_context.retain();
}

fn releaseLinkedResourceBudgetContext(context: *anyopaque) void {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    resource_context.release();
}

fn bridgeAdmissionAmounts(
    amounts: inference.runtime.tier.memory.AdmissionAmounts,
) inference_bridge.AdmissionAmounts {
    return .{
        .host_weight_bytes = amounts.host_weight_bytes,
        .backend_weight_bytes = amounts.backend_weight_bytes,
        .host_kv_bytes = amounts.host_kv_bytes,
        .backend_kv_bytes = amounts.backend_kv_bytes,
        .host_scratch_bytes = amounts.host_scratch_bytes,
        .backend_scratch_bytes = amounts.backend_scratch_bytes,
    };
}

fn reserveInferenceAdmissionResources(
    context: *anyopaque,
    amounts: inference.runtime.tier.memory.AdmissionAmounts,
) inference.runtime.tier.memory.AdmissionResourceError!usize {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    const budget = &resource_context.budget;
    const bridged = bridgeAdmissionAmounts(amounts);
    var lease: usize = 0;
    const status = budget.reserve_admission(budget.context, &bridged, &lease);
    if (status.isOk()) {
        if (lease == 0) return error.ResourceLimitExceeded;
        return lease;
    }
    const err = inference_bridge.errorFromStatus(status);
    if (err == error.ResourceTemporarilyUnavailable) return error.ResourceTemporarilyUnavailable;
    return error.ResourceLimitExceeded;
}

fn retainInferenceAdmissionResources(
    context: *anyopaque,
    lease: usize,
    retained: inference.runtime.tier.memory.AdmissionAmounts,
) inference.runtime.tier.memory.AdmissionResourceError!void {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    const budget = &resource_context.budget;
    const bridged = bridgeAdmissionAmounts(retained);
    const status = budget.retain_admission(budget.context, lease, &bridged);
    if (status.isOk()) return;
    const err = inference_bridge.errorFromStatus(status);
    if (err == error.ResourceTemporarilyUnavailable) return error.ResourceTemporarilyUnavailable;
    return error.ResourceLimitExceeded;
}

fn releaseInferenceAdmissionResources(
    context: *anyopaque,
    lease: usize,
) void {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    const budget = &resource_context.budget;
    budget.release_admission(budget.context, lease);
}

fn observePromptCacheResourceUsage(context: *anyopaque, current: *u64, next: u64) void {
    const state: *LinkedInferenceState = @ptrCast(@alignCast(context));
    const resource_context = state.resource_budget_context orelse return;
    const budget = &resource_context.budget;
    if (budget.observe_prompt_cache(
        budget.context,
        @intFromPtr(current),
        current.*,
        next,
    ) != 0)
        current.* = next;
}

test "standalone prompt cache detaches resource observer before owner teardown" {
    const Observer = struct {
        alive: bool = true,
        callbacks_after_teardown: usize = 0,

        fn update(context: *anyopaque, current: *u64, next: u64) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            if (!self.alive) self.callbacks_after_teardown += 1;
            current.* = next;
        }
    };

    var observer = Observer{};
    var cache = inference.runtime.kv.prompt_cache.PromptPrefixCache.init(std.testing.allocator);
    cache.configure(.{
        .enabled = true,
        .mode = .simple,
        .min_tokens = 2,
        .max_bytes = 1 << 20,
        .resource_usage_observer = .{
            .context = &observer,
            .update = Observer.update,
        },
    });
    const pool_id = (try cache.ensurePool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 2,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 2,
    })).?;
    const sequence_id = try cache.manager.attachSequence(pool_id);
    try cache.manager.appendTokens(sequence_id, 2);
    try cache.storeFromSequence("shutdown", &.{ 1, 2 }, sequence_id);

    cache.detachResourceUsageObserver();
    observer.alive = false;
    cache.deinit();
    try std.testing.expectEqual(@as(usize, 0), observer.callbacks_after_teardown);
}

fn tokenizerCacheResourceBudget(
    context: *LinkedResourceBudgetContext,
) inference.hf_tokenizer.HfTokenizer.BpeCacheResourceBudget {
    return .{
        .context = context,
        .retain_context = retainLinkedResourceBudgetContext,
        .release_context = releaseLinkedResourceBudgetContext,
        .observe = observeTokenizerCacheBytes,
    };
}

fn observeTokenizerCacheBytes(
    context: *anyopaque,
    observer_id: usize,
    previous: usize,
    next: usize,
) bool {
    const resource_context: *LinkedResourceBudgetContext = @ptrCast(@alignCast(context));
    const budget = &resource_context.budget;
    return budget.observe_tokenizer_cache(
        budget.context,
        observer_id,
        @intCast(previous),
        @intCast(next),
    ) != 0;
}

fn localAntflyEmbedDenseTexts(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    texts: []const []const u8,
) anyerror![][]f32 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.embedDenseTextsDirect(alloc, model, texts);
}

const LocalInferenceControlAdapter = struct {
    context: request_types.EmbeddingRequestContext,

    fn check(raw: ?*anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        try self.context.check();
    }

    fn update(raw: ?*anyopaque, progress: inference.execution_control.Progress) void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        const sink = self.context.request.progress orelse return;
        const phase = std.enums.fromInt(
            execution_context.Phase,
            @backingInt(progress.phase),
        ) orelse return;
        sink.update(.{
            .phase = phase,
            .completed = progress.completed,
            .total = progress.total,
            .model = progress.model,
            .backend = progress.backend,
            .deadline_ns = self.context.request.deadline_ns,
        });
    }

    fn control(self: *@This()) inference.InferenceExecutionControl {
        return .{
            .deadline_ns = self.context.request.deadline_ns,
            .ptr = self,
            .check_fn = check,
            .progress = if (self.context.request.progress != null)
                .{ .ptr = self, .update_fn = update }
            else
                null,
        };
    }
};

fn localAntflyEmbedDenseTextsWithContext(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    texts: []const []const u8,
    context: request_types.EmbeddingRequestContext,
) anyerror![][]f32 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    var adapter = LocalInferenceControlAdapter{ .context = context };
    const result = try node.embedDenseTextsDirectWithExecutionControlAndTaskRevision(
        alloc,
        context.request.io,
        adapter.control(),
        model,
        texts,
        context.task_type.canonical(),
        context.instruction,
        context.model_revision,
    );
    errdefer {
        for (result) |vector| alloc.free(vector);
        alloc.free(result);
    }
    try node.applyDenseEmbeddingDimensions(alloc, context.request.io, model, result, context.dimensions);
    return result;
}

fn localAntflyEmbedDensePartsWithExecutionContext(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    parts: []const template_content.ContentPart,
    grouped: bool,
    expected_revision: ?[32]u8,
    io: std.Io,
    control: inference.InferenceExecutionControl,
    task_type: ?[]const u8,
    instruction: ?[]const u8,
) anyerror![][]f32 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    const capabilities = try localModelCapabilities(node, io, model, .embed);
    var shape = inference_work.InvocationShape{ .item_count = if (grouped) 1 else parts.len };
    for (parts) |part| switch (part) {
        .text => |text| {
            shape.modalities.text = true;
            shape.text_bytes = std.math.add(usize, shape.text_bytes, text.len) catch
                return error.InferenceTextBytesExceeded;
            shape.max_text_bytes_per_item = @max(shape.max_text_bytes_per_item, text.len);
            try capabilities.validateMimeType("text/plain");
        },
        .media_url => |url| {
            shape.modalities.image = true;
            shape.max_media_parts_per_item = @max(shape.max_media_parts_per_item, 1);
            if (try inference_work.parseInlineDataUri(url)) |_| {
                const next_encoded = std.math.add(usize, shape.encoded_media_bytes, url.len) catch
                    return error.InferenceEncodedBytesExceeded;
                if (capabilities.batch.max_encoded_media_bytes) |limit| {
                    if (next_encoded > limit) return error.InferenceEncodedBytesExceeded;
                }
                var decoded = try inference_work.decodeInlineDataUriAlloc(alloc, url);
                defer decoded.deinit(alloc);
                try capabilities.validateMimeType(decoded.mime_type);
                shape.encoded_media_bytes = next_encoded;
                const pixels = try inference_work.encodedImagePixels(decoded.mime_type, decoded.data);
                shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
        },
        .binary => |media| {
            try capabilities.validateMimeType(media.mime_type);
            const is_image = mimeEssenceStartsWith(media.mime_type, "image/");
            if (is_image) {
                shape.modalities.image = true;
            } else if (mimeEssenceStartsWith(media.mime_type, "audio/")) {
                shape.modalities.audio = true;
            } else if (mimeEssencesEqual(media.mime_type, "application/pdf")) {
                shape.modalities.document = true;
            } else if (mimeEssencesEqual(media.mime_type, "text/plain")) {
                shape.modalities.text = true;
            } else return error.UnsupportedInferenceMimeType;
            shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, media.data.len) catch
                return error.InferenceEncodedBytesExceeded;
            if (is_image) {
                const pixels = try inference_work.encodedImagePixels(media.mime_type, media.data);
                shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
            shape.max_media_parts_per_item = @max(shape.max_media_parts_per_item, 1);
        },
    };
    if (grouped) {
        shape.max_text_bytes_per_item = shape.text_bytes;
        var media_count: usize = 0;
        for (parts) |part| if (part != .text) {
            media_count += 1;
        };
        shape.max_media_parts_per_item = media_count;
    }
    try capabilities.validateInvocation(.embed, shape);
    var direct = try LocalDenseParts.init(alloc, parts, grouped);
    defer direct.deinit(alloc);
    return try node.embedDensePartsDirectWithExecutionControlAndTaskRevision(
        alloc,
        io,
        control,
        model,
        direct.inputs(),
        task_type,
        instruction,
        expected_revision,
    );
}

// Own only descriptors; encoded media remains borrowed across the ABI call.
// A group is one model input, whereas an item batch retains its full row count.
const LocalDenseParts = struct {
    parts: []inference.server.Node.DirectDenseEmbedPart,
    group: [1]inference.server.Node.DirectDenseEmbedPart,
    grouped: bool,

    fn init(a: std.mem.Allocator, parts: []const template_content.ContentPart, grouped: bool) !LocalDenseParts {
        const direct = try localAntflyDirectDenseParts(a, parts);
        return .{ .parts = direct, .group = .{.{ .content = direct }}, .grouped = grouped and direct.len > 1 };
    }
    fn inputs(self: *@This()) []const inference.server.Node.DirectDenseEmbedPart {
        return if (self.grouped) &self.group else self.parts;
    }
    fn deinit(self: *@This(), a: std.mem.Allocator) void {
        a.free(self.parts);
    }
};

test "linked embedding groups retain one ordered input and borrowed media" {
    const a = std.testing.allocator;
    const parts = [_]template_content.ContentPart{ .{ .text = "astronaut" }, .{ .binary = .{ .mime_type = "image/png", .data = "borrowed image" } } };
    var group = try LocalDenseParts.init(a, &parts, true);
    defer group.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), group.inputs().len);
    const children = group.inputs()[0].content;
    try std.testing.expectEqualStrings("astronaut", children[0].text);
    try std.testing.expect(children[1].media.data.ptr == parts[1].binary.data.ptr);
    var batch = try LocalDenseParts.init(a, &parts, false);
    defer batch.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), batch.inputs().len);
    // A single image retains compatibility with unimodal model executors.
    var single = try LocalDenseParts.init(a, parts[1..], true);
    defer single.deinit(a);
    try std.testing.expect(single.inputs()[0] == .media);
    var request = try std.json.parseFromSlice(ModelPartsRequest, a, "{\"model\":\"m\",\"parts\":[],\"grouped\":true,\"task_type\":\"RETRIEVAL_QUERY\"}", .{});
    defer request.deinit();
    try std.testing.expect(request.value.grouped);
    try std.testing.expectEqualStrings("RETRIEVAL_QUERY", request.value.task_type.?);
    // Production consumers and the host decoder share this schema. Preserve
    // an immutable generation through serialization, including binary refs.
    const Wire = @import("antfly_inference_embedding_wire");
    const expected: [32]u8 = @splat(11);
    const context = request_types.EmbeddingRequestContext{
        .request = .{ .io = std.testing.io, .deadline_ns = null },
        .task_type = .retrieval_document,
        .model_revision = expected,
    };
    const options = Wire.Options.fromEmbeddingContext("model", context, true);
    const metadata = try std.json.Stringify.valueAlloc(a, Wire.Request(template_content.ContentPart).init(options, &.{ .{ .text = "astronaut" }, .{ .binary = .{ .mime_type = "image/png", .data = &.{} } } }, 1), .{});
    defer a.free(metadata);
    var recovered = try std.json.parseFromSlice(ModelPartsRequest, a, metadata, .{});
    defer recovered.deinit();
    try std.testing.expectEqual(expected, recovered.value.model_revision.?);
    try std.testing.expectEqual(@as(usize, 2), recovered.value.parts.len);
    try std.testing.expect(recovered.value.grouped);
    try std.testing.expectEqual(@as(usize, 1), recovered.value.attachment_count);
}

pub fn localAntflyDirectDenseParts(
    alloc: std.mem.Allocator,
    parts: []const template_content.ContentPart,
) ![]inference.server.Node.DirectDenseEmbedPart {
    const out = try alloc.alloc(inference.server.Node.DirectDenseEmbedPart, parts.len);
    for (parts, out) |part, *direct| direct.* = switch (part) {
        .text => |text| .{ .text = text },
        .media_url => |url| .{ .image_url = url },
        .binary => |media| .{ .media = .{
            .mime_type = media.mime_type,
            .data = media.data,
        } },
    };
    return out;
}

fn localAntflyEmbedDensePartsWithContext(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    parts: []const template_content.ContentPart,
    context: request_types.EmbeddingRequestContext,
) anyerror![][]f32 {
    var adapter = LocalInferenceControlAdapter{ .context = context };
    const result = try localAntflyEmbedDensePartsWithExecutionContext(
        ptr,
        alloc,
        model,
        parts,
        false,
        context.model_revision,
        context.request.io,
        adapter.control(),
        context.task_type.canonical(),
        context.instruction,
    );
    errdefer {
        for (result) |vector| alloc.free(vector);
        alloc.free(result);
    }
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    try node.applyDenseEmbeddingDimensions(alloc, context.request.io, model, result, context.dimensions);
    return result;
}

fn localAntflyEmbedSparseTexts(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    texts: []const []const u8,
) anyerror![]sparse_embedding.SparseEmbedding {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    const sparse = try node.embedSparseTextsDirect(alloc, model, texts);
    errdefer {
        for (sparse) |*item| item.deinit(alloc);
        alloc.free(sparse);
    }
    const out = try alloc.alloc(sparse_embedding.SparseEmbedding, sparse.len);
    errdefer alloc.free(out);
    for (sparse, 0..) |item, i| {
        out[i] = .{
            .indices = item.indices,
            .values = item.values,
        };
    }
    alloc.free(sparse);
    return out;
}

fn localAntflyRerankTexts(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    query: []const u8,
    documents: []const []const u8,
) anyerror![]f32 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.rerankTextsDirect(alloc, model, query, documents);
}

fn localAntflyGenerateText(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    roles: []const []const u8,
    contents: []const []const u8,
) anyerror![]u8 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.generateTextDirect(alloc, model, roles, contents);
}

fn localAntflyGenerateMessages(
    ptr: *anyopaque,
    io: std.Io,
    alloc: std.mem.Allocator,
    model: []const u8,
    messages: []const inference_types.ChatMessage,
    options: inference_types.GenerationOptions,
    control: inference.InferenceExecutionControl,
) anyerror![]u8 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    if (messages.len == 0) return error.InvalidGenerationRequest;
    const capabilities = try localModelCapabilities(node, io, model, .generate);
    const preflight = try preflightLocalGenerateMessagesInternal(messages, null, capabilities);
    try validateLocalGenerateCapabilities(
        capabilities,
        preflight,
        0,
        std.math.cast(usize, options.max_tokens) orelse return error.InvalidGeneratorConfig,
    );
    var admission = try node.beginDirectGenerateAdmission(preflight, options.max_tokens);
    admission.execution_control = control;
    defer admission.deinit();

    var converted = try convertLocalGenerateMessages(alloc, messages, preflight.decoded_media_bytes);
    defer converted.deinit(alloc);
    try validateLocalGenerateCapabilities(
        capabilities,
        preflight,
        try localGenerateDecodedPixels(converted.messages),
        std.math.cast(usize, options.max_tokens) orelse return error.InvalidGeneratorConfig,
    );
    const outcome = try node.generateMessagesDirectAdmittedForProvider(
        alloc,
        model,
        converted.messages,
        &admission,
    );
    return try providerGenerationContent(outcome);
}

fn localAntflyGenerateMessagesWithAttachments(
    ptr: *anyopaque,
    io: std.Io,
    alloc: std.mem.Allocator,
    model: []const u8,
    messages: []const inference_types.ChatMessage,
    attachments: []const inference_work.Attachment,
) anyerror![]u8 {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    if (messages.len == 0) return error.InvalidGenerationRequest;
    const capabilities = try localModelCapabilities(node, io, model, .generate);
    const preflight = try preflightLocalGenerateMessagesInternal(messages, attachments, capabilities);
    try validateLocalGenerateCapabilities(capabilities, preflight, 0, 256);
    var admission = try node.beginDirectGenerateAdmission(preflight, 256);
    defer admission.deinit();

    var converted = try convertLocalGenerateMessagesInternal(alloc, messages, preflight.decoded_media_bytes, attachments);
    defer converted.deinit(alloc);
    try validateLocalGenerateCapabilities(
        capabilities,
        preflight,
        try localGenerateDecodedPixels(converted.messages),
        256,
    );
    return try node.generateMessagesDirectAdmitted(alloc, model, converted.messages, &admission);
}

fn validateLocalGenerateCapabilities(
    capabilities: inference_work.InferenceCapabilities,
    preflight: inference.server.Node.DirectGeneratePreflight,
    decoded_pixels: u64,
    requested_output_tokens: usize,
) !void {
    try capabilities.validateInvocation(.generate, .{
        .item_count = 1,
        .modalities = .{
            .text = preflight.text_bytes > 0,
            .image = preflight.image_count > 0,
            .audio = preflight.has_audio,
            .video = preflight.video_count > 0,
        },
        .encoded_media_bytes = preflight.encoded_media_bytes,
        .decoded_pixels = decoded_pixels,
        .max_media_parts_per_item = preflight.media_count,
        .text_bytes = preflight.text_bytes,
        .max_text_bytes_per_item = preflight.text_bytes,
        .requested_output_tokens_per_item = requested_output_tokens,
    });
}

fn localGenerateDecodedPixels(messages: []const inference.pipelines.GenerationMessage) !u64 {
    var decoded_pixels: u64 = 0;
    for (messages) |message| if (message.image_bytes) |images| {
        for (images) |image| {
            const info = inference.pipelines.image.inspectEncodedForInference(image, null) catch
                return error.InvalidInferenceMedia;
            decoded_pixels = std.math.add(u64, decoded_pixels, try info.pixels()) catch
                return error.InferenceDecodedPixelsExceeded;
        }
    };
    return decoded_pixels;
}

/// The provider ABI is an executor boundary, not a trusted shortcut around
/// model admission. Callers normally preflight through Runtime, but plugins and
/// future linked clients may invoke the stable ABI directly.
fn validateEncodedReadCapabilities(
    capabilities: inference_work.InferenceCapabilities,
    request: readers.EncodedRequest,
) !void {
    var encoded_media_bytes: usize = 0;
    var decoded_pixels: u64 = 0;
    for (request.images) |image| {
        try capabilities.validateMimeType(image.mime_type);
        const resident = try inference_work.AttachmentTransport.borrowed_binary.wireSize(
            image.bytes.len,
            image.mime_type.len,
        );
        encoded_media_bytes = std.math.add(usize, encoded_media_bytes, resident) catch
            return error.InferenceEncodedBytesExceeded;
        const pixels = try inference_work.encodedImagePixels(image.mime_type, image.bytes);
        decoded_pixels = std.math.add(u64, decoded_pixels, pixels) catch
            return error.InferenceDecodedPixelsExceeded;
    }
    const output_tokens: usize = if (request.max_tokens) |tokens|
        if (tokens > 0) std.math.cast(usize, tokens) orelse std.math.maxInt(usize) else 0
    else
        0;
    const prompt_bytes = if (request.prompt) |prompt| prompt.len else 0;
    try capabilities.validateInvocation(.read, .{
        .item_count = request.images.len,
        .modalities = if (request.images.len > 0) .{ .image = true } else .{},
        .encoded_media_bytes = encoded_media_bytes,
        .decoded_pixels = decoded_pixels,
        .max_media_parts_per_item = if (request.images.len > 0) 1 else 0,
        .text_bytes = prompt_bytes,
        .max_text_bytes_per_item = prompt_bytes,
        // Zero means unknown here. The linked reader owns the tokenizer and
        // enforces its exact, fully rendered prompt before model execution.
        .max_input_tokens_per_item = 0,
        .requested_output_tokens_per_item = output_tokens,
    });
}

test "encoded reader ABI enforces resolved model capabilities" {
    var bytes = @as([24]u8, @splat(0));
    @memcpy(bytes[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(bytes[12..16], "IHDR");
    std.mem.writeInt(u32, bytes[16..20], 2, .big);
    std.mem.writeInt(u32, bytes[20..24], 3, .big);
    const image = readers.EncodedImage{ .bytes = &bytes, .mime_type = "image/png" };
    const capabilities = inference_work.InferenceCapabilities{
        .task = .read,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .none,
            .preferred_items = 1,
            .max_items = 1,
            .max_encoded_media_bytes = bytes.len,
            .max_decoded_pixels = 6,
            .max_media_parts_per_item = 1,
        },
        .task_limits = .{ .max_output_tokens_per_item = 4 },
        .output = .read_result,
    };
    try validateEncodedReadCapabilities(capabilities, .{ .images = &.{image}, .max_tokens = 4 });
    try std.testing.expectError(
        error.InferenceBatchTooLarge,
        validateEncodedReadCapabilities(capabilities, .{ .images = &.{ image, image } }),
    );
    const oversized = bytes ++ [_]u8{0};
    try std.testing.expectError(
        error.InferenceEncodedBytesExceeded,
        validateEncodedReadCapabilities(capabilities, .{ .images = &.{.{ .bytes = &oversized, .mime_type = "image/png" }} }),
    );
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        validateEncodedReadCapabilities(capabilities, .{ .images = &.{.{ .bytes = &bytes, .mime_type = "image/jpeg" }} }),
    );
    try std.testing.expectError(
        error.InferenceOutputTokensExceeded,
        validateEncodedReadCapabilities(capabilities, .{ .images = &.{image}, .max_tokens = 5 }),
    );
    var too_many_pixels = bytes;
    std.mem.writeInt(u32, too_many_pixels[16..20], 3, .big);
    try std.testing.expectError(
        error.InferenceDecodedPixelsExceeded,
        validateEncodedReadCapabilities(capabilities, .{ .images = &.{.{ .bytes = &too_many_pixels, .mime_type = "image/png" }} }),
    );
}

fn validateLinkedTextInvocation(
    node: *inference.server.Node,
    io: std.Io,
    model: []const u8,
    task: inference_work.Task,
    items: []const []const u8,
    additional_text_bytes: usize,
    candidates: usize,
    schema_bytes: usize,
) !void {
    return validateLinkedTextInvocationInScope(
        node,
        io,
        model,
        task,
        null,
        items,
        additional_text_bytes,
        candidates,
        schema_bytes,
    );
}

fn validateLinkedTextInvocationInScope(
    node: *inference.server.Node,
    io: std.Io,
    model: []const u8,
    task: inference_work.Task,
    scope_override: ?[]const u8,
    items: []const []const u8,
    additional_text_bytes: usize,
    candidates: usize,
    schema_bytes: usize,
) !void {
    const capabilities = try localModelCapabilitiesInScope(node, io, model, task, scope_override);
    try capabilities.validateMimeType("text/plain");
    var shape = inference_work.InvocationShape{
        .item_count = if (task == .generate) 1 else switch (capabilities.result_cardinality) {
            .one_per_item => items.len,
            .one_per_request => 1,
        },
        .modalities = .{ .text = true },
        .text_bytes = additional_text_bytes,
        .max_text_bytes_per_item = additional_text_bytes,
        .max_candidates_per_request = candidates,
        .schema_bytes = schema_bytes,
    };
    for (items) |item| {
        shape.text_bytes = std.math.add(usize, shape.text_bytes, item.len) catch
            return error.InferenceTextBytesExceeded;
        shape.max_text_bytes_per_item = @max(shape.max_text_bytes_per_item, item.len);
    }
    try capabilities.validateInvocation(task, shape);
}

fn localModelCapabilities(
    node: *inference.server.Node,
    io: std.Io,
    model: []const u8,
    task: inference_work.Task,
) !inference_work.InferenceCapabilities {
    return localModelCapabilitiesInScope(node, io, model, task, null);
}

test "encoded reader ABI enforces resolved model capabilities for Qwen3-VL generator bundles" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(std.testing.io, "generators/owner/qwen");
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "generators/owner/qwen/config.json",
        .data = "{\"model_type\":\"qwen3_vl\"}",
    });
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "generators/owner/qwen/model_manifest.json",
        .data = "{\"type\":\"generator\",\"inputs\":[\"text\",\"image\"]}",
    });
    try tmp.dir.writeFile(std.testing.io, .{
        .sub_path = "generators/owner/qwen/antfly_inference_bundle.json",
        .data = "{\"family\":\"qwen3_vl_gguf_bundle/v1\",\"decoder\":\"config.json\",\"projector\":\"model_manifest.json\"}",
    });
    const models_root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(models_root);
    var node = try inference.server.Node.init(allocator, .{ .models_dir = models_root });
    defer node.deinit();
    const capabilities = try localModelCapabilities(&node, std.testing.io, "owner/qwen", .read);
    try std.testing.expect(capabilities.input_modalities.image);
    try std.testing.expectEqual(.serial_compatibility, capabilities.batch.mode);
    try std.testing.expectEqual(.read_result, capabilities.output);
    try std.testing.expect(capabilities.borrowed_attachments);
    try std.testing.expect(!capabilities.borrowed_rasters);
}

fn localModelCapabilitiesInScope(
    node: *inference.server.Node,
    io: std.Io,
    model: []const u8,
    task: inference_work.Task,
    scope_override: ?[]const u8,
) !inference_work.InferenceCapabilities {
    if (task == .chunk and
        (std.mem.eql(u8, model, "fixed") or
            std.mem.eql(u8, model, "fixed_bert") or
            std.mem.eql(u8, model, "fixed_bpe") or
            std.mem.eql(u8, model, "fixed-bert-tokenizer")))
    {
        var accepted_mime_types = inference_work.MimeTypes{
            .text_plain = true,
            .image_png = true,
            .image_jpeg = true,
            .image_webp = true,
            .audio_wav = true,
        };
        try accepted_mime_types.add("image/gif");
        return .{
            .task = .chunk,
            .input_modalities = .{ .text = true, .image = true, .audio = true },
            .accepted_mime_types = accepted_mime_types,
            .input_granularity = .item,
            .batch = .{
                .mode = .none,
                .preferred_items = 1,
                .max_items = 1,
                .max_encoded_media_bytes = inference.server.requestMediaMaxBytes(node),
                .max_decoded_pixels = inference.server.requestMediaMaxDecodedPixels(node, 1),
                .max_media_parts_per_item = 1,
            },
            .output = .chunks,
            .result_cardinality = .one_per_request,
            .prompt_policy = .model_default,
            .borrowed_attachments = true,
        };
    }
    if (task == .read or task == .extract) {
        if (try node.documentTaskLimits(node.allocator, model, task == .read)) |limits| {
            const mimes = inference_work.MimeTypes{ .text_plain = task == .extract, .image_png = task == .read, .image_jpeg = task == .read, .image_webp = task == .read, .application_pdf = false };
            return .{
                .task = task,
                .input_modalities = .{ .text = task == .extract, .image = task == .read, .document = false },
                .accepted_mime_types = mimes,
                .input_granularity = if (task == .read) .page else .item,
                .batch = .{
                    .mode = .serial_compatibility,
                    .preferred_items = 1,
                    .max_items = limits.max_sources,
                    .max_encoded_media_bytes = limits.max_source_bytes,
                    .max_decoded_pixels = @min(limits.max_total_pixels, inference.server.requestMediaMaxDecodedPixels(node, limits.max_sources)),
                    .max_media_parts_per_item = 1,
                },
                .output = if (task == .read) .read_result else .extraction,
                .prompt_policy = if (task == .read) .model_default else .structured_schema,
                .borrowed_attachments = task == .read,
            };
        }
    }
    const scope = scope_override orelse switch (task) {
        .read => "readers",
        .generate => "generators",
        .embed => "embedders",
        .rerank => "rerankers",
        .chunk => "chunkers",
        .extract => "extractors",
        .rewrite => "rewriters",
        .transcribe => "transcribers",
    };
    const selected = if (task == .read and scope_override == null) try node.resolveReadModelSelection(io, if (model.len > 0) model else null) else try node.resolveModelSelection(io, if (model.len > 0) model else null, scope);
    const model_path = selected.path;
    defer node.allocator.free(model_path);
    var manifest = try node.manifestForSelection(node.allocator, selected);
    defer manifest.deinit();

    var modalities = inference_work.Modalities{};
    for (manifest.inputs) |input| {
        if (std.mem.eql(u8, input, "text")) modalities.text = true;
        if (std.mem.eql(u8, input, "image")) modalities.image = true;
        if (std.mem.eql(u8, input, "audio")) modalities.audio = true;
        if (std.mem.eql(u8, input, "document") or std.mem.eql(u8, input, "pdf")) modalities.document = true;
    }
    // Older manifests may omit explicit inputs. Use resolved architecture
    // metadata, never the user-provided model name, for compatibility.
    if (@as(u8, @bitCast(modalities)) == 0) switch (task) {
        .read => {
            modalities.image = manifest.model_type != .transcriber;
            modalities.audio = manifest.model_type == .transcriber or (manifest.audio_model_path != null or manifest.audio_projection_path != null);
        },
        .generate => {
            modalities.text = true;
            modalities.image = manifest.gguf_projector_path != null;
        },
        .embed => {
            modalities.text = true;
            modalities.image = manifest.native_arch_hint == .clip;
            modalities.audio = manifest.native_arch_hint == .clap;
        },
        .rerank, .chunk, .rewrite => modalities.text = true,
        .extract => modalities.text = true,
        .transcribe => modalities.audio = true,
    };

    const executor_modalities = inference.server.resolvedExecutorModalities(
        @tagName(task),
        modalities.text,
        modalities.image,
        modalities.audio,
        modalities.document,
        inference.server.resolvedExecutorKind(@tagName(task), &manifest),
    );
    modalities = .{
        .text = executor_modalities.text,
        .image = executor_modalities.image,
        .audio = executor_modalities.audio,
        .document = executor_modalities.document,
    };

    const task_max_items = inference.server.resolvedTaskMaxItems(@tagName(task));
    const max_images = if (!modalities.image)
        0
    else if (task == .generate)
        std.math.mul(usize, task_max_items, inference.server.max_generate_media_parts_per_item) catch std.math.maxInt(usize)
    else
        task_max_items;
    const resolved_batch = try inference.server.resolveInferenceBatchCapabilities(
        @tagName(task),
        manifest.capabilities,
        inference.server.resolvedExecutorBatchImplementation(
            @tagName(task),
            inference.server.resolvedExecutorKind(@tagName(task), &manifest),
        ),
        inference.server.requestMediaMaxBytes(node),
        if (max_images > 0) inference.server.requestMediaMaxDecodedPixels(node, max_images) else 0,
        modalities.image,
        modalities.audio,
        modalities.document,
    );
    const output = std.meta.stringToEnum(
        inference_work.OutputKind,
        inference.server.resolvedTaskOutput(@tagName(task)),
    ).?;
    var result = inference_work.InferenceCapabilities{
        .task = task,
        .input_modalities = modalities,
        .accepted_mime_types = .{
            .text_plain = modalities.text,
            .application_pdf = modalities.document,
            .image_png = modalities.image,
            .image_jpeg = modalities.image,
            .image_webp = modalities.image,
            .image_bmp = task == .embed and modalities.image,
            .image_gif = task == .embed and modalities.image,
            .image_tiff = task == .embed and modalities.image,
            .audio_wav = modalities.audio,
            .audio_mpeg = modalities.audio,
        },
        .input_granularity = if (modalities.document)
            .document
        else if (modalities.image)
            .page
        else if (modalities.text and (task == .read or task == .generate or task == .embed))
            .chunk
        else
            .item,
        .batch = .{
            .mode = switch (resolved_batch.mode) {
                .none => .none,
                .serial_compatibility => .serial_compatibility,
                .native => .native,
            },
            .preferred_items = resolved_batch.preferred_items,
            .max_items = resolved_batch.max_items,
            .max_encoded_media_bytes = resolved_batch.max_encoded_media_bytes,
            .max_decoded_pixels = resolved_batch.max_decoded_pixels,
            .max_media_parts_per_item = resolved_batch.max_media_parts_per_item,
            .per_item_failures = resolved_batch.per_item_failures,
        },
        .image_transform = if (inference.server.resolvedImageTransform(@tagName(task), &manifest)) |transform| .{
            .target_width = transform.target_width,
            .target_height = transform.target_height,
            .resize_mode = switch (transform.resize_mode) {
                .stretch => .stretch,
                .cover_center_crop => .cover_center_crop,
            },
            .resample = switch (transform.resample) {
                .nearest => .nearest,
                .bilinear => .bilinear,
                .bicubic => .bicubic,
            },
        } else null,
        .task_limits = .{
            .max_text_bytes_per_item = resolved_batch.max_text_bytes_per_item,
            .max_input_tokens_per_item = resolved_batch.max_input_tokens_per_item,
            .max_output_tokens_per_item = resolved_batch.max_output_tokens_per_item,
            .max_candidates_per_request = resolved_batch.max_candidates_per_request,
            .max_schema_bytes = resolved_batch.max_schema_bytes,
        },
        .output = output,
        .result_cardinality = std.meta.stringToEnum(
            inference_work.ResultCardinality,
            inference.server.resolvedTaskResultCardinality(@tagName(task)),
        ).?,
        .prompt_policy = std.meta.stringToEnum(
            inference_work.PromptPolicy,
            inference.server.resolvedTaskPromptPolicy(@tagName(task)),
        ).?,
        .generation_grammar_v1 = task == .generate and inference.server.resolvedExecutorKind("generate", &manifest) == .native_generation,
        .generation_token_logprobs_v1 = task == .generate and inference.server.resolvedExecutorKind("generate", &manifest) == .native_generation,
        .borrowed_attachments = task == .read or task == .generate or task == .embed or task == .extract,
        .borrowed_rasters = (task == .read and manifest.native_arch_hint == .florence) or
            (task == .embed and modalities.image),
    };
    for (manifest.capabilities) |capability| {
        const prefix = "inference.mime_type=";
        if (std.mem.startsWith(u8, capability, prefix)) {
            const mime_type = capability[prefix.len..];
            if (mimeEssenceStartsWith(mime_type, "image/") and
                !inference.pipelines.image.supportsMimeEssence(mime_type))
            {
                return error.InvalidInferenceCapabilities;
            }
            try result.accepted_mime_types.add(mime_type);
        }
    }
    if (task == .generate and inference.server.generatorAcceptsVideo(&manifest)) {
        result.input_modalities.video = true;
        for ([_][]const u8{ "video/mp4", "video/quicktime", "video/webm", "video/mp2t" }) |mime_type| try result.accepted_mime_types.add(mime_type);
    }
    if (task == .embed) {
        result.model_aware_chunking_v1 = true;
        result.dense_output = if (manifest.denseEmbeddingOutput()) |shape| .{ .native_dimensions = shape.native_dimensions, .minimum_dimensions = shape.minimum_dimensions } else null;
    }
    // Observation of the current installation, including a rolling alias.
    // A speculative invocation must recheck it at the actual read boundary.
    if (task == .read)
        result.model_revision = selected.publication;
    if (task == .embed or task == .generate) {
        // Identity inspection reads the receipt/manifest, never model weights.
        // Prefer the immutable loaded generation if it already exists.
        if (node.model_manager.acquireLoadedModel(model_path)) |cached| {
            var loaded = cached;
            defer loaded.release();
            result.model_revision = loaded.get().resolution_revision;
            if (task == .embed) result.dense_output = if (loaded.get().manifest.denseEmbeddingOutput()) |shape| .{ .native_dimensions = shape.native_dimensions, .minimum_dimensions = shape.minimum_dimensions } else null;
            if (result.model_revision == null and task == .generate) result.model_revision = try node.model_manager.modelIdentityForManifest(model_path, manifest);
        } else {
            result.model_revision = try node.model_manager.modelIdentityForManifest(model_path, manifest);
        }
    }
    if (task == .embed) result.model_revision_pinning = true;
    try result.validate();
    return result;
}

fn localAntflyReadImages(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    request: readers.Request,
) anyerror![]readers.Result {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.readImagesDirect(alloc, model, request);
}

fn localAntflyTranscribeAudio(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    request: transcribing.Request,
) anyerror!transcribing.Response {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.transcribeAudioDirect(alloc, model, request);
}

fn localAntflyExtract(
    ptr: *anyopaque,
    alloc: std.mem.Allocator,
    model: []const u8,
    request: extracting.Request,
) anyerror!extracting.Response {
    const node: *inference.server.Node = @ptrCast(@alignCast(ptr));
    return try node.extractDirect(alloc, model, request);
}

const LocalGenerateMessages = struct {
    messages: []inference.pipelines.GenerationMessage,
    owned_texts: std.ArrayListUnmanaged([]u8) = .empty,
    owned_media: std.ArrayListUnmanaged([]u8) = .empty,
    owned_slices: std.ArrayListUnmanaged([]const []const u8) = .empty,
    owned_parts: std.ArrayListUnmanaged([]inference.pipelines.GenerationMessage.ContentPart) = .empty,
    owned_tool_calls: std.ArrayListUnmanaged([]inference.pipelines.GenerationMessage.ToolCall) = .empty,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        for (self.owned_texts.items) |text| alloc.free(text);
        self.owned_texts.deinit(alloc);
        for (self.owned_media.items) |media| alloc.free(media);
        self.owned_media.deinit(alloc);
        for (self.owned_slices.items) |slice| alloc.free(slice);
        self.owned_slices.deinit(alloc);
        for (self.owned_parts.items) |parts| alloc.free(parts);
        self.owned_parts.deinit(alloc);
        for (self.owned_tool_calls.items) |calls| alloc.free(calls);
        self.owned_tool_calls.deinit(alloc);
        alloc.free(self.messages);
        self.* = undefined;
    }
};

const LocalGenerateMediaDescriptor = struct {
    payload: []const u8,
    mime_type: []const u8,
    encoded_bytes: usize,
    decoded_bytes: usize,
    is_data_uri: bool = false,
};

pub const LocalGenerateDecodeBudget = struct {
    remaining_bytes: usize,

    fn reserve(self: *@This(), bytes: usize) !void {
        if (bytes > self.remaining_bytes) return error.RemoteContentTooLarge;
        self.remaining_bytes -= bytes;
    }
};

fn inspectLocalGenerateDataUri(
    raw: []const u8,
    declared_mime_type: ?[]const u8,
) !LocalGenerateMediaDescriptor {
    var mime_type = declared_mime_type orelse "application/octet-stream";
    var payload = raw;
    var is_data_uri = false;
    var decoded_bytes: usize = undefined;
    if (inference_work.hasDataUriScheme(raw)) {
        const parsed = (try inference_work.parseInlineDataUri(raw)) orelse
            return error.UnsupportedGeneratorProvider;
        if (declared_mime_type) |declared| {
            if (!mimeDeclarationsCompatible(declared, parsed.mime_type))
                return error.UnsupportedGeneratorProvider;
        }
        mime_type = parsed.mime_type;
        payload = parsed.payload;
        decoded_bytes = parsed.decoded_size;
        is_data_uri = true;
    } else {
        decoded_bytes = try inference_work.validateCanonicalStandardBase64(payload);
    }

    return .{
        .payload = payload,
        .mime_type = mime_type,
        .encoded_bytes = raw.len,
        .decoded_bytes = decoded_bytes,
        .is_data_uri = is_data_uri,
    };
}

fn mimeEssencesEqual(a: []const u8, b: []const u8) bool {
    const a_essence = inference_work.mimeTypeEssence(a) catch return false;
    const b_essence = inference_work.mimeTypeEssence(b) catch return false;
    return std.ascii.eqlIgnoreCase(a_essence, b_essence);
}

fn mimeDeclarationsCompatible(declared: []const u8, attachment: []const u8) bool {
    return inference_work.mediaTypesCompatible(declared, attachment);
}

fn mimeEssenceStartsWith(value: []const u8, prefix: []const u8) bool {
    const essence = inference_work.mimeTypeEssence(value) catch return false;
    return std.ascii.startsWithIgnoreCase(essence, prefix);
}

fn addLocalGenerateBytes(total: *usize, amount: usize) !void {
    total.* = std.math.add(usize, total.*, amount) catch return error.RemoteContentTooLarge;
}

fn addLocalGenerateMediaPreflight(
    preflight: *inference.server.Node.DirectGeneratePreflight,
    descriptor: LocalGenerateMediaDescriptor,
    image_only: bool,
) !void {
    const is_image = mimeEssenceStartsWith(descriptor.mime_type, "image/");
    const is_audio = mimeEssenceStartsWith(descriptor.mime_type, "audio/");
    const is_video = mimeEssenceStartsWith(descriptor.mime_type, "video/");
    if (!is_image and (image_only or !(is_audio or is_video))) return error.UnsupportedGeneratorProvider;

    try addLocalGenerateBytes(&preflight.encoded_media_bytes, descriptor.encoded_bytes);
    try addLocalGenerateBytes(&preflight.decoded_media_bytes, descriptor.decoded_bytes);
    try addLocalGenerateBytes(&preflight.media_count, 1);
    if (is_image) {
        try addLocalGenerateBytes(&preflight.image_count, 1);
    } else if (is_video) {
        try addLocalGenerateBytes(&preflight.video_count, 1);
    } else {
        preflight.has_audio = true;
    }
}

pub fn preflightLocalGenerateMessages(
    messages: []const inference_types.ChatMessage,
) !inference.server.Node.DirectGeneratePreflight {
    return try preflightLocalGenerateMessagesInternal(messages, null, null);
}

fn preflightLocalGenerateMessagesInternal(
    messages: []const inference_types.ChatMessage,
    attachments: ?[]const inference_work.Attachment,
    capabilities: ?inference_work.InferenceCapabilities,
) !inference.server.Node.DirectGeneratePreflight {
    var preflight: inference.server.Node.DirectGeneratePreflight = .{};
    var attachment_index: usize = 0;
    for (messages) |message| {
        if (message.tool_call_id) |id| try addLocalGenerateBytes(&preflight.text_bytes, id.len);
        if (message.tool_calls) |calls| for (calls) |call| {
            try addLocalGenerateBytes(&preflight.text_bytes, call.id.len);
            try addLocalGenerateBytes(&preflight.text_bytes, "function".len);
            try addLocalGenerateBytes(&preflight.text_bytes, call.name.len);
            try addLocalGenerateBytes(&preflight.text_bytes, call.arguments.len);
        };
        const content = message.content orelse continue;
        switch (content) {
            .text => |text_value| try addLocalGenerateBytes(&preflight.text_bytes, text_value.len),
            .parts => |parts| for (parts) |part| switch (part) {
                .text => |text_value| try addLocalGenerateBytes(&preflight.text_bytes, text_value.len),
                .image_url => |image_url| {
                    const descriptor = try inspectLocalGenerateDataUri(image_url.url, null);
                    if (capabilities) |resolved| try resolved.validateMimeType(descriptor.mime_type);
                    try addLocalGenerateMediaPreflight(&preflight, descriptor, true);
                },
                .media => |media| {
                    const raw = media.url orelse media.data;
                    if (raw.len == 0 and attachments != null) {
                        if (attachment_index >= attachments.?.len) return error.InvalidArguments;
                        const attachment = attachments.?[attachment_index];
                        try attachment.validate();
                        if (capabilities) |resolved| try resolved.validateMimeType(attachment.content_type);
                        if (media.mime_type.len > 0 and !mimeDeclarationsCompatible(media.mime_type, attachment.content_type))
                            return error.InvalidArguments;
                        try addLocalGenerateMediaPreflight(&preflight, .{
                            .payload = attachment.bytes,
                            .mime_type = attachment.content_type,
                            .encoded_bytes = attachment.bytes.len,
                            .decoded_bytes = attachment.bytes.len,
                        }, false);
                        attachment_index += 1;
                    } else {
                        const descriptor = try inspectLocalGenerateDataUri(raw, media.mime_type);
                        if (capabilities) |resolved| try resolved.validateMimeType(descriptor.mime_type);
                        try addLocalGenerateMediaPreflight(
                            &preflight,
                            descriptor,
                            false,
                        );
                    }
                },
            },
        }
    }
    if (attachments) |values| if (attachment_index != values.len) return error.InvalidArguments;
    if (preflight.video_count > 1) return error.VideoLimitExceeded;
    if (preflight.video_count != 0 and (preflight.image_count != 0 or preflight.has_audio)) return error.UnsupportedMixedVideoInput;
    return preflight;
}

pub fn convertLocalGenerateMessages(
    alloc: std.mem.Allocator,
    messages: []const inference_types.ChatMessage,
    decoded_media_bytes: usize,
) !LocalGenerateMessages {
    return try convertLocalGenerateMessagesInternal(alloc, messages, decoded_media_bytes, null);
}

fn convertLocalGenerateMessagesInternal(
    alloc: std.mem.Allocator,
    messages: []const inference_types.ChatMessage,
    decoded_media_bytes: usize,
    attachments: ?[]const inference_work.Attachment,
) !LocalGenerateMessages {
    var out = LocalGenerateMessages{
        .messages = try alloc.alloc(inference.pipelines.GenerationMessage, messages.len),
    };
    errdefer out.deinit(alloc);

    var decode_budget = LocalGenerateDecodeBudget{ .remaining_bytes = decoded_media_bytes };
    var attachment_index: usize = 0;
    for (messages, 0..) |message, i| {
        out.messages[i] = try convertLocalGenerateMessage(alloc, &out, message, &decode_budget, attachments, &attachment_index);
        out.messages[i].content_is_null = message.content == null;
        out.messages[i].tool_call_id = message.tool_call_id;
        if (message.tool_calls) |calls| {
            const converted = try alloc.alloc(inference.pipelines.GenerationMessage.ToolCall, calls.len);
            errdefer alloc.free(converted);
            for (calls, converted) |call, *target| target.* = .{
                .id = call.id,
                .name = call.name,
                .arguments = call.arguments,
            };
            try out.owned_tool_calls.append(alloc, converted);
            out.messages[i].tool_calls = converted;
        }
    }
    if (decode_budget.remaining_bytes != 0) return error.InvalidGenerationAdmission;
    if (attachments) |values| if (attachment_index != values.len) return error.InvalidArguments;
    return out;
}

fn convertLocalGenerateMessage(
    alloc: std.mem.Allocator,
    owner: *LocalGenerateMessages,
    message: inference_types.ChatMessage,
    decode_budget: *LocalGenerateDecodeBudget,
    attachments: ?[]const inference_work.Attachment,
    attachment_index: *usize,
) !inference.pipelines.GenerationMessage {
    const role = message.role.toSlice();
    const content = message.content orelse {
        const text = try alloc.dupe(u8, "");
        var text_owned = true;
        errdefer if (text_owned) alloc.free(text);
        try owner.owned_texts.append(alloc, text);
        text_owned = false;
        return .{ .role = role, .content = text };
    };

    return switch (content) {
        .text => |text_value| blk: {
            const text = try alloc.dupe(u8, text_value);
            var text_owned = true;
            errdefer if (text_owned) alloc.free(text);
            try owner.owned_texts.append(alloc, text);
            text_owned = false;
            break :blk .{ .role = role, .content = text };
        },
        .parts => |parts| try convertLocalGenerateParts(alloc, owner, role, parts, decode_budget, attachments, attachment_index),
    };
}

fn convertLocalGenerateParts(
    alloc: std.mem.Allocator,
    owner: *LocalGenerateMessages,
    role: []const u8,
    parts: []const inference_types.ContentPart,
    decode_budget: *LocalGenerateDecodeBudget,
    attachments: ?[]const inference_work.Attachment,
    attachment_index: *usize,
) !inference.pipelines.GenerationMessage {
    var text_buf = std.ArrayListUnmanaged(u8).empty;
    errdefer text_buf.deinit(alloc);
    var images = std.ArrayListUnmanaged([]const u8).empty;
    errdefer images.deinit(alloc);
    var video: ?[]const u8 = null;
    var audio = std.ArrayListUnmanaged([]const u8).empty;
    errdefer audio.deinit(alloc);
    var out_parts = std.ArrayListUnmanaged(inference.pipelines.GenerationMessage.ContentPart).empty;
    errdefer out_parts.deinit(alloc);

    for (parts) |part| {
        switch (part) {
            .text => |text| {
                const start = text_buf.items.len;
                try text_buf.appendSlice(alloc, text);
                _ = start;
                try out_parts.append(alloc, .{ .text = text });
            },
            .image_url => |image_url| {
                const decoded = try decodeLocalGenerateDataUri(alloc, image_url.url, null, decode_budget);
                var decoded_owned = true;
                errdefer if (decoded_owned) alloc.free(decoded.data);
                if (!mimeEssenceStartsWith(decoded.mime_type, "image/")) {
                    return error.UnsupportedGeneratorProvider;
                }
                _ = try inference_work.encodedImagePixels(decoded.mime_type, decoded.data);
                try images.append(alloc, decoded.data);
                try out_parts.append(alloc, .{ .image = images.items.len - 1 });
                try owner.owned_media.append(alloc, decoded.data);
                decoded_owned = false;
            },
            .media => |media| {
                const raw = media.url orelse media.data;
                if (raw.len == 0 and attachments != null) {
                    if (attachment_index.* >= attachments.?.len) return error.InvalidArguments;
                    const attachment = attachments.?[attachment_index.*];
                    try attachment.validate();
                    if (media.mime_type.len > 0 and !mimeDeclarationsCompatible(media.mime_type, attachment.content_type))
                        return error.InvalidArguments;
                    try decode_budget.reserve(attachment.bytes.len);
                    if (mimeEssenceStartsWith(attachment.content_type, "image/")) {
                        _ = try inference_work.encodedImagePixels(attachment.content_type, attachment.bytes);
                        try images.append(alloc, attachment.bytes);
                        try out_parts.append(alloc, .{ .image = images.items.len - 1 });
                    } else if (mimeEssenceStartsWith(attachment.content_type, "audio/")) {
                        try audio.append(alloc, attachment.bytes);
                        try out_parts.append(alloc, .{ .audio = audio.items.len - 1 });
                    } else if (mimeEssenceStartsWith(attachment.content_type, "video/")) {
                        if (video != null) return error.VideoLimitExceeded;
                        video = attachment.bytes;
                    } else return error.UnsupportedGeneratorProvider;
                    attachment_index.* += 1;
                    continue;
                }
                const decoded = try decodeLocalGenerateDataUri(alloc, raw, media.mime_type, decode_budget);
                var decoded_owned = true;
                errdefer if (decoded_owned) alloc.free(decoded.data);
                if (mimeEssenceStartsWith(decoded.mime_type, "image/")) {
                    _ = try inference_work.encodedImagePixels(decoded.mime_type, decoded.data);
                    try images.append(alloc, decoded.data);
                    try out_parts.append(alloc, .{ .image = images.items.len - 1 });
                    try owner.owned_media.append(alloc, decoded.data);
                    decoded_owned = false;
                } else if (mimeEssenceStartsWith(decoded.mime_type, "audio/")) {
                    try audio.append(alloc, decoded.data);
                    try out_parts.append(alloc, .{ .audio = audio.items.len - 1 });
                    try owner.owned_media.append(alloc, decoded.data);
                    decoded_owned = false;
                } else if (mimeEssenceStartsWith(decoded.mime_type, "video/")) {
                    if (video != null) return error.VideoLimitExceeded;
                    try owner.owned_media.append(alloc, decoded.data);
                    decoded_owned = false;
                    video = decoded.data;
                } else {
                    return error.UnsupportedGeneratorProvider;
                }
            },
        }
    }

    const text = try text_buf.toOwnedSlice(alloc);
    var text_owned = true;
    errdefer if (text_owned) alloc.free(text);
    try owner.owned_texts.append(alloc, text);
    text_owned = false;
    const image_slice = if (images.items.len > 0) blk: {
        const slice = try images.toOwnedSlice(alloc);
        var slice_owned = true;
        errdefer if (slice_owned) alloc.free(slice);
        try owner.owned_slices.append(alloc, slice);
        slice_owned = false;
        break :blk slice;
    } else null;
    const audio_slice = if (audio.items.len > 0) blk: {
        const slice = try audio.toOwnedSlice(alloc);
        var slice_owned = true;
        errdefer if (slice_owned) alloc.free(slice);
        try owner.owned_slices.append(alloc, slice);
        slice_owned = false;
        break :blk slice;
    } else null;
    // Video occupies its own message; its text is the plain message content.
    if (video != null) {
        if (image_slice != null or audio_slice != null) return error.UnsupportedMixedVideoInput;
        out_parts.clearAndFree(alloc);
    }
    const content_parts = if (out_parts.items.len > 0) blk: {
        const slice = try out_parts.toOwnedSlice(alloc);
        var slice_owned = true;
        errdefer if (slice_owned) alloc.free(slice);
        try owner.owned_parts.append(alloc, slice);
        slice_owned = false;
        break :blk slice;
    } else null;

    return .{
        .role = role,
        .content = text,
        .image_bytes = image_slice,
        .audio_bytes = audio_slice,
        .video_bytes = video,
        .content_parts = content_parts,
    };
}

test "local generate message conversion gives video its own field and rejects mixed media" {
    const alloc = std.testing.allocator;
    const clip = "data:video/mp4;base64,AAAA";
    const video: inference_types.ContentPart = .{ .media = .{ .mime_type = "video/mp4", .data = clip } };
    const audio: inference_types.ContentPart = .{ .media = .{ .mime_type = "audio/wav", .data = "data:audio/wav;base64,AAAA" } };
    const history: inference_types.ChatMessage = .{ .role = .user, .content = .{ .parts = &.{.{ .text = "first" }} } };
    {
        const messages = [_]inference_types.ChatMessage{ history, .{ .role = .user, .content = .{ .parts = &.{ .{ .text = "describe" }, video } } } };
        // The linked entry points run preflight before conversion and compare both.
        const preflight = try preflightLocalGenerateMessages(&messages);
        try std.testing.expectEqual(@as(usize, 1), preflight.video_count);
        try std.testing.expectEqual(@as(usize, 1), preflight.media_count);
        try std.testing.expect(!preflight.has_audio);
        var converted = try convertLocalGenerateMessages(alloc, &messages, preflight.decoded_media_bytes);
        defer converted.deinit(alloc);
        const message = converted.messages[1];
        try std.testing.expectEqualStrings("\x00\x00\x00", message.video_bytes.?);
        try std.testing.expectEqualStrings("describe", message.content);
        try std.testing.expect(message.content_parts == null);
        try std.testing.expect(converted.messages[0].content_parts != null);
        const measured = try inference.server.Node.directGeneratePreflightForMessages(converted.messages);
        try std.testing.expectEqual(preflight.video_count, measured.video_count);
        try std.testing.expectEqual(preflight.media_count, measured.media_count);
        try std.testing.expectEqual(preflight.decoded_media_bytes, measured.decoded_media_bytes);
    }
    const one_video: inference_types.ChatMessage = .{ .role = .user, .content = .{ .parts = &.{video} } };
    try std.testing.expectError(error.VideoLimitExceeded, preflightLocalGenerateMessages(&.{ one_video, one_video }));
    try std.testing.expectError(error.UnsupportedMixedVideoInput, preflightLocalGenerateMessages(&.{ .{ .role = .user, .content = .{ .parts = &.{audio} } }, one_video }));
    // Models without video in their capabilities reject it during preflight.
    const capabilities = inference_work.InferenceCapabilities{
        .task = .generate,
        .input_modalities = .{ .text = true, .image = true },
        .accepted_mime_types = .{ .text_plain = true, .image_jpeg = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .serial_compatibility,
            .preferred_items = 1,
            .max_items = 1,
            .max_encoded_media_bytes = clip.len,
            .max_decoded_pixels = 5,
            .max_media_parts_per_item = 1,
        },
        .output = .generated_text,
    };
    try std.testing.expectError(error.UnsupportedInferenceMimeType, preflightLocalGenerateMessagesInternal(&.{one_video}, null, capabilities));
}

test "local generate video reaches a Gemma 4 model through the linked provider" {
    const platform = @import("antfly_platform");
    const model = platform.env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_MODEL") orelse return error.SkipZigTest;
    const clip_path = platform.env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const clip = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, clip_path, a, .limited(16 * 1024 * 1024));
    defer a.free(clip);
    const encoded = try a.alloc(u8, std.base64.standard.Encoder.calcSize(clip.len));
    defer a.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, clip);
    const uri = try std.fmt.allocPrint(a, "data:video/mp4;base64,{s}", .{encoded});
    defer a.free(uri);

    var state: LinkedInferenceState = undefined;
    state.alloc = a;
    state.io = std.testing.io;
    state.worker = null;
    state.node = try inference.server.Node.init(a, .{ .models_dir = std.fs.path.dirname(model).?, .allow_unknown_models = true, .generation_budget_overrides = .{ .host_limit_bytes = 8 * 1024 * 1024 * 1024 }, .process_termination_available = true, .content_security = .{ .allowed_hosts = &.{@constCast("127.0.0.1")}, .block_private_ips = false } });
    const node = &state.node;
    defer node.deinit();
    try node.attachIo(std.testing.io);
    node.session_manager.required_backend = if (@import("builtin").os.tag == .macos) .metal else .cuda;
    node.model_manager.session_manager.required_backend = node.session_manager.required_backend;
    const name = std.fs.path.basename(model);
    const prompt = "What colors does this video show, and in what order? Answer briefly.";

    const inline_messages = [_]inference_types.ChatMessage{
        .{ .role = .user, .content = .{ .parts = &.{.{ .text = "My name is Sam." }} } },
        .{ .role = .assistant, .content = .{ .text = "Hello Sam." } },
        .{ .role = .user, .content = .{ .parts = &.{ .{ .text = prompt }, .{ .media = .{ .mime_type = "video/mp4", .data = uri } } } } },
    };
    const answer = try localAntflyGenerateMessages(node, std.testing.io, a, name, &inline_messages, .{ .max_tokens = 48 }, .{});
    defer a.free(answer);
    const lower = try std.ascii.allocLowerString(a, answer);
    defer a.free(lower);
    const red = std.mem.indexOf(u8, lower, "red") orelse return error.TestExpectedRedFrames;
    const blue = std.mem.indexOf(u8, lower, "blue") orelse return error.TestExpectedBlueFrames;
    try std.testing.expect(red < blue);

    const attachments = [_]inference_work.Attachment{.{ .content_type = "video/mp4", .bytes = clip }};
    const attached_messages = [_]inference_types.ChatMessage{
        .{ .role = .user, .content = .{ .parts = &.{ .{ .text = prompt }, .{ .media = .{ .mime_type = "video/mp4", .data = "" } } } } },
    };
    const attached = try localAntflyGenerateMessagesWithAttachments(node, std.testing.io, a, name, &attached_messages, &attachments);
    defer a.free(attached);
    const attached_lower = try std.ascii.allocLowerString(a, attached);
    defer a.free(attached_lower);
    try std.testing.expect(std.mem.indexOf(u8, attached_lower, "red") != null);
}

test "local generate message conversion preserves tool history and admission" {
    const alloc = std.testing.allocator;
    const messages = [_]inference_types.ChatMessage{
        .{ .role = .assistant, .tool_calls = &.{.{ .id = "c1", .name = "search", .arguments = "{\"query\":\"anatomy\"}" }} },
        .{ .role = .tool, .tool_call_id = "c1", .content = .{ .text = "AZURE-731" } },
    };
    const preflight = try preflightLocalGenerateMessages(&messages);
    var converted = try convertLocalGenerateMessages(alloc, &messages, preflight.decoded_media_bytes);
    defer converted.deinit(alloc);
    try std.testing.expect(converted.messages[0].content_is_null);
    try std.testing.expectEqualStrings("search", converted.messages[0].tool_calls.?[0].name);
    try std.testing.expectEqualStrings("{\"query\":\"anatomy\"}", converted.messages[0].tool_calls.?[0].arguments);
    try std.testing.expectEqualStrings("c1", converted.messages[1].tool_call_id.?);
    try std.testing.expectEqual(preflight.text_bytes, converted.messages[0].textBytes() + converted.messages[1].textBytes());
}

const DecodedLocalMedia = struct {
    data: []u8,
    mime_type: []const u8,
};

pub fn decodeLocalGenerateDataUri(
    alloc: std.mem.Allocator,
    raw: []const u8,
    declared_mime_type: ?[]const u8,
    decode_budget: *LocalGenerateDecodeBudget,
) !DecodedLocalMedia {
    const descriptor = try inspectLocalGenerateDataUri(raw, declared_mime_type);
    try decode_budget.reserve(descriptor.decoded_bytes);
    if (descriptor.is_data_uri) {
        var decoded = try inference_work.decodeInlineDataUriAlloc(alloc, raw);
        errdefer decoded.deinit(alloc);
        if (decoded.data.len != descriptor.decoded_bytes or
            !mimeDeclarationsCompatible(descriptor.mime_type, decoded.mime_type))
            return error.InvalidGenerationAdmission;
        alloc.free(decoded.mime_type);
        const data = decoded.data;
        decoded = undefined;
        return .{ .data = data, .mime_type = descriptor.mime_type };
    }
    const decoded = try alloc.alloc(u8, descriptor.decoded_bytes);
    errdefer alloc.free(decoded);
    try std.base64.standard.Decoder.decode(decoded, descriptor.payload);
    return .{ .data = decoded, .mime_type = descriptor.mime_type };
}

test "linked generator validates concrete MIME and decoded pixels" {
    const uri = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    const messages = [_]inference_types.ChatMessage{.{
        .role = .user,
        .content = .{ .parts = &.{.{ .image_url = .{ .url = uri } }} },
    }};
    var capabilities = inference_work.InferenceCapabilities{
        .task = .generate,
        .input_modalities = .{ .text = true, .image = true },
        .accepted_mime_types = .{ .text_plain = true, .image_jpeg = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .serial_compatibility,
            .preferred_items = 1,
            .max_items = 1,
            .max_encoded_media_bytes = uri.len,
            .max_decoded_pixels = 5,
            .max_media_parts_per_item = 1,
        },
        .output = .generated_text,
    };
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        preflightLocalGenerateMessagesInternal(&messages, null, capabilities),
    );

    capabilities.accepted_mime_types = .{ .text_plain = true, .image_png = true };
    const preflight = try preflightLocalGenerateMessagesInternal(&messages, null, capabilities);
    try validateLocalGenerateCapabilities(capabilities, preflight, 0, 256);
    var converted = try convertLocalGenerateMessages(
        std.testing.allocator,
        &messages,
        preflight.decoded_media_bytes,
    );
    defer converted.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 6), try localGenerateDecodedPixels(converted.messages));
    try std.testing.expectError(
        error.InferenceDecodedPixelsExceeded,
        validateLocalGenerateCapabilities(capabilities, preflight, 6, 256),
    );
}

// ---------------------------------------------------------------

/// Body of `antfly_inference_pull_json`; see `inference_bridge.PullModelContext`.
const PullModelRequest = struct {
    model: []const u8,
    /// Pulls `model:variant` for each; empty pulls `model` as given.
    variants: []const []const u8 = &.{},
    /// Hub token for private or gated models; defaults to `$HF_TOKEN`.
    token: ?[]const u8 = null,
    tasks: []const []const u8 = &.{},
    capabilities: []const []const u8 = &.{},
    /// "auto" (default), "none", or "match".
    projector: ?[]const u8 = null,
    max_artifact_bytes: ?u64 = null,
    max_model_bytes: ?u64 = null,
};

pub fn linkedInferencePullModel(context: *const inference_bridge.PullModelContext) !void {
    const alloc = std.heap.c_allocator;
    var executor = try context.executor.receive();
    const io = executor.io();
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const result = pullModels(arena, io, context) catch |err| {
        const failure = std.fmt.allocPrint(arena, "{f}", .{std.json.fmt(.{
            .@"error" = @errorName(err),
            .message = pullErrorMessage(err),
        }, .{})}) catch "{\"error\":\"OutOfMemory\"}";
        context.on_result(context.result_context, .init(failure));
        return err;
    };
    context.on_result(context.result_context, .init(result));
}

fn pullErrorMessage(err: anyerror) []const u8 {
    if (inference.pull_diagnostics.glinerMessage(err)) |message| return message;
    return switch (err) {
        error.HubModelNotFound => "the model was not found on the hub",
        error.HubAccessDenied => "the hub denied access; the model may be private or gated, so set token or HF_TOKEN",
        error.InvalidModelRef, error.InvalidModelVariant => "invalid model reference; use owner/name or owner/name:variant",
        error.NoModelFilesFound => "the model has no files in a supported format",
        error.DownloadSizeLimitExceeded, error.ModelSizeLimitExceeded => "the model exceeds max_artifact_bytes or max_model_bytes",
        error.UnknownField, error.MissingField, error.SyntaxError, error.UnexpectedToken, error.InvalidArgument => "invalid pull request",
        else => "model pull failed",
    };
}

fn pullModels(arena: std.mem.Allocator, io: std.Io, context: *const inference_bridge.PullModelContext) ![]const u8 {
    const request = try std.json.parseFromSliceLeaky(PullModelRequest, arena, context.request_json.slice(), .{});
    if (request.model.len == 0) return error.InvalidArgument;
    const download = inference.registry.download;
    const projector: download.ProjectorSelection = if (request.projector) |value|
        download.parseProjectorSelection(value) orelse return error.InvalidArgument
    else
        .auto;
    const models_dir = context.models_dir.slice() orelse
        try runtime_paths.defaultModelsDirForDataDirAlloc(arena, ".");
    const hub_config = download.HubConfig{
        .token = request.token orelse @import("antfly_platform").env.getenv("HF_TOKEN"),
        .max_artifact_bytes = request.max_artifact_bytes orelse download.default_max_artifact_bytes,
        .max_model_bytes = request.max_model_bytes orelse download.default_max_model_bytes,
    };
    const tasks_csv = if (request.tasks.len == 0) null else try std.mem.join(arena, ",", request.tasks);
    const capabilities_csv = if (request.capabilities.len == 0) null else try std.mem.join(arena, ",", request.capabilities);

    var refs: std.ArrayListUnmanaged([]const u8) = .empty;
    if (request.variants.len == 0) {
        try refs.append(arena, request.model);
    } else for (request.variants) |variant| {
        if (variant.len == 0) return error.InvalidArgument;
        try refs.append(arena, try std.fmt.allocPrint(arena, "{s}:{s}", .{ request.model, variant }));
    }

    var registry = inference.registry.ModelRegistry.init(arena, models_dir);
    defer registry.deinit();
    for (refs.items) |ref| {
        var reporter = PullProgressReporter{ .context = context, .model = ref };
        try registry.pullWithProgress(io, ref, hub_config, tasks_csv, capabilities_csv, projector, .{
            .callback = PullProgressReporter.report,
            .context = &reporter,
            .cancelled = &reporter.cancelled,
        });
    }
    return std.fmt.allocPrint(arena, "{f}", .{std.json.fmt(.{
        .models = refs.items,
        .models_dir = models_dir,
    }, .{})});
}

const PullProgressReporter = struct {
    context: *const inference_bridge.PullModelContext,
    model: []const u8,
    cancelled: std.atomic.Value(bool) = .init(false),

    fn report(progress: inference.registry.download.DownloadProgress, raw: ?*anyopaque) void {
        const self: *PullProgressReporter = @ptrCast(@alignCast(raw.?));
        const callback = self.context.on_progress orelse return;
        const view = inference_bridge.PullProgress{
            // The registry names the model each report belongs to, which
            // differs from the request for a companion model.
            .model = .init(if (progress.model.len > 0) progress.model else self.model),
            .file = .init(progress.file),
            .bytes_downloaded = progress.bytes_downloaded,
            .total_bytes = progress.total_bytes orelse 0,
            .files_done = progress.files_done,
            .files_total = progress.files_total,
            .cached = @intFromBool(progress.cached),
        };
        if (callback(self.context.progress_context, &view) == 0) self.cancelled.store(true, .release);
    }
};

test "standalone raster embedding control preserves dimensions pins and borrowed strides" {
    const a = std.testing.allocator;
    const identity: [64]u8 = @splat('a');
    const bytes = [_]u8{ 255, 0, 0, 255, 0, 255, 0, 255, 91, 92, 93, 94 };
    const metadata = try std.json.Stringify.valueAlloc(a, inference_bridge.ReadRasterImagesRequest{
        .model = "embeddinggemma2",
        .model_identity = &identity,
        .dimensions = 128,
        .raster_count = 1,
        .rasters = &.{.{ .width = 2, .height = 1, .stride_bytes = 12, .format = .rgba8 }},
    }, .{});
    defer a.free(metadata);
    const payloads = [_]inference_bridge.ProviderBinaryPayload{.{ .bytes = inference_bridge.String.init(&bytes), .content_type = inference_bridge.String.init("image/x-antfly-rgba8") }};
    const refs = [_]inference_bridge.ProviderAttachmentRef{.{ .attachment_index = 0 }};
    var decoded = try decodeReadRasterImagesProviderRequest(a, metadata, &payloads, 1, &refs, 1);
    defer decoded.deinit(a);
    try std.testing.expectEqual(@as(?u32, 128), decoded.metadata.value.dimensions);
    try std.testing.expectEqualStrings(&identity, decoded.metadata.value.model_identity.?);
    try std.testing.expectEqual(@as(usize, 12), decoded.images[0].stride_bytes);
    try std.testing.expectEqual(@intFromPtr(bytes[0..].ptr), @intFromPtr(decoded.images[0].bytes.ptr));
}

test "standalone inference host placement keeps embedded policy local" {
    var out: ?*anyopaque = null;
    const io = std.testing.io;
    var context = inference_bridge.CreateContext{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = ".".ptr,
        .data_dir_len = 1,
        .models_dir = .{},
        .ml_dir = .{},
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .{},
        .s3_credentials_json = .{},
        .runtime_config_json = .init("{}"),
        .executor = .init(&io),
        .out_handle = &out,
        .execution_host = .embedded,
    };
    const embedded = try linkedInferenceCreate(&context);
    defer linkedInferenceDestroy(embedded);
    const embedded_state: *LinkedInferenceState = @ptrCast(@alignCast(embedded));
    try std.testing.expect(embedded_state.worker == null);
    try std.testing.expect(!embedded_state.node.session_manager.process_termination_available);
    try std.testing.expectEqual(inference.execution_control.NativeCallPolicy.in_process, embedded_state.node.session_manager.native_call_policy);
    context.execution_host = .server;
    const server = try linkedInferenceCreate(&context);
    defer linkedInferenceDestroy(server);
    const server_state: *LinkedInferenceState = @ptrCast(@alignCast(server));
    try std.testing.expectEqual(inference.execution_control.NativeCallPolicy.require_supervision, server_state.node.session_manager.native_call_policy);
    try std.testing.expectEqual(inference.execution_control.NativeCallPolicy.in_process, embedded_state.node.session_manager.native_call_policy);
    const diagnostic = try linkedInferenceMemoryAdmissionStats(embedded);
    try std.testing.expectEqual(@as(u64, 0), diagnostic.denied_count);
    context.runtime_config_json = .init("{\"process_isolation\":false}");
    try std.testing.expectError(error.UnknownField, linkedInferenceCreate(&context));
}

test "native checkpoint route manifest preserves binary upload and export streaming" {
    inline for (.{ inference.server.ai_api_prefix, inference.server.public_api_prefix }) |prefix| {
        const prepare = routeMetadata(.post, prefix ++ "/generate/context/checkpoint");
        try std.testing.expectEqual(http_abi.RequestBodyMode.buffered, prepare.request_body);
        try std.testing.expect(prepare.streaming_response);
        const resume_request = routeMetadata(.post, prefix ++ "/generate/context/resume");
        try std.testing.expectEqual(http_abi.RequestBodyMode.buffered, resume_request.request_body);
        try std.testing.expect(resume_request.streaming_response);
    }
}

test "linked embedding large image parity across public and grouped inputs" {
    const image_path = @import("antfly_platform").env.getenv("ANTFLY_MEDIA_PARITY_IMAGE") orelse return error.SkipZigTest;
    const model = @import("antfly_platform").env.getenv("ANTFLY_EMBEDDINGGEMMA2_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, image_path, a, .limited(32 * 1024 * 1024));
    defer a.free(bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const fingerprint = std.fmt.bytesToHex(digest, .lower);
    try std.testing.expectEqualStrings("df9ac37cc26e9d72a25017709c1b2b20d9bb0dc54206b6b5df178e9a7de72323", &fingerprint);
    const info = try inference.pipelines.image.inspectEncodedForInference(bytes, null);
    try std.testing.expectEqual(@as(u32, 6000), info.width);
    try std.testing.expectEqual(@as(u32, 4000), info.height);
    // Exercise the reported encoded size as well as source resolution. JPEG
    // COM segments do not change decoded pixels or model preprocessing.
    const padded = try a.alloc(u8, 16 * 1024 * 1024);
    defer a.free(padded);
    @memset(padded, 0);
    @memcpy(padded[0..2], bytes[0..2]);
    var position: usize = 2;
    var remaining = padded.len - bytes.len;
    while (remaining != 0) {
        var segment = @min(remaining, 65537);
        if (remaining > segment and remaining - segment < 4) segment -= 4;
        padded[position] = 0xff;
        padded[position + 1] = 0xfe;
        std.mem.writeInt(u16, padded[position + 2 ..][0..2], @intCast(segment - 2), .big);
        position += segment;
        remaining -= segment;
    }
    @memcpy(padded[position..], bytes[2..]);

    var state: LinkedInferenceState = undefined;
    state.alloc = a;
    state.io = std.testing.io;
    state.worker = null;
    state.node = try inference.server.Node.init(a, .{ .models_dir = std.fs.path.dirname(model).?, .allow_unknown_models = true, .process_termination_available = true, .content_security = .{ .allowed_hosts = &.{@constCast("127.0.0.1")}, .block_private_ips = false } });
    const node = &state.node;
    defer node.deinit();
    try node.attachIo(std.testing.io);
    node.session_manager.required_backend = if (@import("builtin").os.tag == .macos) .metal else .native;
    node.model_manager.session_manager.required_backend = node.session_manager.required_backend;
    const name = std.fs.path.basename(model);
    const Fixture = struct {
        server: *std.Io.net.Server,
        bytes: []const u8,
        failure: ?anyerror = null,
        fn serve(self: *@This()) void {
            for (0..2) |_| self.serveOne();
        }
        fn serveOne(self: *@This()) void {
            var stream = self.server.accept(std.testing.io) catch |err| {
                self.failure = err;
                return;
            };
            defer stream.close(std.testing.io);
            var read_buffer: [4096]u8 = undefined;
            var reader = stream.reader(std.testing.io, &read_buffer);
            while (true) {
                const line = reader.interface.takeDelimiterInclusive('\n') catch |err| {
                    self.failure = err;
                    return;
                };
                if (std.mem.eql(u8, line, "\r\n")) break;
            }
            var buffer: [4096]u8 = undefined;
            var writer = stream.writer(std.testing.io, &buffer);
            writer.interface.print("HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n", .{self.bytes.len}) catch |err| {
                self.failure = err;
                return;
            };
            writer.interface.writeAll(self.bytes) catch |err| {
                self.failure = err;
                return;
            };
            writer.interface.flush() catch |err| {
                self.failure = err;
            };
        }
    };
    var server = try (try std.Io.net.IpAddress.parse("127.0.0.1", 0)).listen(std.testing.io, .{});
    defer server.deinit(std.testing.io);
    var fixture = Fixture{ .server = &server, .bytes = padded };
    var serving = try std.testing.io.concurrent(Fixture.serve, .{&fixture});
    defer serving.cancel(std.testing.io);
    const url = try std.fmt.allocPrint(a, "http://{f}/large.jpg", .{server.socket.address});
    defer a.free(url);
    const body = try std.json.Stringify.valueAlloc(a, .{ .model = name, .task_type = "RETRIEVAL_QUERY", .input = &.{.{ .type = "image_url", .image_url = url }} }, .{});
    defer a.free(body);
    var request = try httpx.Request.init(a, .POST, "/ai/v1/embed");
    defer request.deinit();
    request.body = body;
    var ctx = httpx.Context.init(a, std.testing.io, &request);
    defer ctx.deinit();
    var response = try node.createEmbedding(&ctx);
    defer response.deinit();
    if (response.status.code != 200) std.debug.print("large image public status={d} body={s}\n", .{ response.status.code, response.body orelse "" });
    const vectors = localAntflyEmbedDensePartsWithExecutionContext(node, a, name, &.{.{ .binary = .{ .mime_type = "image/jpeg", .data = padded } }}, true, null, std.testing.io, .{ .deadline_ns = platform_time.monotonicNs() + 120 * std.time.ns_per_s }, "RETRIEVAL_QUERY", null) catch |err| {
        std.debug.print("large image grouped failure={s}\n", .{@errorName(err)});
        return err;
    };
    defer {
        for (vectors) |vector| a.free(vector);
        a.free(vectors);
    }
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, response.body.?, .{});
    defer parsed.deinit();
    const values = parsed.value.object.get("data").?.array.items[0].object.get("embedding").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), vectors.len);
    try std.testing.expectEqual(values.len, vectors[0].len);
    for (values, vectors[0]) |value, vector| {
        const number: f32 = switch (value) {
            .float => @floatCast(value.float),
            .integer => @floatFromInt(value.integer),
            else => return error.InvalidEmbeddingResponse,
        };
        try std.testing.expectApproxEqAbs(number, vector, 0.001);
    }
    try std.testing.expectEqual(@as(usize, 0), node.inference_admission.inFlightUnits());
    const grouped_body = try std.json.Stringify.valueAlloc(a, .{ .model = name, .task_type = "RETRIEVAL_QUERY", .input = .{.{ .content = .{ .{ .type = "text", .text = "NASA launch pad" }, .{ .type = "image_url", .image_url = url } } }} }, .{});
    defer a.free(grouped_body);
    var grouped_request = try httpx.Request.init(a, .POST, "/ai/v1/embed");
    defer grouped_request.deinit();
    grouped_request.body = grouped_body;
    var grouped_ctx = httpx.Context.init(a, std.testing.io, &grouped_request);
    defer grouped_ctx.deinit();
    var grouped_response = try node.createEmbedding(&grouped_ctx);
    defer grouped_response.deinit();
    if (grouped_response.status.code != 200) std.debug.print("large image public group status={d} body={s}\n", .{ grouped_response.status.code, grouped_response.body orelse "" });
    try std.testing.expectEqual(@as(u16, 200), grouped_response.status.code);
    var grouped_public = try std.json.parseFromSlice(std.json.Value, a, grouped_response.body.?, .{});
    defer grouped_public.deinit();
    const grouped_values = grouped_public.value.object.get("data").?.array.items[0].object.get("embedding").?.array.items;

    // Run the real provider bridge: ordered text+binary, borrowed attachment
    // bytes, and both matching/stale generations reach the actual loaded model.
    const revision = (try localModelCapabilities(node, std.testing.io, name, .embed)).model_revision orelse return error.CheckpointRevisionUnavailable;
    const Wire = @import("antfly_inference_embedding_wire");
    const wire_parts = [_]template_content.ContentPart{ .{ .text = "NASA launch pad" }, .{ .binary = .{ .mime_type = "image/jpeg", .data = &.{} } } };
    const payloads = [_]inference_bridge.ProviderBinaryPayload{.{ .bytes = .init(padded), .content_type = .init("image/jpeg") }};
    const refs = [_]inference_bridge.ProviderAttachmentRef{.{ .attachment_index = 0, .item_index = 1 }};
    for ([_]bool{ true, false }) |stale| {
        var expected = revision;
        if (stale) expected[0] ^= 1;
        const metadata = try std.json.Stringify.valueAlloc(a, Wire.Request(template_content.ContentPart).init(.{ .model = name, .model_revision = expected, .grouped = true, .task_type = "RETRIEVAL_QUERY" }, &wire_parts, 1), .{});
        defer a.free(metadata);
        var response_handle: ?*anyopaque = null;
        var response_json: inference_bridge.String = undefined;
        const invoke = inference_bridge.ProviderInvokeContext{
            .abi_version = inference_bridge.abi_version,
            .handle = &state,
            .operation = @backingInt(inference_bridge.ProviderOperation.embed_dense_parts_with_context),
            .request_json = .init(metadata),
            .deadline_ns = platform_time.monotonicNs() + 120 * std.time.ns_per_s,
            .has_deadline = 1,
            .out_response_handle = &response_handle,
            .out_response_json = &response_json,
            .binary_payloads = &payloads,
            .binary_payloads_len = payloads.len,
            .attachment_refs = &refs,
            .attachment_refs_len = refs.len,
        };
        if (stale) {
            try std.testing.expectError(error.InferenceCapabilitiesStale, linkedInferenceInvokeProvider(&invoke));
            try std.testing.expect(response_handle == null);
        } else {
            try linkedInferenceInvokeProvider(&invoke);
            defer linkedInferenceDestroyProviderResponse(response_handle.?);
            var result = try std.json.parseFromSlice([][]f32, a, response_json.slice(), .{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.value.len);
            try std.testing.expectEqual(grouped_values.len, result.value[0].len);
            for (grouped_values, result.value[0]) |value, actual| {
                const expected_value: f32 = switch (value) {
                    .float => @floatCast(value.float),
                    .integer => @floatFromInt(value.integer),
                    else => return error.InvalidEmbeddingResponse,
                };
                try std.testing.expectApproxEqAbs(expected_value, actual, 0.001);
            }
        }
        try std.testing.expectEqual(@as(usize, 0), node.inference_admission.inFlightUnits());
    }
}

test "native model chunk configured ceilings survive the real provider ABI" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var out: ?*anyopaque = null;
    const handle = try linkedInferenceCreate(&.{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = root.ptr,
        .data_dir_len = root.len,
        .models_dir = .init(root),
        .ml_dir = .init(root),
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .{},
        .s3_credentials_json = .{},
        .runtime_config_json = .init("{}"),
        .executor = .init(&io),
        .out_handle = &out,
    });
    defer linkedInferenceDestroy(handle);
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    const Probe = struct {
        state: *LinkedInferenceState,
        calls: usize = 0,
        input_calls: usize = 0,
        page_calls: usize = 0,
        replay_calls: usize = 0,
        expected: struct { page: bool, replay: bool, execute: bool, observe_only: bool } = undefined,
        fn inspect(raw: *anyopaque, request: inference.server.chunk_response.Request, dispatch: ChunkRequestProbe.Dispatch, replay: ?chunking_types.Replay) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const expected = self.expected;
            const expected_dispatch: ChunkRequestProbe.Dispatch = if (expected.page) .page else if (expected.replay) .replay else .input;
            try std.testing.expectEqual(expected_dispatch, dispatch);
            switch (dispatch) {
                .input => self.input_calls += 1,
                .page => self.page_calls += 1,
                .replay => self.replay_calls += 1,
            }
            try std.testing.expectEqual(expected.replay, replay != null);
            if (replay) |position| {
                try std.testing.expectEqualStrings("plan", position.plan_id);
                try std.testing.expectEqualStrings("source", position.source_fingerprint);
                try std.testing.expectEqualStrings("source-version", position.source_version);
                try std.testing.expectEqual(@as(u64, 7), position.ordinal);
            }
            try std.testing.expectEqualDeep(self.state.node.config.chunking_limits, request.limits);
            try std.testing.expectEqual(self.state.node.config.chunking_limits.max_working_bytes, request.max_working_bytes);
            try std.testing.expectEqual(@as(usize, 2), request.max_chunks);
            try std.testing.expectEqual(expected.page, request.allow_partial);
            try std.testing.expectEqual(expected.observe_only, request.observe_only);
            try std.testing.expectEqual(expected.execute, request.execute);
            try std.testing.expectEqual(request.execute, request.execute_outputs);
            try std.testing.expect(request.native_content and !request.include_content);
            try std.testing.expectEqual(@as(i64, 8 * std.time.ns_per_s), request.policy.window_ns);
            try std.testing.expectEqualStrings("file:///unused/fixture.mp4", request.input.source.uri);
            try std.testing.expectEqualStrings("source-version", request.input.source.version);
            try std.testing.expectEqualStrings(if (expected.replay) "source-version" else "", request.source_version);
            if (expected.page and expected.replay) {
                try std.testing.expectEqualStrings("plan:7", request.continuation.?);
            } else try std.testing.expect(request.continuation == null);
            try std.testing.expectEqualStrings("embedding", request.outputs.?.boundary_model);
            try std.testing.expectEqual(@as(usize, 2), request.outputs.?.targets.len);
            for (request.outputs.?.targets) |target| try std.testing.expectEqual(request.execute, target.execute);
            // Stop only at the model boundary. ABI decoding, named output
            // merging, policy conversion and each real call site have run.
            return error.ChunkRequestObserved;
        }
    };
    var probe = Probe{ .state = state };
    state.chunk_request_probe = .{ .context = &probe, .inspect = Probe.inspect };
    for ([_]usize{ 128, 512, 1024 }) |mib| {
        state.node.config.chunking_limits.max_working_bytes = mib * 1024 * 1024;
        state.node.config.chunking_limits.max_chunks = 8192;
        state.node.config.chunking_limits.max_index_packets = 2_000_000;
        state.node.config.chunking_limits.remote_fetched_bytes = 1024 * 1024 * 1024;
        for ([_]bool{ false, true }) |page| {
            for ([_]bool{ false, true }) |replay| {
                for ([_]bool{ false, true }) |execute| {
                    const outputs = try std.json.Stringify.valueAlloc(a, inference_chunker.outputs.Config{
                        .boundary_model = "embedding",
                        .targets = &.{
                            .{ .name = "embedding", .kind = .embedding, .model = "fixture-embedder", .dimensions = 768, .execute = execute },
                            .{ .name = "speech", .kind = .transcribe, .model = "fixture-transcriber", .required = false, .execute = execute },
                        },
                    }, .{});
                    defer a.free(outputs);
                    const request = try std.json.Stringify.valueAlloc(a, ChunkInputRequest{
                        .model = "fixed",
                        .input = .{ .source = .{ .uri = "file:///unused/fixture.mp4", .mime_type = "video/mp4", .version = "source-version", .version_kind = .strong_etag, .length = 1 } },
                        .config = .{
                            .provider = .antfly,
                            .page = page,
                            .observe_only = page and !replay and !execute,
                            .max_chunks = 2,
                            .embedding = .{ .model = "fixture-embedder", .dimensions = 768, .execute = execute },
                            .outputs_json = outputs,
                            .policy = .{ .window_ns = 8 * std.time.ns_per_s },
                            .replay = if (replay) .{ .plan_id = "plan", .source_fingerprint = "source", .source_version = "source-version", .ordinal = 7 } else null,
                        },
                    }, .{});
                    defer a.free(request);
                    var response: ?*anyopaque = null;
                    var json: inference_bridge.String = undefined;
                    // Keep the oracle outside JSON decoding: dropped input flags
                    // must not change both the request and its expectations.
                    probe.expected = .{ .page = page, .replay = replay, .execute = execute, .observe_only = page and !replay and !execute };
                    const before = probe.calls;
                    try std.testing.expectError(error.ChunkRequestObserved, linkedInferenceInvokeProvider(&.{
                        .abi_version = inference_bridge.abi_version,
                        .handle = handle,
                        .operation = @backingInt(inference_bridge.ProviderOperation.chunk_input),
                        .request_json = .init(request),
                        .deadline_ns = platform_time.monotonicNs() + 60 * std.time.ns_per_s,
                        .has_deadline = 1,
                        .out_response_handle = &response,
                        .out_response_json = &json,
                    }));
                    try std.testing.expectEqual(before + 1, probe.calls);
                    try std.testing.expect(response == null);
                    try std.testing.expectEqual(@as(usize, 0), state.node.inference_admission.inFlightUnits());
                }
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 24), probe.calls);
    try std.testing.expectEqual(@as(usize, 6), probe.input_calls);
    try std.testing.expectEqual(@as(usize, 12), probe.page_calls);
    try std.testing.expectEqual(@as(usize, 6), probe.replay_calls);
}

test "native model chunk executes WAV through provider ABI without probes" {
    const model_path = @import("antfly_platform").env.getenv("ANTFLY_NATIVE_CHUNK_EXECUTION_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const samples: [3200]f32 = @splat(0.125);
    const wav = try inference.pipelines.audio.wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
    defer a.free(wav);
    try tmp.dir.writeFile(io, .{ .sub_path = "audio.wav", .data = wav });
    const uri = try std.fmt.allocPrint(a, "file://{s}/audio.wav", .{root});
    defer a.free(uri);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(wav, &digest, .{});
    const version = std.fmt.bytesToHex(digest, .lower);
    const policy = try std.json.Stringify.valueAlloc(a, .{ .allowed_paths = &.{root} }, .{});
    defer a.free(policy);
    // Embedded hosts require the same create/configure sequence as real
    // callers. Use the production admission controller behind the owner ABI.
    const Memory = inference.runtime.tier.memory;
    const Owner = struct {
        mutex: std.atomic.Mutex = .unlocked,
        controller: Memory.AdmissionController = .{},
        leases: [4096]?Memory.AdmissionLease = @splat(null),
        references: usize = 0,
        reservations: usize = 0,
        prompt_bytes: u64 = 0,
        tokenizer_bytes: u64 = 0,
        fn lock(self: *@This()) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }
        fn from(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }
        fn amounts(value: *const inference_bridge.AdmissionAmounts) Memory.AdmissionAmounts {
            var converted: Memory.AdmissionAmounts = .{};
            inline for (comptime std.meta.fieldNames(Memory.AdmissionAmounts)) |name| @field(converted, name) = @field(value.*, name);
            return converted;
        }
        fn retainContext(raw: *anyopaque) callconv(.c) u8 {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            self.references += 1;
            return 1;
        }
        fn releaseContext(raw: *anyopaque) callconv(.c) void {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            std.debug.assert(self.references > 0);
            self.references -= 1;
        }
        fn reserve(raw: *anyopaque, value: *const inference_bridge.AdmissionAmounts, lease_id: *usize) callconv(.c) inference_bridge.Status {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            for (&self.leases, 0..) |*slot, index| if (slot.* == null) {
                slot.* = self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 8 << 30, .backend_limit_bytes = 8 << 30, .combined_limit_bytes = 16 << 30 }, amounts(value), false) catch |err| return inference_bridge.statusFromError(err);
                self.reservations += 1;
                lease_id.* = index + 1;
                return .ok;
            };
            return inference_bridge.statusFromError(error.ResourceLimitExceeded);
        }
        fn retain(raw: *anyopaque, lease_id: usize, value: *const inference_bridge.AdmissionAmounts) callconv(.c) inference_bridge.Status {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            std.debug.assert(lease_id > 0 and lease_id <= self.leases.len);
            if (self.leases[lease_id - 1]) |*lease| {
                lease.retain(amounts(value)) catch |err| return inference_bridge.statusFromError(err);
                return .ok;
            }
            unreachable;
        }
        fn release(raw: *anyopaque, lease_id: usize) callconv(.c) void {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            std.debug.assert(lease_id > 0 and lease_id <= self.leases.len);
            self.leases[lease_id - 1].?.release();
            self.leases[lease_id - 1] = null;
        }
        fn observePrompt(raw: *anyopaque, _: usize, previous: u64, next: u64) callconv(.c) u8 {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            self.prompt_bytes = self.prompt_bytes - previous + next;
            return 1;
        }
        fn observeTokenizer(raw: *anyopaque, _: usize, previous: u64, next: u64) callconv(.c) u8 {
            const self = from(raw);
            self.lock();
            defer self.mutex.unlock();
            self.tokenizer_bytes = self.tokenizer_bytes - previous + next;
            return 1;
        }
        fn verifyReleased(self: *@This()) void {
            std.debug.assert(self.references == 0 and self.prompt_bytes == 0 and self.tokenizer_bytes == 0);
            for (self.leases) |lease| std.debug.assert(lease == null);
            std.debug.assert(std.meta.eql(self.controller.snapshot(), Memory.AdmissionAmounts{}));
        }
    };
    const budget_owner = try a.create(Owner);
    budget_owner.* = .{};
    defer a.destroy(budget_owner);
    defer budget_owner.verifyReleased();
    var out: ?*anyopaque = null;
    const handle = try linkedInferenceCreate(&.{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = root.ptr,
        .data_dir_len = root.len,
        .models_dir = .init(std.fs.path.dirname(model_path).?),
        .ml_dir = .init(root),
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .init(policy),
        .s3_credentials_json = .{},
        .runtime_config_json = .init("{}"),
        .executor = .init(&io),
        .out_handle = &out,
        .execution_host = .embedded,
    });
    defer linkedInferenceDestroy(handle);
    const budget = inference_bridge.ResourceBudget{
        .abi_version = inference_bridge.abi_version,
        .context = budget_owner,
        .retain_context = Owner.retainContext,
        .release_context = Owner.releaseContext,
        .reserve_admission = Owner.reserve,
        .retain_admission = Owner.retain,
        .release_admission = Owner.release,
        .observe_prompt_cache = Owner.observePrompt,
        .observe_tokenizer_cache = Owner.observeTokenizer,
    };
    try linkedInferenceConfigure(&.{ .abi_version = inference_bridge.abi_version, .handle = handle, .resource_budget = &budget });
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    state.node.config.allow_unknown_models = true;
    state.node.session_manager.required_backend = if (@import("builtin").os.tag == .macos) .metal else .native;
    state.node.model_manager.session_manager.required_backend = state.node.session_manager.required_backend;
    try std.testing.expect(state.chunk_request_probe == null);
    const Invoke = struct {
        fn call(comptime T: type, allocator: std.mem.Allocator, owner: *anyopaque, supplied_request: ChunkInputRequest) !std.json.Parsed(T) {
            const body = try std.json.Stringify.valueAlloc(allocator, supplied_request, .{});
            defer allocator.free(body);
            var response: ?*anyopaque = null;
            var json: inference_bridge.String = undefined;
            try linkedInferenceInvokeProvider(&.{
                .abi_version = inference_bridge.abi_version,
                .handle = owner,
                .operation = @backingInt(inference_bridge.ProviderOperation.chunk_input),
                .request_json = .init(body),
                .deadline_ns = platform_time.monotonicNs() + 180 * std.time.ns_per_s,
                .has_deadline = 1,
                .out_response_handle = &response,
                .out_response_json = &json,
            });
            defer linkedInferenceDestroyProviderResponse(response.?);
            return std.json.parseFromSlice(T, allocator, json.slice(), .{ .allocate = .alloc_always });
        }
        fn verify(chunks: []const inference_chunker.Chunk) !void {
            try std.testing.expect(chunks.len != 0);
            for (chunks) |chunk| {
                const metadata = chunk.metadata.?;
                try std.testing.expect(metadata.embedding_error == null);
                try std.testing.expectEqual(@as(usize, 64), metadata.model_identity.len);
                try std.testing.expectEqual(@as(usize, 64), metadata.model_revision.len);
                const vector = metadata.embedding.?;
                try std.testing.expect(vector.len > 0);
                var norm: f64 = 0;
                for (vector) |value| {
                    try std.testing.expect(std.math.isFinite(value));
                    norm += @as(f64, value) * value;
                }
                try std.testing.expect(norm > 0);
            }
        }
    };
    var request = ChunkInputRequest{
        .model = "fixed",
        .input = .{ .source = .{ .uri = uri, .mime_type = "audio/wav", .version = &version, .version_kind = .file_sha256, .length = wav.len } },
        .config = .{ .provider = .antfly, .max_chunks = 16, .embedding = .{ .model = std.fs.path.basename(model_path), .execute = true }, .policy = .{ .window_ns = 50 * std.time.ns_per_ms, .step_ns = 50 * std.time.ns_per_ms } },
    };
    for ([_]usize{ 128, 1024 }) |mib| {
        state.node.config.chunking_limits.max_working_bytes = mib * 1024 * 1024;
        request.config.page = false;
        request.config.replay = null;
        request.config.max_chunks = 16;
        var full = try Invoke.call([]inference_chunker.Chunk, a, handle, request);
        defer full.deinit();
        try Invoke.verify(full.value);
        try std.testing.expectEqual(@as(usize, 4), full.value.len);
        request.config.page = true;
        request.config.max_chunks = 1;
        var page = try Invoke.call(inference_chunker.types.ChunkPage, a, handle, request);
        defer page.deinit();
        try Invoke.verify(page.value.chunks);
        try std.testing.expect(!page.value.complete);
        try std.testing.expectEqual(@as(u64, 1), page.value.covered_through_ordinal);
        request.config.page = false;
        request.config.replay = .{ .plan_id = page.value.plan_id, .source_fingerprint = page.value.source_fingerprint, .source_version = page.value.source_version, .ordinal = 0 };
        var replay = try Invoke.call([]inference_chunker.Chunk, a, handle, request);
        defer replay.deinit();
        try Invoke.verify(replay.value);
        try std.testing.expectEqual(@as(usize, 1), replay.value.len);
        const expected = page.value.chunks[0].metadata.?;
        const actual = replay.value[0].metadata.?;
        try std.testing.expectEqualStrings(expected.plan_id, actual.plan_id);
        try std.testing.expectEqualDeep(expected.descriptor.coordinates, actual.descriptor.coordinates);
        try std.testing.expectEqual(expected.embedding.?.len, actual.embedding.?.len);
        for (expected.embedding.?, actual.embedding.?) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.00001);
        try std.testing.expectEqual(@as(usize, 0), state.node.inference_admission.inFlightUnits());
    }
    try std.testing.expect(budget_owner.reservations > 0);
    state.node.config.chunking_limits.max_working_bytes = 1;
    request.config.replay = null;
    request.config.page = false;
    try std.testing.expectError(error.SharedAdmissionExceeded, Invoke.call([]inference_chunker.Chunk, a, handle, request));
    try std.testing.expectEqual(@as(usize, 0), state.node.inference_admission.inFlightUnits());
}

test "standalone chunk minimum content survives the real provider ABI" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    const io = std.testing.io;
    var out: ?*anyopaque = null;
    const handle = try linkedInferenceCreate(&.{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = path.ptr,
        .data_dir_len = path.len,
        .models_dir = .init(path),
        .ml_dir = .init(path),
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .{},
        .s3_credentials_json = .{},
        .runtime_config_json = .init("{}"),
        .executor = .init(&io),
        .out_handle = &out,
    });
    defer linkedInferenceDestroy(handle);
    const cases = [_]struct { text: []const u8, minimum: u32, count: usize }{
        .{ .text = "C-8", .minimum = 16, .count = 0 },
        .{ .text = "replace all six gyroscopes", .minimum = 16, .count = 1 },
        .{ .text = "C-8", .minimum = 0, .count = 1 },
    };
    for (cases) |case| {
        const request = try std.json.Stringify.valueAlloc(a, ChunkInputRequest{
            .model = "fixed",
            .input = .{ .text = case.text },
            .config = .{ .provider = .antfly, .text = .{ .target_tokens = 128, .min_chars = case.minimum } },
        }, .{});
        defer a.free(request);
        var response: ?*anyopaque = null;
        var json: inference_bridge.String = undefined;
        try linkedInferenceInvokeProvider(&.{
            .abi_version = inference_bridge.abi_version,
            .handle = handle,
            .operation = @backingInt(inference_bridge.ProviderOperation.chunk_input),
            .request_json = .init(request),
            .deadline_ns = 0,
            .has_deadline = 0,
            .out_response_handle = &response,
            .out_response_json = &json,
        });
        defer linkedInferenceDestroyProviderResponse(response.?);
        var chunks = try std.json.parseFromSlice([]inference_chunker.Chunk, a, json.slice(), .{});
        defer chunks.deinit();
        try std.testing.expectEqual(case.count, chunks.value.len);
        if (case.count != 0) try std.testing.expectEqualStrings(case.text, chunks.value[0].text.?);

        const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
        const direct = try state.node.chunkInputDirect(a, "fixed", .{ .text = case.text }, .{
            .text = .{ .target_tokens = 128, .min_chars = case.minimum },
        });
        defer inference_chunker.types.freeChunks(a, direct);
        try std.testing.expectEqual(chunks.value.len, direct.len);

        const http_body = try std.json.Stringify.valueAlloc(a, .{
            .input = case.text,
            .config = .{ .text = .{ .target_tokens = 128, .min_chars = case.minimum } },
        }, .{});
        defer a.free(http_body);
        var http_request = try httpx.Request.init(a, .POST, "/ai/v1/chunk");
        defer http_request.deinit();
        http_request.body = http_body;
        var ctx = httpx.Context.init(a, io, &http_request);
        defer ctx.deinit();
        // Warm requests must not allocate another owner-held vocabulary,
        // including when the minimum rule rejects the whole source.
        var no_cache_allocations = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        const owner_allocator = state.node.allocator;
        if (state.node.fixed_chunk_runtime.tokenizer != null) state.node.allocator = no_cache_allocations.allocator();
        defer state.node.allocator = owner_allocator;
        var http_response = try state.node.chunkText(&ctx);
        defer http_response.deinit();
        try std.testing.expectEqual(@as(u16, 200), http_response.status.code);
        var http_chunks = try std.json.parseFromSlice(std.json.Value, a, http_response.body.?, .{});
        defer http_chunks.deinit();
        try std.testing.expectEqual(@as(usize, 0), no_cache_allocations.allocated_bytes);
        const usage = http_chunks.value.object.get("usage").?.object;
        try std.testing.expectEqual(@as(i64, @intCast(try inference_chunker.fixed_text.countTextTokens(a, case.text))), usage.get("prompt_tokens").?.integer);
        const data = http_chunks.value.object.get("data").?.array.items;
        try std.testing.expectEqual(chunks.value.len, data.len);
        for (chunks.value, direct, data) |abi_chunk, direct_chunk, http_chunk| {
            try std.testing.expectEqualStrings(abi_chunk.text.?, direct_chunk.text.?);
            try std.testing.expectEqualStrings(abi_chunk.text.?, http_chunk.object.get("text").?.string);
            try std.testing.expectEqual(abi_chunk.id, direct_chunk.id);
            try std.testing.expectEqual(abi_chunk.start_char, direct_chunk.start_char);
            try std.testing.expectEqual(abi_chunk.end_char, direct_chunk.end_char);
            try std.testing.expectEqual(@as(i64, abi_chunk.id), http_chunk.object.get("id").?.integer);
            try std.testing.expectEqual(@as(i64, @intCast(abi_chunk.start_char.?)), http_chunk.object.get("start_char").?.integer);
            try std.testing.expectEqual(@as(i64, @intCast(abi_chunk.end_char.?)), http_chunk.object.get("end_char").?.integer);
        }
    }
}

test "linked embedding audio MIME hints match public and native grouped vectors" {
    const env = @import("antfly_platform").env;
    const fixture_path = env.getenv("ANTFLY_AUDIO_PARITY_MP3") orelse return error.SkipZigTest;
    const model = env.getenv("ANTFLY_EMBEDDINGGEMMA2_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const source = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, fixture_path, a, .limited(1024 * 1024));
    defer a.free(source);
    const padded = try a.alloc(u8, source.len + 1);
    defer a.free(padded);
    padded[0] = 0;
    @memcpy(padded[1..], source);
    try std.testing.expect(inference.pipelines.audio.detectFormat(padded) == null);
    var node = try inference.server.Node.init(a, .{ .models_dir = std.fs.path.dirname(model).?, .allow_unknown_models = true, .process_termination_available = true });
    defer node.deinit();
    try node.attachIo(std.testing.io);
    node.session_manager.required_backend = if (@import("builtin").os.tag == .macos) .metal else .native;
    node.model_manager.session_manager.required_backend = node.session_manager.required_backend;
    const name = std.fs.path.basename(model);
    const encoded = try a.alloc(u8, std.base64.standard.Encoder.calcSize(padded.len));
    defer a.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, padded);
    const body = try std.json.Stringify.valueAlloc(a, .{ .model = name, .task_type = "RETRIEVAL_QUERY", .input = .{.{ .content = .{ .{ .type = "text", .text = "Describe this tone" }, .{ .type = "media", .mime_type = "audio/mpeg", .data = encoded } } }} }, .{});
    defer a.free(body);
    var request = try httpx.Request.init(a, .POST, "/ai/v1/embed");
    defer request.deinit();
    request.body = body;
    var ctx = httpx.Context.init(a, std.testing.io, &request);
    defer ctx.deinit();
    var response = try node.createEmbedding(&ctx);
    defer response.deinit();
    if (response.status.code != 200) std.debug.print("audio MIME parity status={d} body={s}\n", .{ response.status.code, response.body orelse "" });
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, response.body.?, .{});
    defer parsed.deinit();
    const values = parsed.value.object.get("data").?.array.items[0].object.get("embedding").?.array.items;
    const revision = (try localModelCapabilities(&node, std.testing.io, name, .embed)).model_revision;
    const vectors = try localAntflyEmbedDensePartsWithExecutionContext(&node, a, name, &.{ .{ .text = "Describe this tone" }, .{ .binary = .{ .mime_type = "audio/mpeg", .data = padded } } }, true, revision, std.testing.io, .{ .deadline_ns = platform_time.monotonicNs() + 120 * std.time.ns_per_s }, "RETRIEVAL_QUERY", null);
    defer {
        for (vectors) |vector| a.free(vector);
        a.free(vectors);
    }
    try std.testing.expectEqual(@as(usize, 1), vectors.len);
    try std.testing.expectEqual(values.len, vectors[0].len);
    for (values, vectors[0]) |value, actual| {
        const expected: f32 = switch (value) {
            .float => @floatCast(value.float),
            .integer => @floatFromInt(value.integer),
            else => return error.InvalidEmbeddingResponse,
        };
        try std.testing.expectApproxEqAbs(expected, actual, 0.001);
    }
    // Decoder policy is request-local on the real grouped backend too.
    var handle = try node.model_manager.acquireFromDirWithControl(model, .{ .io = std.testing.io });
    defer handle.release();
    const loaded = handle.get();
    const grouped = inference.embedding_gemma2_pipeline;
    try std.testing.expectError(error.AudioTooLarge, grouped.embed(a, loaded.session, loaded.getTokenizer(), .{ .content = &.{ .{ .text = "Describe this tone" }, .{ .audio = .{ .bytes = padded, .decode_options = .{ .mime_hint = "audio/mpeg" } } } } }, .{ .max_audio_decode_working_bytes = 1 }, loaded.embeddingExecutionLock(), node.bindExecutionControl(std.testing.io, .{})));
    try std.testing.expectEqual(@as(usize, 0), node.inference_admission.inFlightUnits());
}

test "local source policy reload reaches the real provider ABI with finite deadlines" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "media", .data = "0123456789" });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const uri = try std.fmt.allocPrint(a, "file://{s}/media", .{root});
    defer a.free(uri);
    const paths = [_][]u8{root};
    const allowed = try std.json.Stringify.valueAlloc(a, .{ .allowed_paths = paths }, .{});
    defer a.free(allowed);
    const Publisher = struct {
        json: []const u8 = "{\"allowed_paths\":[]}",
        failed: bool = false,
        fn acquire(raw: ?*anyopaque, out: *inference_bridge.String) callconv(.c) inference_bridge.Status {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.failed) return inference_bridge.statusFromError(error.ResourceTemporarilyUnavailable);
            out.* = .init(self.json);
            return .ok;
        }
        fn release(_: ?*anyopaque, _: inference_bridge.String) callconv(.c) void {}
    };
    var publisher: Publisher = .{};
    var out: ?*anyopaque = null;
    const handle = try linkedInferenceCreate(&.{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = root.ptr,
        .data_dir_len = root.len,
        .models_dir = .init(root),
        .ml_dir = .init(root),
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .init("{\"allowed_paths\":[]}"),
        .s3_credentials_json = .{},
        .runtime_config_json = .init("{}"),
        .executor = .init(&io),
        .out_handle = &out,
        .execution_host = .embedded,
        .content_security_source = .{ .context = &publisher, .acquire = Publisher.acquire, .release = Publisher.release },
    });
    defer linkedInferenceDestroy(handle);
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    // Admission uses a local test owner; request decoding and callback dispatch
    // remain the production ABI implementation, including policy acquisition.
    state.node.deinit();
    state.node = try inference.server.Node.init(a, .{ .models_dir = root, .native_call_policy = .in_process, .content_security = .{ .allowed_paths = &.{} } });
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("0123456789", &digest, .{});
    const version = std.fmt.bytesToHex(digest, .lower);
    const request = try std.json.Stringify.valueAlloc(a, ChunkInputRequest{ .model = "", .input = .{ .source = .{ .uri = uri, .mime_type = "video/mp4", .version = &version, .version_kind = .file_sha256, .length = 10 } }, .config = .{ .provider = .antfly, .page = true, .max_chunks = 1, .embedding = .{ .model = "" } } }, .{});
    defer a.free(request);
    var response: ?*anyopaque = null;
    var json: inference_bridge.String = undefined;
    const invoke = inference_bridge.ProviderInvokeContext{ .abi_version = inference_bridge.abi_version, .handle = handle, .operation = @backingInt(inference_bridge.ProviderOperation.chunk_input), .request_json = .init(request), .deadline_ns = platform_time.monotonicNs() + 60 * std.time.ns_per_s, .has_deadline = 1, .out_response_handle = &response, .out_response_json = &json };
    try std.testing.expectError(error.PathNotAllowed, linkedInferenceInvokeProvider(&invoke));
    publisher.json = allowed;
    try std.testing.expectError(error.InvalidChunkModel, linkedInferenceInvokeProvider(&invoke));
    publisher.json = "{\"allowed_paths\":[]}";
    try std.testing.expectError(error.PathNotAllowed, linkedInferenceInvokeProvider(&invoke));
    publisher.failed = true;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, linkedInferenceInvokeProvider(&invoke));
    try std.testing.expect(response == null);
}

test "content security snapshot startup owns policy credentials and runtime strings" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const policy = try a.dupe(u8, "{\"allowed_paths\":[\"/owned\"],\"user_agent\":\"owned-agent\"}");
    defer a.free(policy);
    const credentials = try a.dupe(u8, "{\"endpoint\":\"owned-endpoint\"}");
    defer a.free(credentials);
    const runtime = try a.dupe(u8, "{\"worker_environment\":[{\"name\":\"OWNED_NAME\",\"value\":\"owned-value\"}]}");
    defer a.free(runtime);
    var out: ?*anyopaque = null;
    const handle = try linkedInferenceCreate(&.{
        .abi_version = inference_bridge.abi_version,
        .data_dir_ptr = root.ptr,
        .data_dir_len = root.len,
        .models_dir = .init(root),
        .ml_dir = .init(root),
        .host_limit_bytes = 0,
        .backend_limit_bytes = 0,
        .combined_limit_bytes = 0,
        .kv_limit_bytes = 0,
        .scratch_limit_bytes = 0,
        .process_memory_limit_bytes = 0,
        .preload_ptr = null,
        .preload_len = 0,
        .keep_alive = .{},
        .max_loaded_models = 0,
        .has_max_loaded_models = 0,
        .content_security_json = .init(policy),
        .s3_credentials_json = .init(credentials),
        .runtime_config_json = .init(runtime),
        .executor = .init(&io),
        .out_handle = &out,
        .execution_host = .embedded,
    });
    defer linkedInferenceDestroy(handle);
    @memset(policy, 'x');
    @memset(credentials, 'x');
    @memset(runtime, 'x');
    const state: *LinkedInferenceState = @ptrCast(@alignCast(handle));
    try std.testing.expectEqualStrings("/owned", state.content_security.?.value.allowed_paths.?[0]);
    try std.testing.expectEqualStrings("owned-agent", state.content_security.?.value.user_agent.?);
    try std.testing.expectEqualStrings("owned-endpoint", state.s3_credentials.?.value.endpoint.?);
    try std.testing.expectEqualStrings("OWNED_NAME", state.runtime_config.value.worker_environment[0].name);
    try std.testing.expectEqualStrings("owned-value", state.runtime_config.value.worker_environment[0].value);
}

test "commit requirements sparse host operation preserves execution revision" {
    const a = std.testing.allocator;
    const revision: [32]u8 = @splat(7);
    const metadata = try std.json.Stringify.valueAlloc(a, ModelTextsRequest{ .model = "sparse", .texts = &.{"source"}, .model_revision = revision }, .{});
    defer a.free(metadata);
    var parsed = try std.json.parseFromSlice(ModelTextsRequest, a, metadata, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(revision, parsed.value.model_revision.?);
    try std.testing.expectEqual(@as(c_int, 25), @backingInt(inference_bridge.ProviderOperation.embed_sparse_texts_with_context));
}

/// Exercise a consumer's post-dispatch cancellation fence with a real host
/// response allocated by the test allocator. A missed destructor leaks here.
pub fn testCanceledHttpResponseConsumer(invoke: *const fn (*anyopaque, http_abi.CancellationView) anyerror!void) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Handler = struct {
        canceled: bool = false,
        calls: usize = 0,
        fn requested(raw: ?*const anyopaque) callconv(.c) u8 {
            const self: *const @This() = @ptrCast(@alignCast(raw.?));
            return @intFromBool(self.canceled);
        }
        fn run(self: *@This(), ctx: *httpx.Context) !httpx.Response {
            self.calls += 1;
            var response = try httpx.Response.fromText(ctx.allocator, 200, "owned response");
            errdefer response.deinit();
            self.canceled = self.calls == 1;
            return response;
        }
    };
    var handler = Handler{};
    var state = LinkedInferenceState{
        .alloc = alloc,
        .executor = try @import("antfly_runtime_abi").io_abi.Borrow.init(&io).receive(),
        .io = io,
        .node = undefined, // Manifest and handler are supplied; no model runs.
        .warm_models = undefined,
        .content_security = null,
        .s3_credentials = null,
        .runtime_config = undefined,
        .owned_models_dir = null,
        .owned_ml_dir = null,
        .route_validator = undefined,
        .route_manifest_ready = true,
    };
    defer state.route_manifest.deinit(alloc);
    var route = RouteState{ .owner = &state, .handler = httpx.Handler.bind(&handler, Handler.run), .path = "/ai/v1/generate" };
    try state.route_manifest.append(alloc, .{ .route_handle = &route, .method = .post, .path = .init(route.path), .request_body = .buffered, .streaming_response = 0 });
    try std.testing.expectError(error.Canceled, invoke(&state, .{ .context = &handler, .is_cancelled = Handler.requested }));
    handler.canceled = false;
    try invoke(&state, .{ .context = &handler, .is_cancelled = Handler.requested });
    try std.testing.expectEqual(@as(usize, 2), handler.calls);
}
