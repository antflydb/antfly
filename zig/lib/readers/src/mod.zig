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
pub const pipeline_metrics = @import("antfly_platform").document_pipeline_metrics;
pub const document_runs = @import("antfly_document_runs");
pub const document_failure = @import("document_failure.zig");
const httpx = @import("httpx");
const google_auth = @import("antfly_google").auth;
const inference_api = @import("inference_api");
const hosted = @import("hosted_response.zig");
const config = @import("antfly_reader_config");
const data_uri = @import("antfly_scraping").data_uri;
const antfly_image = @import("antfly_image");

const Allocator = std.mem.Allocator;
const vertex_auth_scope = "https://www.googleapis.com/auth/cloud-platform";

fn responseCapabilityStale(response: httpx.Response) bool {
    if (response.status.code != 409) return false;
    const value = response.headers.get("X-Antfly-Capability-Stale") orelse return false;
    return std.ascii.eqlIgnoreCase(std.mem.trim(u8, value, " \t"), "true");
}

fn readHttpStatusError(status: u16, capability_stale: bool) anyerror {
    if (status == 429) return error.InferenceUpstreamRateLimited;
    if (status == 409 and capability_stale) return error.InferenceCapabilitiesStale;
    if (document_failure.isRequestTimeoutStatus(status)) return error.ReadRequestTimeout;
    return if (status == 409 or status == 425 or status >= 500)
        error.ReadTransientFailure
    else
        error.ReadRequestFailed;
}

const readTransportError = document_failure.readTransportError;

test "remote read transport preserves unframed document deadlines without buffering proxy bodies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Peer = struct {
        fn send(_: *anyopaque, _: document_stream.Header, _: []const u8, _: []const u8) !void {
            return error.UnexpectedRequest;
        }
    };
    var dummy: u8 = 0;
    var peer: document_stream.Remote = .{ .a = a, .io = io, .context = &dummy, .send_fn = Peer.send };
    defer peer.deinit();
    for ([_]u16{ 408, 504, 503, 524 }) |status| {
        var owner = try document_stream.Owner.init(a, io, peer.view(), "request");
        defer owner.deinit();
        var response = httpx.Response.init(a, status);
        defer response.deinit();
        if (status == 524) {
            try std.testing.expectError(error.ReadRequestTimeout, owner.startResponse(response));
            try std.testing.expectEqual(0, owner.refusal_body.capacity);
            continue;
        }
        try owner.startResponse(response);
        const block: [document_failure.max_envelope_bytes]u8 = @splat(' ');
        try owner.writeAll(&block);
        const expected: anyerror = if (status == 503) error.InferenceTransportUnavailable else error.ReadRequestTimeout;
        try std.testing.expectError(expected, owner.writeAll("x"));
        try std.testing.expectEqual(block.len, owner.refusal_body.items.len);
        try std.testing.expect(!owner.capacityRefused(null));
    }
}

test "remote read transport preserves cancellation and classifies unknown deadlines" {
    try std.testing.expectEqual(error.Canceled, readTransportError(error.Canceled));
    inline for (.{ error.Timeout, error.ConnectionTimedOut, error.DeadlineExceeded }) |err|
        try std.testing.expectEqual(error.ReadRequestTimeout, readTransportError(err));
    try std.testing.expectEqual(error.ReadRequestTimeout, readAntflyHttpError(std.testing.allocator, null, 408, false, ""));
}

fn readAntflyHttpError(alloc: Allocator, retry_after_ms: ?*?u64, status: u16, capability_stale: bool, body: []const u8) anyerror {
    return readClassifiedHttpError(alloc, status, capability_stale, body, document_failure.capacityReason(alloc, status, body, retry_after_ms));
}

test "read image geometry does not retry a rejected crop on mixed versions" {
    const a = std.testing.allocator;
    const old = "{\"error\":\"INFERENCE_FAILED\",\"message\":\"InvalidImageDimensions\"}";
    try std.testing.expectEqual(error.InvalidImageDimensions, readAntflyHttpError(a, null, 500, false, old));
    try std.testing.expect(!document_failure.fromResponse(a, 500, old).retryable);
    try std.testing.expectEqual(error.ImageAspectRatioExceeded, readAntflyHttpError(a, null, 400, false, "{\"error\":\"ImageAspectRatioExceeded\",\"retryable\":false}"));
    try std.testing.expectEqual(error.ReadTransientFailure, readAntflyHttpError(a, null, 503, false, old));
    for ([_][]const u8{
        "{\"error\":\"INFERENCE_FAILED\",\"message\":\"InvalidImageDimensions\",\"retryable\":true}",
        "{\"error\":\"INFERENCE_FAILED\",\"message\":\"InvalidImageDimensions\",\"message\":\"Timeout\"}",
        "{\"error\":\"INFERENCE_FAILED\",\"message\":\"Timeout\"}",
    }) |body| try std.testing.expectEqual(error.ReadTransientFailure, readAntflyHttpError(a, null, 500, false, body));
}

fn readClassifiedHttpError(alloc: Allocator, status: u16, capability_stale: bool, body: []const u8, capacity: ?document_failure.CapacityReason) anyerror {
    if (capacity != null) return error.InferenceCapacityUnavailable;
    if (document_failure.legacyImageGeometryError(alloc, status, body)) |err| return err;
    if ((status >= 400 and status < 500 and !capability_stale and status != 429) or status == 507) {
        if (document_failure.recognized(alloc, body)) |failure| {
            if (failure.cause) |cause| {
                if (!failure.retryable and (status != 507 or cause == error.MemoryBudgetExceeded)) return cause;
            }
        }
    }
    if (document_failure.readTimeout(alloc, status, body)) |err| return err;
    if (status == 413) return error.ReaderRequestTooLarge;
    if (status == 401 or status == 403) return error.InferenceEndpointAccessDenied;
    return readHttpStatusError(status, capability_stale);
}

pub fn recordAdmissionRetryAfter(response: httpx.Response, io: std.Io, retry_after_ms: ?*?u64) void {
    const out = retry_after_ms orelse return;
    const header = response.headers.get("Retry-After") orelse return;
    const now_ms: u64 = @intCast(@max(@divFloor(std.Io.Clock.real.now(io).nanoseconds, std.time.ns_per_ms), 0));
    if (@import("antfly_scraping").retryAfterMs(header, now_ms)) |delay| out.* = @max(out.* orelse 0, delay);
}

fn readAntflyResponseError(alloc: Allocator, response: httpx.Response, io: std.Io, retry_after_ms: ?*?u64) anyerror {
    var delay: ?u64 = null;
    const body = response.body orelse "";
    const capacity = document_failure.capacityReason(alloc, response.status.code, body, &delay);
    const cause = readClassifiedHttpError(alloc, response.status.code, responseCapabilityStale(response), body, capacity);
    return reportReaderResponseError(response, io, retry_after_ms, cause, capacity, delay);
}

fn reportReaderResponseError(response: httpx.Response, io: std.Io, retry_after_ms: ?*?u64, cause: anyerror, capacity: ?document_failure.CapacityReason, body_delay: ?u64) anyerror {
    var delay = body_delay;
    recordAdmissionRetryAfter(response, io, &delay);
    if (cause == error.InferenceCapacityUnavailable or cause == error.InferenceUpstreamRateLimited or cause == error.ReadModelLoadTimeout) {
        if (retry_after_ms) |out| if (delay) |ms| {
            out.* = @max(out.* orelse 0, ms);
        };
    }
    // Bodies, URLs and arbitrary header values may contain private input.
    // Restrict correlation to the two ID formats used by hosted ingress.
    std.log.info("remote reader failure status={d} cause={s} capacity_reason={s} request_id={s} retry_after_ms={?d}", .{
        response.status.code, @errorName(cause), if (capacity) |reason| @tagName(reason) else "-", readerRequestId(response.headers.get("X-Request-ID")), delay,
    });
    return cause;
}

fn readerRequestId(value: ?[]const u8) []const u8 {
    const id = value orelse return "-";
    if (id.len != 32 and id.len != 36) return "-";
    for (id, 0..) |byte, i| {
        if (id.len == 36 and (i == 8 or i == 13 or i == 18 or i == 23)) {
            if (byte != '-') return "-";
        } else if (!std.ascii.isHex(byte)) return "-";
    }
    return id;
}

test "reader logs only recognized request identifiers" {
    for ([_][]const u8{ "12345678123456789abcdef012345678", "12345678-1234-5678-9abc-def012345678" }) |id|
        try std.testing.expectEqualStrings(id, readerRequestId(id));
    try std.testing.expectEqualStrings("-", readerRequestId("12345678123456789abcdef01234567\n"));
    try std.testing.expectEqualStrings("-", readerRequestId(null));
}

test "reader preserves native OCR truncation across HTTP without accepting arbitrary errors" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "{\"error\":\"OUTPUT_TRUNCATED\"}", "{\"error\":\"ReadOutputTruncated\"}" }) |body| {
        try std.testing.expectEqual(error.ReadOutputTruncated, readAntflyHttpError(a, null, 400, false, body));
        try std.testing.expectEqual(error.ReadTransientFailure, readAntflyHttpError(a, null, 503, false, body));
    }
    for ([_][]const u8{ "invalid", "{}", "{\"error\":\"private error\"}", "{\"error\":\"OUTPUT_TRUNCATED\",\"error\":\"Timeout\"}" }) |body|
        try std.testing.expectEqual(error.ReadRequestFailed, readAntflyHttpError(a, null, 400, false, body));
    try std.testing.expectEqual(error.ReadRequestFailed, readAntflyHttpError(a, null, 400, false, &@as([4097]u8, @splat(' '))));
    try std.testing.expectEqual(error.InferenceCapabilitiesStale, readAntflyHttpError(a, null, 409, true, "{}"));
    try std.testing.expectEqual(error.ReaderRequestTooLarge, readAntflyHttpError(a, null, 413, false, "{}"));
}

test "reader classifies retryable HTTP statuses" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(error.ReadExecutionTimeout, readAntflyHttpError(a, null, 504, false,
        \\{"error":"INFERENCE_TIMEOUT","phase":"executing","retryable":true}
    ));
    try std.testing.expectEqual(error.ReadRequestTimeout, readAntflyHttpError(a, null, 504, false, "gateway"));
    try std.testing.expectEqual(error.ReadRequestTimeout, readAntflyHttpError(a, null, 524, false, "gateway"));
    try std.testing.expect(readHttpStatusError(429, false) == error.InferenceUpstreamRateLimited);
    try std.testing.expect(readHttpStatusError(503, false) == error.ReadTransientFailure);
    try std.testing.expect(readHttpStatusError(400, false) == error.ReadRequestFailed);
    try std.testing.expect(readHttpStatusError(409, false) == error.ReadTransientFailure);
    try std.testing.expect(readHttpStatusError(409, true) == error.InferenceCapabilitiesStale);
}

pub const Provider = config.Provider;

pub fn defaultRemoteBaseUrl(provider: Provider) ?[]const u8 {
    return switch (provider) {
        .openai => "https://api.openai.com/v1",
        .vertex => "https://aiplatform.googleapis.com/v1",
        .antfly, .apple, .cloudflare => null,
    };
}
pub const Config = config.Config;
pub const max_output_tokens = config.max_output_tokens;
pub const apple = @import("apple.zig");

/// Validated, borrowed MIME essence shared by transport and source adapters.
/// Parameters do not participate in media dispatch; the bytes still establish
/// the actual image format at the source boundary.
pub fn mediaTypeEssence(value: []const u8) ![]const u8 {
    return data_uri.mediaTypeEssence(value);
}

/// An audio source normalized to a URL. `inline_data` is set for a data URI
/// and is the evidence that its whole payload was validated here, once; the
/// caller passes it on instead of validating the same bytes again.
pub const AudioSource = struct {
    url: []const u8,
    inline_data: ?data_uri.Validated = null,
};

/// Normalize all audio transports to a source URL. Complete URLs are borrowed;
/// a bare base64 recording is wrapped using the caller's invocation arena.
pub fn audioSource(a: Allocator, value: []const u8) !AudioSource {
    if (value.len == 0) return error.InvalidDocumentSource;
    const remote = std.ascii.startsWithIgnoreCase(value, "https://") or
        std.ascii.startsWithIgnoreCase(value, "http://") or
        std.ascii.startsWithIgnoreCase(value, "s3://");
    const url = if (data_uri.hasScheme(value) or remote) value else try std.fmt.allocPrint(a, "data:application/octet-stream;base64,{s}", .{value});
    return .{ .url = url, .inline_data = if (data_uri.hasScheme(url)) try data_uri.validate(url) else null };
}

pub fn audioSourceUrl(a: Allocator, value: []const u8) ![]const u8 {
    return (try audioSource(a, value)).url;
}

pub const InlineContentTrust = enum {
    untrusted,
    trusted_internal,
};

pub const DocumentSource = struct {
    /// Clockwise image-edge corners: top-left, top-right, bottom-right, bottom-left.
    quadrilateral: ?[4][2]f64 = null,
    id: []const u8,
    url: []const u8,
    media_type: []const u8,
    pages: ?[]const usize = null,
    include_notes: bool = false,
    include_hidden: bool = false,
};
pub const Task = enum { read, detect };
pub const Request = struct {
    task: Task = .read,
    /// Combining independent work requires a discovered per-item contract.
    require_batch_contract: bool = false,
    /// Base64 or data URI audio (including audio tracks in video containers).
    audio: ?[]const u8 = null,
    audio_options: ?inference_api.AudioReadOptions = null,
    images: []const []const u8 = &.{},
    documents: []const DocumentSource = &.{},
    prompt: ?[]const u8 = null,
    max_tokens: ?i64 = null,
    /// Trust applies only to inline `data:` image content. Network locations
    /// always retain the configured download policy.
    inline_content_trust: InlineContentTrust = .untrusted,
    /// Stable source fingerprint for opt-in inference profiling. Remote reader
    /// providers deliberately do not serialize this internal-only value.
    source_fingerprint: ?[]const u8 = null,
    /// Route-owned hard response ceiling. Null delegates to the client-wide
    /// ceiling for callers that do not participate in bounded orchestration.
    max_response_bytes: ?usize = null,
};

/// Borrowed encoded image bytes for trusted in-process producers. This avoids
/// converting renderer output to a data URI only to parse and decode it again.
pub const EncodedImage = struct {
    bytes: []const u8,
    mime_type: []const u8,
    /// Per-item provenance survives cross-document provider batches. These
    /// fields are diagnostic identity, not model input.
    item_id: []const u8 = "",
    source_fingerprint: ?[]const u8 = null,
    page_number: ?u32 = null,
};

/// Opt in to per-image completion status on the framed Antfly transport.
/// Older servers ignore this and retain the strict whole-request error.
pub const completion_header = "X-Antfly-Read-Completion";

pub fn itemCompletionRequested(framed: bool, value: ?[]const u8) bool {
    return framed and std.mem.eql(u8, value orelse "", "per-item");
}

pub const EncodedRequest = struct {
    task: Task = .read,
    /// Combining independent work requires a discovered per-item contract.
    require_batch_contract: bool = false,
    /// Composition may inspect incomplete output; ordinary callers keep strict behavior.
    allow_incomplete: bool = false,
    images: []const EncodedImage,
    prompt: ?[]const u8 = null,
    max_tokens: ?i64 = null,
    source_fingerprint: ?[]const u8 = null,
    max_response_bytes: ?usize = null,
};

/// Task-neutral physical raster attachment specialized into a reader request.
/// The underlying bytes and identity remain borrowed for this synchronous
/// invocation and may not be retained by a provider.
pub const RasterImage = antfly_image.BorrowedRasterAttachment;

pub const RasterRequest = struct {
    images: []const RasterImage,
    prompt: ?[]const u8 = null,
    max_tokens: ?i64 = null,
    source_fingerprint: ?[]const u8 = null,
    max_response_bytes: ?usize = null,
};

pub fn validateRasterRequest(request: RasterRequest) !void {
    if (request.images.len == 0) return error.ReadBatchTooLarge;
    for (request.images) |image| try image.validate();
}

/// Validate the shared in-process encoded-image contract before execution
/// mode selection. Keeping this here prevents embedded and standalone readers
/// from accepting different requests.
pub fn validateEncodedRequest(request: EncodedRequest) !void {
    if (request.images.len == 0) return error.ReadBatchTooLarge;
    for (request.images) |image| {
        if (image.bytes.len == 0) return error.InvalidImageInput;
        const mime_type = std.mem.trim(u8, image.mime_type, &std.ascii.whitespace);
        if (mime_type.len != image.mime_type.len) return error.InvalidArguments;
        const essence = mediaTypeEssence(mime_type) catch return error.InvalidArguments;
        if (!std.ascii.startsWithIgnoreCase(essence, "image/")) {
            return error.InvalidArguments;
        }
    }
}

test "encoded reader validation is execution-mode independent" {
    const bytes = [_]u8{1};
    try std.testing.expectError(error.ReadBatchTooLarge, validateEncodedRequest(.{ .images = &.{} }));
    try validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "image/png" }} });
    try validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "IMAGE/PNG" }} });
    try validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "image/png; charset=binary" }} });
    try std.testing.expectError(
        error.InvalidImageInput,
        validateEncodedRequest(.{ .images = &.{.{ .bytes = &.{}, .mime_type = "image/png" }} }),
    );
    try std.testing.expectError(
        error.InvalidArguments,
        validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "" }} }),
    );
    try std.testing.expectError(
        error.InvalidArguments,
        validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "application/octet-stream" }} }),
    );
    try std.testing.expectError(
        error.InvalidArguments,
        validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "image/png;" }} }),
    );
    try std.testing.expectError(
        error.InvalidArguments,
        validateEncodedRequest(.{ .images = &.{.{ .bytes = &bytes, .mime_type = "image/png; codecs=\"unterminated" }} }),
    );
}

pub const Completion = enum { complete, length, unresolved };

/// Image-space evidence. Structured documents retain their complete report in document_json.
pub const Region = struct {
    polygon: ?[]const [2]f64 = null,
    text: []const u8,
    bbox: ?[4]f64 = null,
    coordinate_space: ?[]const u8 = null,
    confidence: ?f64 = null,
    label: ?[]const u8 = null,
    id: ?i64 = null,

    pub fn deinit(self: Region, a: Allocator) void {
        if (self.polygon) |points| a.free(points);
        a.free(self.text);
        if (self.coordinate_space) |v| a.free(v);
        if (self.label) |v| a.free(v);
    }
    pub fn clone(self: Region, a: Allocator) !Region {
        var copy = self;
        if (self.polygon) |points| {
            if (points.len < 3 or points.len > 64) return error.InvalidReadResultCount;
            for (points) |pt| if (!std.math.isFinite(pt[0]) or !std.math.isFinite(pt[1])) return error.InvalidReadResultCount;
            copy.polygon = try a.dupe([2]f64, points);
        }
        errdefer if (copy.polygon) |points| a.free(points);
        copy.text = try a.dupe(u8, self.text);
        errdefer a.free(copy.text);
        if (self.coordinate_space) |v| copy.coordinate_space = try a.dupe(u8, v);
        errdefer if (copy.coordinate_space) |v| a.free(v);
        if (self.label) |v| copy.label = try a.dupe(u8, v);
        return copy;
    }
};

pub fn freeRegions(a: Allocator, regions: []const Region) void {
    for (regions) |r| r.deinit(a);
    a.free(regions);
}

pub fn cloneRegions(a: Allocator, regions: []const Region) ![]const Region {
    const copy = try a.alloc(Region, regions.len);
    var n: usize = 0;
    errdefer {
        for (copy[0..n]) |r| r.deinit(a);
        a.free(copy);
    }
    for (regions) |r| {
        copy[n] = try r.clone(a);
        n += 1;
    }
    return copy;
}

pub fn regionsBytes(regions: []const Region) usize {
    var total = regions.len *| @sizeOf(Region);
    for (regions) |r| total +|= (if (r.polygon) |poly| poly.len *| @sizeOf([2]f64) else 0) +| r.text.len +| (if (r.coordinate_space) |v| v.len else 0) +| (if (r.label) |v| v.len else 0);
    return total;
}

pub const Result = struct {
    completion: Completion = .complete,
    prompt_tokens: ?usize = null,
    completion_tokens: ?usize = null,
    document_json: ?[]const u8 = null,
    text: []const u8,
    fields_json: ?[]const u8 = null,
    regions: []const Region = &.{},
    item_id: []const u8 = "",
    source_fingerprint: ?[]const u8 = null,
    page_number: ?u32 = null,
};

pub fn deinitResult(alloc: Allocator, result: *Result) void {
    alloc.free(@constCast(result.text));
    if (result.document_json) |value| alloc.free(@constCast(value));
    if (result.fields_json) |value| alloc.free(@constCast(value));
    freeRegions(alloc, result.regions);
    if (result.item_id.len > 0) alloc.free(@constCast(result.item_id));
    if (result.source_fingerprint) |value| alloc.free(@constCast(value));
    result.* = undefined;
}

pub const BatchExecution = struct {
    requested_items: usize = 0,
    native_batches: usize = 0,
    native_items: usize = 0,
    /// Actual successful decoder-step width, including peers in other requests.
    /// Zero means unobserved; it must never be inferred from request cardinality.
    max_native_step_items: usize = 0,
    serial_items: usize = 0,
    fallback_items: usize = 0,
    fallback_reason: ?[]const u8 = null,

    pub fn validate(self: @This(), item_count: usize) !void {
        const executed = std.math.add(usize, self.native_items, self.serial_items) catch
            return error.InvalidReadExecutionReport;
        if (self.requested_items != item_count or executed != item_count)
            return error.InvalidReadExecutionReport;
        if (self.fallback_items > self.serial_items) return error.InvalidReadExecutionReport;
        if (self.native_items > 0 and self.native_batches == 0) return error.InvalidReadExecutionReport;
        if (self.native_batches > self.native_items) return error.InvalidReadExecutionReport;
        if (self.fallback_items == 0 and self.fallback_reason != null)
            return error.InvalidReadExecutionReport;
    }
};

pub const BatchResult = struct {
    items: []Result,
    execution: BatchExecution,
    /// Provider-reported token counts, absent when the adapter has no usage.
    usage: ?inference_api.GenerateUsage = null,
    /// Decoded HTTP response body bytes, when the adapter uses HTTP.
    response_body_bytes: ?usize = null,

    pub fn retainedPayloadBytes(self: BatchResult) usize {
        var retained_bytes: usize = 0;
        for (self.items) |item| {
            retained_bytes +|= item.text.len +| item.item_id.len +|
                (if (item.document_json) |value| value.len else 0) +|
                (if (item.fields_json) |value| value.len else 0) +|
                regionsBytes(item.regions) +|
                (if (item.source_fingerprint) |value| value.len else 0);
        }
        return retained_bytes;
    }

    pub fn responseBytes(self: BatchResult) usize {
        return @max(self.retainedPayloadBytes(), self.response_body_bytes orelse 0);
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.items) |*item| deinitResult(alloc, item);
        alloc.free(self.items);
        self.* = undefined;
    }
};

/// Aggregate measured counters only. Text-length estimates never establish completion.
pub fn measuredUsage(items: []const Result) !?inference_api.GenerateUsage {
    var prompt: usize = 0;
    var output: usize = 0;
    var measured = false;
    for (items) |item| {
        if (item.prompt_tokens) |n| {
            prompt = try std.math.add(usize, prompt, n);
            measured = true;
        }
        if (item.completion_tokens) |n| {
            output = try std.math.add(usize, output, n);
            measured = true;
        }
    }
    if (!measured) return null;
    return .{ .prompt_tokens = std.math.cast(i64, prompt) orelse return error.InvalidReadExecutionReport, .completion_tokens = std.math.cast(i64, output) orelse return error.InvalidReadExecutionReport, .total_tokens = std.math.cast(i64, try std.math.add(usize, prompt, output)) orelse return error.InvalidReadExecutionReport };
}

pub const Reader = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        accepts_detection: bool = false,
        accepts_audio: bool = false,
        accepts_documents: bool = false,
        read: *const fn (ptr: *anyopaque, alloc: Allocator, req: Request) anyerror![]Result,
        read_reported: ?*const fn (ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!BatchResult = null,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    fn validateInput(self: Reader, req: Request) !void {
        if (req.task == .detect) {
            if (!self.vtable.accepts_detection) return error.UnsupportedReaderProvider;
            if (req.audio != null or req.documents.len != 0 or req.images.len == 0) return error.InvalidDocumentSource;
        }
        if (req.audio != null and !self.vtable.accepts_audio) return error.UnsupportedAudioInput;
        if (req.audio != null and (req.images.len > 0 or req.documents.len > 0)) return error.InvalidDocumentSource;
        if (req.documents.len > 0 and !self.vtable.accepts_documents) return error.UnsupportedDocumentFormat;
    }

    pub fn read(self: Reader, alloc: Allocator, req: Request) ![]Result {
        try self.validateInput(req);
        return try self.vtable.read(self.ptr, alloc, req);
    }

    pub fn readReported(self: Reader, alloc: Allocator, req: Request) !BatchResult {
        try self.validateInput(req);
        if (self.vtable.read_reported) |reported| return try reported(self.ptr, alloc, req);
        const items = try self.read(alloc, req);
        return .{ .items = items, .execution = .{ .requested_items = items.len, .serial_items = items.len } };
    }

    pub fn deinit(self: Reader) void {
        self.vtable.deinit(self.ptr);
    }
};

pub const Runtime = struct {
    allocator: Allocator,
    readers: std.StringArrayHashMapUnmanaged(Reader) = .{},
    default_provider: ?[]const u8 = null,

    pub fn init(alloc: Allocator) Runtime {
        return .{ .allocator = alloc };
    }

    pub fn deinit(self: *Runtime) void {
        var it = self.readers.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
        }
        self.readers.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn loadFromRegistry(self: *Runtime, http: *httpx.Client, registry: *const Registry) !void {
        var it = registry.configs.iterator();
        while (it.next()) |entry| {
            const reader = try initReader(self.allocator, http, entry.value_ptr.*);
            errdefer reader.deinit();
            try self.registerOwnedReader(entry.key_ptr.*, reader);
        }
        if (registry.default_provider) |name| {
            const idx = self.readers.getIndex(name) orelse return error.UnknownReaderProvider;
            self.default_provider = self.readers.keys()[idx];
        }
    }

    pub fn registerOwnedReader(self: *Runtime, name: []const u8, reader: Reader) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const gop = try self.readers.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            reader.deinit();
            return error.DuplicateReaderProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = reader;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn get(self: *const Runtime, name: ?[]const u8) !Reader {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultReaderProvider;
        return self.readers.get(canonicalName(resolved)) orelse return error.UnknownReaderProvider;
    }
};

threadlocal var active_runtime: ?*const Runtime = null;

pub fn setActiveRuntime(runtime: ?*const Runtime) void {
    active_runtime = runtime;
}

pub fn getActiveRuntime() ?*const Runtime {
    return active_runtime;
}

pub const Registry = struct {
    allocator: Allocator,
    configs: std.StringArrayHashMapUnmanaged(Config) = .{},
    default_provider: ?[]const u8 = null,

    pub fn init(alloc: Allocator) Registry {
        return .{ .allocator = alloc };
    }

    pub fn deinit(self: *Registry) void {
        var it = self.configs.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            deinitConfig(self.allocator, entry.value_ptr);
        }
        self.configs.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn parseFromValue(alloc: Allocator, value: std.json.Value) !Registry {
        if (value != .object) return error.InvalidReaderConfig;
        var registry = Registry.init(alloc);
        errdefer registry.deinit();
        var it = value.object.iterator();
        while (it.next()) |entry| {
            var parsed = try std.json.parseFromValue(Config, alloc, entry.value_ptr.*, .{
                .allocate = .alloc_always,
                .ignore_unknown_fields = true,
            });
            defer parsed.deinit();
            try registry.registerConfig(entry.key_ptr.*, parsed.value);
        }
        return registry;
    }

    pub fn registerConfig(self: *Registry, name: []const u8, cfg: Config) !void {
        try cfg.validateForRegistry();
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const owned = try cloneConfig(self.allocator, cfg);
        errdefer deinitConfigValue(self.allocator, owned);
        const gop = try self.configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            return error.DuplicateReaderProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn defaultProviderName(self: *const Registry) ?[]const u8 {
        return self.default_provider;
    }

    pub fn getConfig(self: *const Registry, name: ?[]const u8) !Config {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultReaderProvider;
        return self.configs.get(canonicalName(resolved)) orelse return error.UnknownReaderProvider;
    }
};

pub fn cloneConfig(alloc: Allocator, cfg: Config) !Config {
    var owned = cfg;
    inline for (.{ "account_id", "gateway_id", "model", "prompt", "api_key", "bearer_token", "capability_token", "capability_revision", "base_url", "url", "api_url", "project_id", "location", "credentials_path" }) |field| {
        @field(owned, field) = null;
    }
    owned.recognition_languages = &.{};
    errdefer deinitConfig(alloc, &owned);
    inline for (.{ "account_id", "gateway_id", "model", "prompt", "api_key", "bearer_token", "capability_token", "capability_revision", "base_url", "url", "api_url", "project_id", "location", "credentials_path" }) |field| {
        @field(owned, field) = try dupOpt(alloc, @field(cfg, field));
    }
    const languages = try alloc.alloc([]const u8, cfg.recognition_languages.len);
    var filled: usize = 0;
    errdefer {
        for (languages[0..filled]) |value| alloc.free(value);
        alloc.free(languages);
    }
    for (cfg.recognition_languages, languages) |value, *target| {
        target.* = try alloc.dupe(u8, value);
        filled += 1;
    }
    owned.recognition_languages = languages;
    return owned;
}

pub fn deinitConfig(alloc: Allocator, cfg: *Config) void {
    freeOpt(alloc, cfg.account_id);
    freeOpt(alloc, cfg.gateway_id);
    freeOpt(alloc, cfg.model);
    freeOpt(alloc, cfg.prompt);
    freeOpt(alloc, cfg.api_key);
    freeOpt(alloc, cfg.bearer_token);
    freeOpt(alloc, cfg.capability_token);
    freeOpt(alloc, cfg.capability_revision);
    freeOpt(alloc, cfg.base_url);
    freeOpt(alloc, cfg.url);
    freeOpt(alloc, cfg.api_url);
    freeOpt(alloc, cfg.project_id);
    freeOpt(alloc, cfg.location);
    freeOpt(alloc, cfg.credentials_path);
    for (cfg.recognition_languages) |value| alloc.free(value);
    alloc.free(cfg.recognition_languages);
    cfg.* = undefined;
}

fn deinitConfigValue(alloc: Allocator, cfg: Config) void {
    var owned = cfg;
    deinitConfig(alloc, &owned);
}

pub const RemoteOptions = struct {
    /// Borrowed for this invocation. Receives the longest provider admission or rate-limit delay.
    retry_after_ms: ?*?u64 = null,
    image_first: bool = false,
    json_size_hint: ?usize = null,
    max_request_bytes: ?usize = null,
    max_attachments: ?usize = null,
    max_metadata_bytes: ?usize = null,
    max_mime_bytes: ?usize = null,
    source_table: []const u8 = "",
    timeout_ms: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,
};

fn initReader(alloc: Allocator, http: *httpx.Client, cfg: Config) !Reader {
    return initReaderWithOptions(alloc, http, cfg, .{});
}

fn initReaderWithOptions(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Reader {
    try cfg.validate();
    return switch (cfg.provider) {
        .antfly => try AntflyReaderState.init(alloc, http, cfg, options),
        .cloudflare => try CloudReaderState(.cloudflare).init(alloc, http, cfg, options),
        .openai => try OpenAiReaderState.init(alloc, http, cfg, options),
        .vertex => try VertexReaderState.init(alloc, http, cfg, options),
        .apple => try AppleReaderState.init(alloc, http, cfg, options),
    };
}

pub fn readWithConfigReported(
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    request: Request,
    options: RemoteOptions,
) !BatchResult {
    const reader = try initReaderWithOptions(alloc, http, cfg, options);
    defer reader.deinit();
    return try reader.readReported(alloc, request);
}

/// Send trusted encoded image buffers to an Antfly inference node without
/// materializing data URIs. The attachment envelope is task-neutral; the JSON
/// metadata retains the public read request shape and uses reserved
/// `attachment:<index>` URLs to bind each item to its borrowed binary payload.
pub fn readEncodedWithConfigReported(
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    request: EncodedRequest,
    options: RemoteOptions,
) !BatchResult {
    if (request.task == .detect and cfg.provider != .antfly) return error.UnsupportedReaderProvider;
    if (cfg.provider == .apple) return apple.readEncoded(alloc, cfg, request, options);
    if (cfg.provider != .antfly) return error.UnsupportedReaderProvider;
    const reader = try AntflyReaderState.init(alloc, http, cfg, options);
    defer reader.deinit();
    const state: *AntflyReaderState = @ptrCast(@alignCast(reader.ptr));
    return try state.readEncodedReported(alloc, request);
}

pub fn readRasterWithConfigReported(alloc: Allocator, cfg: Config, request: RasterRequest, options: RemoteOptions) !BatchResult {
    if (cfg.provider != .apple) return error.BorrowedRasterUnsupported;
    return apple.readRasters(alloc, cfg, request, options);
}

const AppleReaderState = struct {
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    options: RemoteOptions,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Reader {
        const state = try alloc.create(AppleReaderState);
        errdefer alloc.destroy(state);
        state.* = .{ .alloc = alloc, .http = http, .cfg = try cloneConfig(alloc, cfg), .options = options };
        return .{ .ptr = state, .vtable = &.{ .read = read, .read_reported = readReported, .deinit = deinit } };
    }

    fn read(ptr: *anyopaque, alloc: Allocator, request: Request) ![]Result {
        return (try readReported(ptr, alloc, request)).items;
    }

    fn readReported(ptr: *anyopaque, alloc: Allocator, request: Request) !BatchResult {
        const state: *AppleReaderState = @ptrCast(@alignCast(ptr));
        return apple.read(alloc, state.http, state.cfg, request, state.options);
    }

    fn deinit(ptr: *anyopaque) void {
        const state: *AppleReaderState = @ptrCast(@alignCast(ptr));
        deinitConfig(state.alloc, &state.cfg);
        state.alloc.destroy(state);
    }
};

pub const ReaderWireCost = struct {
    json_bytes: usize = 0,
    framed_bytes: usize = 0,
    metadata_bytes: usize = 0,
    mime_bytes: usize = 0,
};

pub fn measureReaderWire(alloc: Allocator, cfg: Config, request: anytype) !ReaderWireCost {
    const encoded = @TypeOf(request) == EncodedRequest;
    const images = try alloc.alloc(inference_api.ImageURL, request.images.len);
    defer alloc.free(images);
    var result: ReaderWireCost = .{};
    var envelope: httpx.attachment_envelope.SizeAccumulator = .{};
    var inline_json_bytes: usize = 0;
    for (request.images, images) |image, *url| {
        if (encoded) {
            url.* = .{ .url = "" };
            const mime_json_bytes = try readerJsonSize(image.mime_type);
            inline_json_bytes +|= "data:;base64,".len +| (mime_json_bytes - 2) +| std.base64.standard.Encoder.calcSize(image.bytes.len);
            try envelope.addAttachment(image.mime_type.len, image.bytes.len);
            result.mime_bytes = @max(result.mime_bytes, image.mime_type.len);
        } else {
            if ((data_uri.parse(image) catch null)) |parsed| {
                if (parsed.encoding == .base64) {
                    // A valid base64 payload cannot require JSON escaping.
                    // The serializer still checks its size hint on execution.
                    url.* = .{ .url = "" };
                    const header = image[0 .. image.len - parsed.payload.len];
                    inline_json_bytes +|= (try readerJsonSize(header)) - 2 +| parsed.payload.len;
                    continue;
                }
            }
            url.* = .{ .url = image };
        }
    }
    const query: inference_api.ReadRequest = .{
        .model = cfg.model orelse "",
        .images = images,
        .task = if (request.task == .detect) "detect" else null,
        .prompt = request.prompt orelse cfg.prompt,
        .max_tokens = request.max_tokens orelse cfg.max_tokens,
    };
    result.json_bytes = (try readerJsonSize(query)) +| inline_json_bytes;
    if (encoded) {
        const urls = try alloc.alloc([32]u8, images.len);
        defer alloc.free(urls);
        for (images, urls, 0..) |*url, *storage, index| {
            url.url = try std.fmt.bufPrint(storage, "attachment:{d}", .{index});
        }
        result.metadata_bytes = try readerJsonSize(query);
        result.framed_bytes = try envelope.total(result.metadata_bytes);
    }
    return result;
}

test "reader discovery wire cost includes JSON escapes and full framed metadata" {
    const a = std.testing.allocator;
    const cfg: Config = .{ .provider = .antfly, .model = "reader", .prompt = "describe\npage" };
    const mime = "image/png";
    const media = "abc";
    const encoded: EncodedRequest = .{ .images = &.{.{ .mime_type = mime, .bytes = media }} };
    const costs = try measureReaderWire(a, cfg, encoded);
    const uri = "data:" ++ mime ++ ";base64,YWJj";
    const json = try encodeReadRequestAlloc(a, .{ .model = "reader", .prompt = cfg.prompt, .images = &.{.{ .url = uri }} });
    defer a.free(json);
    try std.testing.expectEqual(json.len, costs.json_bytes);
    for ([_]usize{ costs.json_bytes, costs.json_bytes - 1, costs.json_bytes + 1 }) |hint| {
        const sized = try encodeReadRequestSized(a, .{ .model = "reader", .prompt = cfg.prompt, .images = &.{.{ .url = uri }} }, hint);
        defer a.free(sized);
        try std.testing.expectEqualStrings(json, sized);
    }
    const metadata = try httpx.json.Json.stringify(a, inference_api.ReadRequest{ .model = "reader", .prompt = cfg.prompt, .images = &.{.{ .url = "attachment:0" }} });
    defer a.free(metadata);
    try std.testing.expectEqual(metadata.len, costs.metadata_bytes);
    try std.testing.expectEqual(try httpx.attachment_envelope.encodedSize(metadata, &.{.{ .mime_type = mime, .data = media }}), costs.framed_bytes);
    try std.testing.expectEqual(mime.len, costs.mime_bytes);
}

fn readerJsonSize(request: anytype) !usize {
    var buffer: [256]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&buffer);
    try std.json.Stringify.value(request, .{}, &counter.writer);
    return std.math.cast(usize, counter.fullCount()) orelse error.OutOfMemory;
}

fn encodeReadRequestAlloc(alloc: Allocator, request: inference_api.ReadRequest) ![]u8 {
    return encodeReadRequestSized(alloc, request, null);
}

fn encodeReadRequestSized(alloc: Allocator, request: inference_api.ReadRequest, size_hint: ?usize) anyerror![]u8 {
    // Data URI bodies need one exact allocation: allocating-writer growth can
    // exceed the invocation budget even when the complete request fits.
    const size = size_hint orelse try readerJsonSize(request);
    const body = try alloc.alloc(u8, size);
    var owns_body = true;
    errdefer if (owns_body) alloc.free(body);
    var writer: std.Io.Writer = .fixed(body);
    std.json.Stringify.value(request, .{}, &writer) catch |err| {
        if (size_hint != null and err == error.WriteFailed) {
            alloc.free(body);
            owns_body = false;
            return encodeReadRequestSized(alloc, request, null);
        }
        return err;
    };
    if (writer.end != body.len) return try alloc.realloc(body, writer.end);
    return body;
}

const AntflyReaderState = struct {
    /// Borrowed for this invocation. Receives the longest provider admission or rate-limit delay.
    retry_after_ms: ?*?u64 = null,
    alloc: Allocator,
    http: *httpx.Client,
    api_url: []const u8,
    auth_header: ?[2][]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
    source_table: ?[]u8 = null,
    model: []const u8,
    prompt: ?[]const u8 = null,
    max_tokens: ?i64 = null,
    timeout_ms: ?u64 = null,
    max_request_bytes: ?usize = null,
    json_size_hint: ?usize = null,
    max_attachments: ?usize = null,
    max_metadata_bytes: ?usize = null,
    max_mime_bytes: ?usize = null,
    cancellation: ?httpx.CancellationToken = null,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Reader {
        const state = try alloc.create(AntflyReaderState);
        errdefer alloc.destroy(state);
        const api_url = try alloc.dupe(u8, cfg.resolvedUrl() orelse "http://127.0.0.1:8080");
        errdefer alloc.free(api_url);
        const model = try alloc.dupe(u8, cfg.model orelse "");
        errdefer alloc.free(model);
        const prompt = try dupOpt(alloc, cfg.prompt);
        errdefer freeOpt(alloc, prompt);
        const capability_token = try dupOpt(alloc, cfg.capability_token);
        errdefer freeOpt(alloc, capability_token);
        const capability_revision = try dupOpt(alloc, cfg.capability_revision);
        errdefer freeOpt(alloc, capability_revision);
        const source_table = if (options.source_table.len > 0)
            try alloc.dupe(u8, options.source_table)
        else
            null;
        errdefer freeOpt(alloc, source_table);
        state.* = .{
            .alloc = alloc,
            .http = http,
            .api_url = api_url,
            .model = model,
            .prompt = prompt,
            .max_tokens = cfg.max_tokens,
            .capability_token = capability_token,
            .capability_revision = capability_revision,
            .source_table = source_table,
            .timeout_ms = options.timeout_ms,
            .retry_after_ms = options.retry_after_ms,
            .max_request_bytes = options.max_request_bytes,
            .json_size_hint = options.json_size_hint,
            .max_attachments = options.max_attachments,
            .max_metadata_bytes = options.max_metadata_bytes,
            .max_mime_bytes = options.max_mime_bytes,
            .cancellation = options.cancellation,
        };
        if (cfg.bearer_token orelse cfg.api_key) |token| {
            try state.setBearer(token);
        }
        return .{ .ptr = state, .vtable = &.{ .accepts_detection = true, .accepts_audio = true, .accepts_documents = true, .read = read, .read_reported = readReported, .deinit = deinit } };
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *AntflyReaderState = @ptrCast(@alignCast(ptr));
        self.alloc.free(self.api_url);
        self.alloc.free(self.model);
        freeOpt(self.alloc, self.prompt);
        if (self.auth_header) |header| self.alloc.free(header[1]);
        freeOpt(self.alloc, self.capability_token);
        freeOpt(self.alloc, self.capability_revision);
        freeOpt(self.alloc, self.source_table);
        self.alloc.destroy(self);
    }

    fn setBearer(self: *AntflyReaderState, token: []const u8) !void {
        if (self.auth_header) |header| self.alloc.free(header[1]);
        self.auth_header = .{ "Authorization", try std.fmt.allocPrint(self.alloc, "Bearer {s}", .{token}) };
    }

    pub fn read(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror![]Result {
        return (try readReported(ptr, alloc, req)).items;
    }

    fn readReported(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!BatchResult {
        const self: *AntflyReaderState = @ptrCast(@alignCast(ptr));
        if (req.documents.len > 0 or req.audio != null) {
            if (req.images.len > 0 or (req.documents.len > 0 and req.audio != null)) return error.InvalidDocumentSource;
            const body = try std.json.Stringify.valueAlloc(alloc, .{
                .model = self.model,
                .documents = if (req.documents.len > 0) @as(?[]const DocumentSource, req.documents) else null,
                .audio = req.audio,
                .audio_options = req.audio_options,
                .prompt = req.prompt orelse self.prompt,
                .max_tokens = req.max_tokens orelse self.max_tokens,
            }, .{ .emit_null_optional_fields = false });
            defer alloc.free(body);
            if (self.max_request_bytes) |limit| if (body.len > limit) return error.ReaderRequestTooLarge;
            const url = try std.fmt.allocPrint(alloc, "{s}/read", .{self.api_url});
            defer alloc.free(url);
            var headers: [5][2][]const u8 = undefined;
            var count: usize = 0;
            if (self.auth_header) |header| {
                headers[count] = header;
                count += 1;
            }
            if (self.source_table) |v| {
                headers[count] = .{ "X-Antfly-Source-Table", v };
                count += 1;
            }
            if (self.capability_token) |v| {
                headers[count] = .{ "X-Antfly-Capability-Token", v };
                count += 1;
            }
            if (self.capability_revision) |v| {
                headers[count] = .{ "X-Antfly-Capability-Revision", v };
                count += 1;
            }
            const wire_timer = pipeline_metrics.start(.reader_http);
            defer wire_timer.finish();
            var response = self.http.post(url, .{ .max_retries = 0, .json = body, .headers = headers[0..count], .timeout_ms = self.timeout_ms, .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms", .response_reserve_ms = 2000, .cancellation = self.cancellation, .max_response_size = req.max_response_bytes }) catch |err| return readTransportError(err);
            defer response.deinit();
            if (!response.ok()) return readAntflyResponseError(alloc, response, self.http.io, self.retry_after_ms);
            const response_body = response.body orelse return error.InvalidReadResultCount;
            var batch = try documentBatchResult(alloc, response_body);
            batch.response_body_bytes = response_body.len;
            return batch;
        }
        const images = try alloc.alloc(inference_api.ImageURL, req.images.len);
        defer alloc.free(images);
        for (req.images, 0..) |image, i| images[i] = .{ .url = image };

        if (self.max_request_bytes) |limit| {
            if (self.json_size_hint) |size| if (size > limit) return error.ReaderRequestTooLarge;
        }
        const body = try encodeReadRequestSized(alloc, inference_api.ReadRequest{
            .model = self.model,
            .images = images,
            .task = if (req.task == .detect) "detect" else null,
            .prompt = req.prompt orelse self.prompt,
            .max_tokens = req.max_tokens orelse self.max_tokens,
        }, self.json_size_hint);
        defer alloc.free(body);
        if (self.max_request_bytes) |limit| if (body.len > limit) return error.ReaderRequestTooLarge;

        const url = try std.fmt.allocPrint(alloc, "{s}/read", .{self.api_url});
        defer alloc.free(url);
        var header_buf: [4][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (self.auth_header) |header| {
            header_buf[header_count] = header;
            header_count += 1;
        }
        if (self.source_table) |source_table| {
            header_buf[header_count] = .{ "X-Antfly-Source-Table", source_table };
            header_count += 1;
        }
        if (self.capability_token) |token| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Token", token };
            header_count += 1;
        }
        if (self.capability_revision) |revision| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Revision", revision };
            header_count += 1;
        }
        const headers = header_buf[0..header_count];
        const wire_timer = pipeline_metrics.start(.reader_http);
        defer wire_timer.finish();
        var resp = self.http.post(url, .{
            .max_retries = 0,
            .json = body,
            .headers = headers,
            .timeout_ms = self.timeout_ms,
            .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
            .response_reserve_ms = 2000,
            .max_response_size = req.max_response_bytes,
            .cancellation = self.cancellation,
        }) catch |err| return readTransportError(err);
        defer resp.deinit();
        if (!resp.ok()) return readAntflyResponseError(alloc, resp, self.http.io, self.retry_after_ms);

        const response_body = resp.body orelse return error.EmptyResponse;
        var batch = try decodeImageBatch(alloc, response_body, req.images.len, req.task, self.model);
        batch.response_body_bytes = response_body.len;
        return batch;
    }

    fn readEncodedReported(self: *AntflyReaderState, alloc: Allocator, req: EncodedRequest) !BatchResult {
        try validateEncodedRequest(req);
        if (req.images.len > @min(self.max_attachments orelse std.math.maxInt(usize), (httpx.attachment_envelope.Limits{}).max_attachments))
            return error.ReaderRequestTooLarge;
        const mime_limit = @min(self.max_mime_bytes orelse std.math.maxInt(usize), (httpx.attachment_envelope.Limits{}).max_mime_bytes);
        for (req.images) |image| {
            if (image.mime_type.len > mime_limit) return error.ReaderAttachmentMimeTooLarge;
        }
        const images = try alloc.alloc(inference_api.ImageURL, req.images.len);
        defer alloc.free(images);
        const attachment_urls = try alloc.alloc([]u8, req.images.len);
        var url_count: usize = 0;
        defer {
            for (attachment_urls[0..url_count]) |value| alloc.free(value);
            alloc.free(attachment_urls);
        }
        const attachments = try alloc.alloc(httpx.attachment_envelope.Attachment, req.images.len);
        defer alloc.free(attachments);
        for (req.images, 0..) |image, index| {
            const attachment_url = try std.fmt.allocPrint(alloc, "attachment:{d}", .{index});
            attachment_urls[index] = attachment_url;
            url_count += 1;
            images[index] = .{ .url = attachment_url };
            attachments[index] = .{ .mime_type = image.mime_type, .data = image.bytes };
        }
        const metadata = try httpx.json.Json.stringify(alloc, inference_api.ReadRequest{
            .model = self.model,
            .images = images,
            .task = if (req.task == .detect) "detect" else null,
            .prompt = req.prompt orelse self.prompt,
            .max_tokens = req.max_tokens orelse self.max_tokens,
        });
        defer alloc.free(metadata);
        if (metadata.len > @min(self.max_metadata_bytes orelse std.math.maxInt(usize), (httpx.attachment_envelope.Limits{}).max_metadata_bytes)) return error.ReaderRequestTooLarge;
        if (self.max_request_bytes) |limit| {
            if ((try httpx.attachment_envelope.encodedSize(metadata, attachments)) > limit) return error.ReaderRequestTooLarge;
        }
        var body = try httpx.attachment_envelope.encodeSegmentsAlloc(alloc, metadata, attachments);
        defer body.deinit();

        const url = try std.fmt.allocPrint(alloc, "{s}/read", .{self.api_url});
        defer alloc.free(url);
        var header_buf: [6][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (req.allow_incomplete) {
            header_buf[header_count] = .{ completion_header, "per-item" };
            header_count += 1;
        }
        if (self.auth_header) |header| {
            header_buf[header_count] = header;
            header_count += 1;
        }
        if (self.source_table) |source_table| {
            header_buf[header_count] = .{ "X-Antfly-Source-Table", source_table };
            header_count += 1;
        }
        if (self.capability_token) |token| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Token", token };
            header_count += 1;
        }
        if (self.capability_revision) |revision| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Revision", revision };
            header_count += 1;
        }
        header_buf[header_count] = .{ "Content-Type", httpx.attachment_envelope.content_type };
        header_count += 1;
        const wire_timer = pipeline_metrics.start(.reader_http);
        defer wire_timer.finish();
        var resp = self.http.post(url, .{
            .max_retries = 0,
            .borrowed_body_segments = body.segments,
            .headers = header_buf[0..header_count],
            .timeout_ms = self.timeout_ms,
            .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
            .response_reserve_ms = 2000,
            .max_response_size = req.max_response_bytes,
            .cancellation = self.cancellation,
        }) catch |err| return readTransportError(err);
        defer resp.deinit();
        if (!resp.ok()) return readAntflyResponseError(alloc, resp, self.http.io, self.retry_after_ms);

        const response_body = resp.body orelse return error.EmptyResponse;
        var batch = try decodeImageBatch(alloc, response_body, req.images.len, req.task, self.model);
        errdefer batch.deinit(alloc);
        batch.response_body_bytes = response_body.len;
        for (batch.items, req.images) |*item, original| {
            if (item.item_id.len > 0) alloc.free(@constCast(item.item_id));
            item.item_id = "";
            if (original.item_id.len > 0) item.item_id = try alloc.dupe(u8, original.item_id);
            item.page_number = original.page_number;
            if (original.source_fingerprint) |value| item.source_fingerprint = try alloc.dupe(u8, value);
        }
        if (!req.allow_incomplete) try requireComplete(batch.items);
        return batch;
    }
};

fn batchExecutionFromWire(wire: ?inference_api.BatchExecutionReport, item_count: usize) !BatchExecution {
    const report = wire orelse return .{ .requested_items = item_count, .serial_items = item_count };
    // Reader responses currently contain one successful item for every
    // request. A nonzero rejected count would contradict that cardinality and
    // must not disappear while adapting the shared wire report.
    if (report.rejected_items != 0) return error.InvalidReadExecutionReport;
    const execution = BatchExecution{
        .requested_items = std.math.cast(usize, report.requested_items) orelse return error.InvalidReadExecutionReport,
        .native_batches = std.math.cast(usize, report.native_batches) orelse return error.InvalidReadExecutionReport,
        .native_items = std.math.cast(usize, report.native_items) orelse return error.InvalidReadExecutionReport,
        .max_native_step_items = std.math.cast(usize, report.max_native_step_items orelse 0) orelse return error.InvalidReadExecutionReport,
        .serial_items = std.math.cast(usize, report.serial_items) orelse return error.InvalidReadExecutionReport,
        .fallback_items = std.math.cast(usize, report.fallback_items) orelse return error.InvalidReadExecutionReport,
        .fallback_reason = if (report.fallback_items > 0) "remote_reader_fallback" else null,
    };
    try execution.validate(item_count);
    return execution;
}

test "reader wire execution is observed, validated, and backward compatible" {
    const legacy = try batchExecutionFromWire(null, 2);
    try std.testing.expectEqual(@as(usize, 2), legacy.serial_items);

    const native = try batchExecutionFromWire(.{
        .requested_items = 2,
        .native_batches = 1,
        .native_items = 2,
        .max_native_step_items = 4,
        .serial_items = 0,
        .rejected_items = 0,
        .fallback_items = 0,
    }, 2);
    try std.testing.expectEqual(@as(usize, 2), native.native_items);
    try std.testing.expectEqual(@as(usize, 1), native.native_batches);
    try std.testing.expectEqual(@as(usize, 4), native.max_native_step_items);

    const mixed = try batchExecutionFromWire(.{
        .requested_items = 2,
        .native_batches = 1,
        .native_items = 1,
        .serial_items = 1,
        .rejected_items = 0,
        .fallback_items = 0,
    }, 2);
    try std.testing.expectEqual(@as(usize, 1), mixed.native_items);
    try std.testing.expectEqual(@as(usize, 1), mixed.serial_items);

    try std.testing.expectError(error.InvalidReadExecutionReport, batchExecutionFromWire(.{
        .requested_items = 2,
        .native_batches = 0,
        .native_items = 0,
        .serial_items = 1,
        .rejected_items = 1,
        .fallback_items = 0,
    }, 2));

    try std.testing.expectError(
        error.InvalidReadExecutionReport,
        (BatchExecution{ .requested_items = 1, .serial_items = 1 }).validate(2),
    );
    try std.testing.expectError(
        error.InvalidReadExecutionReport,
        (BatchExecution{ .requested_items = 2, .serial_items = 2, .fallback_reason = "impossible" }).validate(2),
    );
}

const OpenAiReaderState = CloudReaderState(.openai);
const VertexReaderState = CloudReaderState(.vertex);

fn CloudReaderState(comptime provider: Provider) type {
    return struct {
        alloc: Allocator,
        http: *httpx.Client,
        base_url: []const u8,
        auth_header: ?[2][]const u8 = null,
        token_source: ?*google_auth.CachedTokenSource = null,
        model: []const u8,
        prompt: ?[]const u8 = null,
        max_tokens: ?i64 = null,
        project_id: ?[]const u8 = null,
        location: ?[]const u8 = null,

        gateway_id: ?[]const u8 = null,
        options: RemoteOptions,

        const Self = @This();

        fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Reader {
            const state = try alloc.create(Self);
            errdefer alloc.destroy(state);
            state.* = .{ .alloc = alloc, .http = http, .options = options, .base_url = "", .model = "", .max_tokens = cfg.max_tokens };
            errdefer state.deinitState();
            state.gateway_id = try dupOpt(alloc, cfg.gateway_id);
            state.base_url = if (provider == .cloudflare) try config.cloudflare.baseUrl(alloc, cfg.account_id, cfg.base_url orelse cfg.url) else try alloc.dupe(u8, cfg.base_url orelse (if (provider == .openai) cfg.resolvedUrl() else null) orelse defaultRemoteBaseUrl(provider).?);
            state.model = try alloc.dupe(u8, cfg.model orelse provider.defaultModel() orelse return error.InvalidReaderConfig);
            state.prompt = try dupOpt(alloc, cfg.prompt);
            state.project_id = try dupOpt(alloc, cfg.project_id);
            state.location = try dupOpt(alloc, cfg.location);
            if (provider == .vertex) {
                if (state.project_id == null) {
                    state.project_id = try vertexProjectIdFromConfigAlloc(alloc, cfg.credentials_path);
                }
            }
            if (cfg.bearer_token orelse cfg.api_key) |token| {
                try state.setBearer(token);
            } else if (provider == .vertex) {
                state.token_source = try initVertexTokenSource(alloc, cfg.credentials_path);
            }
            if (provider == .vertex and state.project_id == null) return error.InvalidReaderConfig;
            if (provider == .vertex and state.location == null) state.location = try alloc.dupe(u8, "us-central1");
            return .{ .ptr = state, .vtable = &.{ .read = read, .read_reported = readReported, .deinit = deinit } };
        }

        fn deinitState(self: *Self) void {
            freeOpt(self.alloc, self.gateway_id);
            self.alloc.free(self.base_url);
            self.alloc.free(self.model);
            freeOpt(self.alloc, self.prompt);
            freeOpt(self.alloc, self.project_id);
            freeOpt(self.alloc, self.location);
            if (self.auth_header) |header| self.alloc.free(header[1]);
            if (self.token_source) |source| {
                source.deinit();
                self.alloc.destroy(source);
            }
        }

        pub fn deinit(ptr: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            self.deinitState();
            self.alloc.destroy(self);
        }

        fn setBearer(self: *Self, token: []const u8) !void {
            if (self.auth_header) |header| self.alloc.free(header[1]);
            self.auth_header = .{ "Authorization", try std.fmt.allocPrint(self.alloc, "Bearer {s}", .{token}) };
        }

        fn appendAuthHeaders(
            self: *Self,
            alloc: Allocator,
            headers: *std.ArrayList([2][]const u8),
            minted_auth: *?[]u8,
            control: google_auth.RequestControl,
        ) !void {
            if (self.auth_header) |header| {
                try headers.append(alloc, header);
                return;
            }
            if (self.token_source) |source| {
                minted_auth.* = try source.authorizationValueAllocWithControl(alloc, control);
                try headers.append(alloc, .{ "Authorization", minted_auth.*.? });
            }
        }

        pub fn read(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror![]Result {
            return (try readReported(ptr, alloc, req)).items;
        }
        fn readReported(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!BatchResult {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var result = switch (provider) {
                .cloudflare, .openai => try self.readOpenAi(alloc, req),
                .vertex => try self.readVertex(alloc, req),
                else => unreachable,
            };
            errdefer result.deinit(alloc);
            try requireComplete(result.items);
            return result;
        }

        fn readOpenAi(self: *Self, alloc: Allocator, req: Request) !BatchResult {
            const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
            var content = std.json.Array.init(alloc);
            defer {
                for (content.items) |*item| deinitJsonValue(alloc, item);
                content.deinit();
            }
            const prompt = req.prompt orelse self.prompt orelse "Read the image and return the text.";
            const include_prompt = prompt.len > 0 or provider != .openai;
            if (include_prompt and !self.options.image_first) try appendTextPart(alloc, &content, prompt);
            for (req.images) |image| try appendImageUrlPart(alloc, &content, image);
            if (include_prompt and self.options.image_first) try appendTextPart(alloc, &content, prompt);
            const messages = [_]struct { role: []const u8, content: std.json.Value }{
                .{ .role = "user", .content = .{ .array = content } },
            };
            const Body = struct {
                model: []const u8,
                messages: []const @TypeOf(messages[0]),
                max_tokens: ?i64 = null,
            };
            const body = try httpx.json.Json.stringify(alloc, Body{
                .model = self.model,
                .messages = &messages,
                .max_tokens = req.max_tokens orelse self.max_tokens,
            });
            defer alloc.free(body);
            const url = try std.fmt.allocPrint(alloc, "{s}/chat/completions", .{std.mem.trimEnd(u8, self.base_url, "/")});
            defer alloc.free(url);
            var headers = std.ArrayList([2][]const u8).empty;
            defer headers.deinit(alloc);
            var minted_auth: ?[]u8 = null;
            defer if (minted_auth) |value| alloc.free(value);
            try self.appendAuthHeaders(alloc, &headers, &minted_auth, control);
            if (self.gateway_id) |id| try headers.append(alloc, .{ "cf-aig-gateway-id", id });
            var resp = self.http.post(url, .{
                .json = body,
                .headers = headers.items,
                .max_response_size = req.max_response_bytes,
                .timeout_ms = try control.remainingTimeoutMs(),
                .cancellation = self.options.cancellation,
                .max_retries = 0,
                .follow_redirects = false,
                .cookies_enabled = false,
            }) catch |err| return readTransportError(err);
            defer resp.deinit();
            if (!resp.ok()) return reportReaderResponseError(resp, self.http.io, self.options.retry_after_ms, readHttpStatusError(resp.status.code, responseCapabilityStale(resp)), null, null);
            const response_body = resp.body orelse return error.EmptyResponse;
            var batch = try hosted.chat(alloc, response_body);
            batch.response_body_bytes = response_body.len;
            return batch;
        }

        fn readVertex(self: *Self, alloc: Allocator, req: Request) !BatchResult {
            const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
            var parts = std.json.Array.init(alloc);
            defer {
                for (parts.items) |*item| deinitJsonValue(alloc, item);
                parts.deinit();
            }
            try appendVertexTextPart(alloc, &parts, req.prompt orelse self.prompt orelse "Read the image and return the text.");
            for (req.images) |image| try appendVertexImagePart(alloc, &parts, image);
            const contents = [_]struct { role: []const u8, parts: std.json.Value }{
                .{ .role = "user", .parts = .{ .array = parts } },
            };
            const Body = struct {
                contents: []const @TypeOf(contents[0]),
                generationConfig: ?struct { maxOutputTokens: i64 } = null,
            };
            const body = try httpx.json.Json.stringify(alloc, Body{
                .contents = &contents,
                .generationConfig = if (req.max_tokens orelse self.max_tokens) |limit| .{ .maxOutputTokens = limit } else null,
            });
            defer alloc.free(body);
            const url = try std.fmt.allocPrint(alloc, "{s}/projects/{s}/locations/{s}/publishers/google/models/{s}:generateContent", .{
                self.base_url,
                self.project_id.?,
                self.location.?,
                self.model,
            });
            defer alloc.free(url);
            var headers = std.ArrayList([2][]const u8).empty;
            defer headers.deinit(alloc);
            var minted_auth: ?[]u8 = null;
            defer if (minted_auth) |value| alloc.free(value);
            try self.appendAuthHeaders(alloc, &headers, &minted_auth, control);
            var resp = self.http.post(url, .{
                .json = body,
                .headers = headers.items,
                .max_response_size = req.max_response_bytes,
                .timeout_ms = try control.remainingTimeoutMs(),
                .cancellation = self.options.cancellation,
                .max_retries = 0,
                .follow_redirects = false,
                .cookies_enabled = false,
            }) catch |err| return readTransportError(err);
            defer resp.deinit();
            if (!resp.ok()) return reportReaderResponseError(resp, self.http.io, self.options.retry_after_ms, readHttpStatusError(resp.status.code, responseCapabilityStale(resp)), null, null);
            const response_body = resp.body orelse return error.EmptyResponse;
            var batch = try hosted.vertex(alloc, response_body);
            batch.response_body_bytes = response_body.len;
            return batch;
        }
    };
}

fn appendTextPart(alloc: Allocator, parts: *std.json.Array, text: []const u8) !void {
    var obj = std.json.ObjectMap.empty;
    errdefer obj.deinit(alloc);
    try obj.put(alloc, "type", .{ .string = "text" });
    try obj.put(alloc, "text", .{ .string = text });
    try parts.append(.{ .object = obj });
}

fn deinitJsonValue(alloc: Allocator, value: *std.json.Value) void {
    switch (value.*) {
        .array => |*array| {
            for (array.items) |*item| deinitJsonValue(alloc, item);
            array.deinit();
        },
        .object => |*obj| {
            var it = obj.iterator();
            while (it.next()) |entry| deinitJsonValue(alloc, entry.value_ptr);
            obj.deinit(alloc);
        },
        else => {},
    }
    value.* = undefined;
}

fn appendImageUrlPart(alloc: Allocator, parts: *std.json.Array, url: []const u8) !void {
    var image = std.json.ObjectMap.empty;
    errdefer image.deinit(alloc);
    try image.put(alloc, "url", .{ .string = url });
    var obj = std.json.ObjectMap.empty;
    errdefer obj.deinit(alloc);
    try obj.put(alloc, "type", .{ .string = "image_url" });
    try obj.put(alloc, "image_url", .{ .object = image });
    try parts.append(.{ .object = obj });
}

fn appendVertexTextPart(alloc: Allocator, parts: *std.json.Array, text: []const u8) !void {
    var obj = std.json.ObjectMap.empty;
    errdefer obj.deinit(alloc);
    try obj.put(alloc, "text", .{ .string = text });
    try parts.append(.{ .object = obj });
}

fn appendVertexImagePart(alloc: Allocator, parts: *std.json.Array, url: []const u8) !void {
    var obj = std.json.ObjectMap.empty;
    errdefer obj.deinit(alloc);
    if (data_uri.hasScheme(url)) {
        const parsed = parseDataUriImage(url) orelse return error.InvalidReaderConfig;
        var inline_data = std.json.ObjectMap.empty;
        errdefer inline_data.deinit(alloc);
        try inline_data.put(alloc, "mimeType", .{ .string = parsed.mime_type });
        try inline_data.put(alloc, "data", .{ .string = parsed.data });
        try obj.put(alloc, "inlineData", .{ .object = inline_data });
    } else {
        var file_data = std.json.ObjectMap.empty;
        errdefer file_data.deinit(alloc);
        try file_data.put(alloc, "fileUri", .{ .string = url });
        try obj.put(alloc, "fileData", .{ .object = file_data });
    }
    try parts.append(.{ .object = obj });
}

const DataUriImage = struct {
    mime_type: []const u8,
    data: []const u8,
};

fn parseDataUriImage(url: []const u8) ?DataUriImage {
    const parsed = (data_uri.parse(url) catch return null) orelse return null;
    if (!parsed.has_explicit_media_type or parsed.encoding != .base64 or
        !std.ascii.startsWithIgnoreCase(parsed.media_type_essence, "image/")) return null;
    _ = parsed.decodedSize() catch return null;
    return .{ .mime_type = parsed.media_type_essence, .data = parsed.payload };
}

fn initVertexTokenSource(alloc: Allocator, credentials_path: ?[]const u8) !*google_auth.CachedTokenSource {
    var cfg = if (credentials_path) |path| blk: {
        break :blk google_auth.configFromFileAlloc(alloc, path, vertex_auth_scope) catch return error.MissingVertexCredentials;
    } else google_auth.configFromEnvAlloc(alloc, vertex_auth_scope) catch return error.MissingVertexCredentials;
    errdefer cfg.deinit(alloc);

    const source = try alloc.create(google_auth.CachedTokenSource);
    errdefer alloc.destroy(source);
    source.* = try google_auth.CachedTokenSource.init(alloc, cfg);
    return source;
}

fn vertexProjectIdFromConfigAlloc(alloc: Allocator, credentials_path: ?[]const u8) !?[]u8 {
    if (credentials_path) |path| {
        return google_auth.projectIdFromFileAlloc(alloc, path) catch null;
    }
    return try google_auth.projectIdFromDefaultCredentialsAlloc(alloc);
}

fn dupOpt(alloc: Allocator, value: ?[]const u8) !?[]const u8 {
    return if (value) |v| try alloc.dupe(u8, v) else null;
}

fn freeOpt(alloc: Allocator, value: ?[]const u8) void {
    if (value) |v| alloc.free(v);
}

test "reader encodes a large inline image within one request buffer budget" {
    const alloc = std.testing.allocator;
    const image_url = try alloc.alloc(u8, 1 << 20);
    defer alloc.free(image_url);
    @memset(image_url, 'A');
    const prefix = "data:image/png;base64,";
    @memcpy(image_url[0..prefix.len], prefix);
    const images = [_]inference_api.ImageURL{.{ .url = image_url }};
    const prompt = "total: \"123.45\"\nprès";

    const storage = try alloc.alloc(u8, image_url.len + 1024);
    defer alloc.free(storage);
    var bounded = std.heap.FixedBufferAllocator.init(storage);
    const body = try encodeReadRequestAlloc(bounded.allocator(), .{
        .model = "reader",
        .images = &images,
        .prompt = prompt,
        .max_tokens = 17,
    });
    defer bounded.allocator().free(body);

    var parsed = try std.json.parseFromSlice(inference_api.ReadRequest, alloc, body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(image_url, parsed.value.images.?[0].url);
    try std.testing.expectEqualStrings(prompt, parsed.value.prompt.?);
}

test "reader registry preserves named providers" {
    const alloc = std.testing.allocator;
    var cfg = std.json.ObjectMap.empty;
    defer cfg.deinit(alloc);
    try cfg.put(alloc, "provider", .{ .string = "antfly" });
    try cfg.put(alloc, "model", .{ .string = "reader-model" });

    var obj = std.json.ObjectMap.empty;
    defer obj.deinit(alloc);
    try obj.put(alloc, "ocr", .{ .object = cfg });

    var parsed = try Registry.parseFromValue(alloc, .{ .object = obj });
    defer parsed.deinit();
    try std.testing.expectEqualStrings("ocr", parsed.defaultProviderName().?);
    try std.testing.expectEqual(Provider.antfly, (try parsed.getConfig(null)).provider);
}

test "reader registry duplicate provider error does not double free config" {
    const alloc = std.testing.allocator;
    var registry = Registry.init(alloc);
    defer registry.deinit();

    try registry.registerConfig("ocr", .{ .provider = .antfly, .model = "reader-model" });
    try std.testing.expectError(error.DuplicateReaderProviderName, registry.registerConfig("ocr", .{
        .provider = .vertex,
        .model = "gemini-test",
        .project_id = "proj",
        .credentials_path = "/tmp/does-not-matter.json",
    }));
}

test "antfly reader sends configured bearer auth" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/read", .assert_request = expectAntflyReaderBearer, .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read_result\",\"index\":0,\"text\":\"read with auth\"}],\"model\":\"reader\",\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":3,\"total_tokens\":3}}",
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const reader = try initReader(alloc, &client, .{
        .provider = .antfly,
        .api_url = server.baseUrl(),
        .model = "reader",
        .bearer_token = "reader-bearer",
    });
    defer reader.deinit();

    var results: ?[]Result = null;
    defer if (results) |items| {
        for (items) |*item| deinitResult(alloc, item);
        alloc.free(items);
    };
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, r: Reader, out: *?[]Result, err_out: *?anyerror) std.Io.Cancelable!void {
            const images = [_][]const u8{"data:image/png;base64,ZmFrZQ=="};
            out.* = r.read(a, .{ .images = &images }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, reader, &results, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqual(@as(usize, 1), results.?.len);
    try std.testing.expectEqualStrings("read with auth", results.?[0].text);
}

test "antfly reader sends batched images and request max tokens" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/read", .assert_request = expectAntflyReaderBatchRequest, .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read_result\",\"index\":1,\"text\":\"second\"},{\"object\":\"read_result\",\"index\":0,\"text\":\"first\"}],\"model\":\"reader\",\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":2,\"total_tokens\":4}}",
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const reader = try initReaderWithOptions(alloc, &client, .{
        .provider = .antfly,
        .api_url = server.baseUrl(),
        .model = "reader",
        .max_tokens = 16,
    }, .{ .timeout_ms = 120_000 });
    defer reader.deinit();

    var results: ?[]Result = null;
    defer if (results) |items| {
        for (items) |*item| deinitResult(alloc, item);
        alloc.free(items);
    };
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, r: Reader, out: *?[]Result, err_out: *?anyerror) std.Io.Cancelable!void {
            const images = [_][]const u8{
                "data:image/png;base64,ZmFrZTE=",
                "data:image/png;base64,ZmFrZTI=",
            };
            out.* = r.read(a, .{ .images = &images, .prompt = "read pages", .max_tokens = 42 }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, reader, &results, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqual(@as(usize, 2), results.?.len);
    try std.testing.expectEqualStrings("first", results.?[0].text);
    try std.testing.expectEqualStrings("second", results.?[1].text);
}

test "antfly reader rejects mismatched batch result count" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/read", .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read_result\",\"index\":0,\"text\":\"only one\"}],\"model\":\"reader\",\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":1,\"total_tokens\":1}}",
        } },
    });
    defer server.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const reader = try initReader(alloc, &client, .{
        .provider = .antfly,
        .api_url = server.baseUrl(),
        .model = "reader",
    });
    defer reader.deinit();

    var results: ?[]Result = null;
    defer if (results) |items| {
        for (items) |*item| deinitResult(alloc, item);
        alloc.free(items);
    };
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, r: Reader, out: *?[]Result, err_out: *?anyerror) std.Io.Cancelable!void {
            const images = [_][]const u8{
                "data:image/png;base64,ZmFrZTE=",
                "data:image/png;base64,ZmFrZTI=",
            };
            out.* = r.read(a, .{ .images = &images }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, reader, &results, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};

    try std.testing.expect(results == null);
    try std.testing.expect(run_err != null);
    try std.testing.expect(run_err.? == error.InvalidReadResultCount);
}

test "vertex reader exchanges service account credentials and sends bearer auth" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/token", .respond = .{
            .body = "{\"access_token\":\"vertex-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}",
        } },
        .{ .method = .POST, .path = "/projects/proj-from-json/locations/us-central1/publishers/google/models/gemini-test:generateContent", .assert_request = expectVertexBearer, .respond = .{
            .body = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"read from vertex\"}]},\"finishReason\":\"STOP\"}]}",
        } },
    });
    defer server.deinit();

    const token_uri = try std.fmt.allocPrint(alloc, "{s}/token", .{server.baseUrl()});
    defer alloc.free(token_uri);
    const credentials_json = try fakeVertexCredentialsJsonAlloc(alloc, token_uri);
    defer alloc.free(credentials_json);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "credentials.json", .data = credentials_json });
    const credentials_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "credentials.json" });
    defer alloc.free(credentials_path);

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const reader = try initReader(alloc, &client, .{
        .provider = .vertex,
        .base_url = server.baseUrl(),
        .model = "gemini-test",
        .credentials_path = credentials_path,
    });
    defer reader.deinit();

    var results: ?[]Result = null;
    defer if (results) |items| {
        for (items) |*item| deinitResult(alloc, item);
        alloc.free(items);
    };
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, r: Reader, out: *?[]Result, err_out: *?anyerror) std.Io.Cancelable!void {
            const images = [_][]const u8{"data:image/png;base64,ZmFrZQ=="};
            out.* = r.read(a, .{ .images = &images }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, reader, &results, &run_err }) catch return;
    try server.handleOne();
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqual(@as(usize, 1), results.?.len);
    try std.testing.expectEqualStrings("read from vertex", results.?[0].text);
}

test "vertex reader explicit bearer still defaults project id from credentials" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/projects/proj-from-json/locations/us-central1/publishers/google/models/gemini-test:generateContent", .assert_request = expectExplicitVertexBearer, .respond = .{
            .body = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"read with explicit auth\"}]},\"finishReason\":\"STOP\"}]}",
        } },
    });
    defer server.deinit();

    const credentials_json = try fakeVertexCredentialsJsonAlloc(alloc, "http://127.0.0.1/token-not-used");
    defer alloc.free(credentials_json);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "credentials.json", .data = credentials_json });
    const credentials_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "credentials.json" });
    defer alloc.free(credentials_path);

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const reader = try initReader(alloc, &client, .{
        .provider = .vertex,
        .base_url = server.baseUrl(),
        .model = "gemini-test",
        .credentials_path = credentials_path,
        .bearer_token = "explicit-token",
    });
    defer reader.deinit();

    var results: ?[]Result = null;
    defer if (results) |items| {
        for (items) |*item| deinitResult(alloc, item);
        alloc.free(items);
    };
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, r: Reader, out: *?[]Result, err_out: *?anyerror) std.Io.Cancelable!void {
            const images = [_][]const u8{"data:image/png;base64,ZmFrZQ=="};
            out.* = r.read(a, .{ .images = &images }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, reader, &results, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqual(@as(usize, 1), results.?.len);
    try std.testing.expectEqualStrings("read with explicit auth", results.?[0].text);
}

const fake_vertex_private_key_json =
    "-----BEGIN PRIVATE KEY-----\\n" ++
    "MIICeAIBADANBgkqhkiG9w0BAQEFAASCAmIwggJeAgEAAoGBAOXaLd9jk03zcJ95\\n" ++
    "CfwKjyqHiZAaf0KC4rwRWd+TSvrqdiZUHneOXchF4FtwAJ6m+qi5KsTyazOWv4S0\\n" ++
    "FRLd49XFNv8op9e8x+gnItgt4QoQ2UT+QU7qG+wyavU25+m61G2CFB8+I9wXzH3x\\n" ++
    "HMfUuOWgqfy+szxUFNRf3sEfGW8DAgMBAAECgYEAmR1LG5mQggfeCU2vGgfKsRES\\n" ++
    "0Tzlc2APPCruzKGo/Bb917CHjyr2TDhIKYEl2InxRj37QLEgOoB8WiFAPI41e2mZ\\n" ++
    "r/sshHAB74N7OOCG6G4Jin1qsnQKgSwloBctDxtvUydD1ApmjfKQB1vENL6h4jKU\\n" ++
    "VMBm/65DU/4iWJkWgBECQQD4oRPl63IemtUsRTnz+j8tEC5MsH7CNvwNj5os2ptm\\n" ++
    "X3/rAge3BKYMWlN237K6yapZMHfiLj3K3fv8Kkbn7VwpAkEA7KqY97XZaLr4sI3a\\n" ++
    "9EHgbB2GjzJAsnzXSfn7OXLuc812rDpK/+6mcXFSbe1OmQTbzPIOJIARcIz3fqXI\\n" ++
    "uAHXSwJAOlA1RYjKVElGVELMS9/Wr3ALG+uNX2ncBiY3J+wB5Knja7AnNRK/C0io\\n" ++
    "KMpgthSUgqSuiXsE/S7BaixUQxNVuQJBAJC8hHB5tkxmjFDtcEqRPz7fj7tjcE24\\n" ++
    "K7ICP7ISp+IKddk+jT+YJBKcy1yPFNJgNkxQfHW2HPRIQdQib26ZMaECQQCcW21U\\n" ++
    "jsnUTXZp0WrOnzoqkJtQmmey1Bb9ZxBym/IoaQdDefgbdlyeFQTz2tWKDwqAlEsl\\n" ++
    "8peeQ6Fmi8Vuw9qK\\n" ++
    "-----END PRIVATE KEY-----\\n";

fn fakeVertexCredentialsJsonAlloc(alloc: Allocator, token_uri: []const u8) ![]u8 {
    return try std.fmt.allocPrint(
        alloc,
        \\{{
        \\  "project_id": "proj-from-json",
        \\  "private_key_id": "kid-1",
        \\  "private_key": "{s}",
        \\  "client_email": "svc@example.iam.gserviceaccount.com",
        \\  "token_uri": "{s}"
        \\}}
    ,
        .{ fake_vertex_private_key_json, token_uri },
    );
}

fn expectVertexBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer vertex-token", req.header("Authorization") orelse return error.MissingHeader);
}

fn expectExplicitVertexBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer explicit-token", req.header("Authorization") orelse return error.MissingHeader);
}

fn expectAntflyReaderBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer reader-bearer", req.header("Authorization") orelse return error.MissingHeader);
}

fn expectAntflyReaderBatchRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    const remaining = try std.fmt.parseInt(u64, req.header("X-Antfly-Inference-Timeout-Ms") orelse return error.MissingHeader, 10);
    try std.testing.expect(remaining > 30_000 and remaining <= 120_000);

    var parsed = try std.json.parseFromSlice(inference_api.ReadRequest, std.testing.allocator, req.body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    try std.testing.expectEqualStrings("reader", parsed.value.model);
    try std.testing.expectEqual(@as(usize, 2), parsed.value.images.?.len);
    try std.testing.expectEqualStrings("data:image/png;base64,ZmFrZTE=", parsed.value.images.?[0].url);
    try std.testing.expectEqualStrings("data:image/png;base64,ZmFrZTI=", parsed.value.images.?[1].url);
    try std.testing.expectEqualStrings("read pages", parsed.value.prompt orelse return error.MissingPrompt);
    try std.testing.expectEqual(@as(?i64, 42), parsed.value.max_tokens);
}

fn canonicalName(name: []const u8) []const u8 {
    const prefix = "readers/";
    return if (std.mem.startsWith(u8, name, prefix)) name[prefix.len..] else name;
}

/// Canonical whole-document response decoder shared by HTTP and native hosts.
pub fn documentResults(a: Allocator, json: []const u8) ![]Result {
    return (try documentBatchResult(a, json)).items;
}

/// Parse the document envelope once, preserving completion and aggregate usage.
pub fn documentBatchResult(a: Allocator, json: []const u8) !BatchResult {
    return decodeReadBatch(a, json, null);
}

fn decodeImageBatch(a: Allocator, json: []const u8, count: usize, task: Task, model: []const u8) !BatchResult {
    if (task == .detect) return decodeCheckedBatch(a, json, count, null, checkDetection);
    return decodeCheckedBatch(a, json, count, model, null);
}

/// The read response may echo just the model name. A reported pin must
/// agree with the requested one, even when both select the same model.
pub fn imageModelMatches(request: []const u8, reported: []const u8) bool {
    if (std.mem.eql(u8, request, reported)) return true;
    const wanted = if (std.mem.startsWith(u8, request, "hf:")) request[3..] else request;
    const actual = if (std.mem.startsWith(u8, reported, "hf:")) reported[3..] else reported;
    const split = std.mem.lastIndexOfScalar(u8, wanted, '@') orelse return std.mem.eql(u8, wanted, actual);
    if (std.mem.eql(u8, wanted[0..split], actual)) return true;
    return actual.len == wanted.len and std.mem.eql(u8, wanted[0 .. split + 1], actual[0 .. split + 1]) and
        std.ascii.eqlIgnoreCase(wanted[split + 1 ..], actual[split + 1 ..]);
}

// Before decoding into Result, distinguish explicit empty evidence from a
// peer that omitted detection entirely. Keep incomplete items for the caller.
fn checkDetection(_: Allocator, row: std.json.Value, text: []const u8) !void {
    const regions = row.object.get("regions") orelse return error.InvalidReadResultCount;
    if (text.len != 0 or regions != .array or regions.array.items.len > 1024) return error.InvalidReadResultCount;
}

test "remote detection requires explicit evidence only for successful detector items" {
    const a = std.testing.allocator;
    const prefix =
        \\{"object":"list","model":"reader","data":[{"object":"read","index":0,"text":""
    ;
    const suffix =
        \\}],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}
    ;
    inline for (.{ "", ",\"regions\":null", ",\"regions\":{}" }) |field| {
        try std.testing.expectError(error.InvalidReadResultCount, decodeImageBatch(a, prefix ++ field ++ suffix, 1, .detect, "reader"));
    }
    var empty = try decodeImageBatch(a, prefix ++ ",\"regions\":[]" ++ suffix, 1, .detect, "reader");
    defer empty.deinit(a);
    try std.testing.expectEqual(0, empty.items[0].regions.len);
    var incomplete = try decodeImageBatch(a, prefix ++ ",\"status\":\"unresolved\"" ++ suffix, 1, .detect, "reader");
    defer incomplete.deinit(a);
    try std.testing.expectError(error.DocumentUnresolved, requireComplete(incomplete.items));
    var legacy = try decodeImageBatch(a, prefix ++ suffix, 1, .read, "reader");
    defer legacy.deinit(a);
}

/// Lossless, shared URI/attachment/document decoder. Image requests enforce
/// their exact indexed cardinality; document requests retain page order.
fn decodeReadBatch(a: Allocator, json: []const u8, expected_images: ?usize) !BatchResult {
    return decodeCheckedBatch(a, json, expected_images, null, null);
}

/// Run a consumer's page checks while the decoded wire fields are still borrowed.
pub fn checkedDocumentResults(a: Allocator, json: []const u8, comptime check: fn (Allocator, std.json.Value, []const u8) anyerror!void) ![]Result {
    return (try decodeCheckedBatch(a, json, null, null, check)).items;
}

// Older image responses need not carry a document status. Preserve any
// evidence that the typed image result would otherwise discard. In particular
// a low score or a composite read must not become a clean, unattributed read.
fn hasReaderEvidence(row: std.json.ObjectMap) bool {
    for ([_][]const u8{ "completion", "status" }) |name| {
        if (row.get(name)) |v| if (v != .string or !std.mem.eql(u8, v.string, "complete")) return true;
    }
    // Region.confidence preserves numbers. Do not allow a string coerced
    // to f64 by a typed decoder to stand in for a reported numeric score.
    if (row.get("confidence")) |value| switch (value) {
        .null, .integer, .float, .number_string => {},
        else => return true,
    };
    for ([_][]const u8{ "warning", "extraction_warning", "base_reader_attribution", "reader_attribution" }) |key|
        if (row.get(key)) |v| if (v != .null) return true;
    if (row.get("origin")) |v| if (v != .string or !std.mem.eql(u8, v.string, "transcription")) return true;
    if (row.get("model")) |v| if (v != .null) return true;
    for ([_][]const u8{ "reader_evidence", "children", "findings" }) |key|
        if (row.get(key)) |v| if (v != .array or v.array.items.len != 0) return true;
    if (row.get("validated")) |v| if (v != .bool or v.bool) return true;
    return false;
}

fn keepImageMetadata(row: std.json.ObjectMap) bool {
    if (row.contains("status") or row.contains("source_id") or row.contains("reader_attribution") or hasReaderEvidence(row)) return true;
    if (row.get("confidence")) |v| if (v != .null) return true;
    // Region confidence itself survives in Region.
    if (row.get("regions")) |regions| if (regions == .array) {
        for (regions.array.items) |region| if (region == .object and hasReaderEvidence(region.object)) return true;
    };
    return false;
}

fn decodeCheckedBatch(a: Allocator, json: []const u8, expected_images: ?usize, requested_model: ?[]const u8, comptime check: ?*const fn (Allocator, std.json.Value, []const u8) anyerror!void) !BatchResult {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{ .parse_numbers = false });
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidReadResultCount;
    const data = parsed.value.object.get("data") orelse return error.InvalidReadResultCount;
    if (data != .array or data.array.items.len > 10000) return error.InvalidReadResultCount;
    const document = parsed.value.object.get("document");
    const document_images = expected_images != null and document != null and document.? == .object;
    var model_mismatch = false;
    if (expected_images) |count| {
        if (data.array.items.len != count) return error.InvalidReadResultCount;
        const object = parsed.value.object.get("object") orelse return error.InvalidReadResultCount;
        const model = parsed.value.object.get("model") orelse return error.InvalidReadResultCount;
        if (object != .string or model != .string) return error.InvalidReadResultCount;
        if (requested_model) |wanted| model_mismatch = !imageModelMatches(wanted, model.string);
        if (document_images and !std.mem.eql(u8, object.string, "list")) return error.InvalidReadResultCount;
        if (!document_images) {
            const counts = parsed.value.object.get("usage") orelse return error.InvalidReadExecutionReport;
            if (counts != .object) return error.InvalidReadExecutionReport;
        }
    }
    const out = try a.alloc(Result, data.array.items.len);
    const assigned = a.alloc(bool, out.len) catch |err| {
        a.free(out);
        return err;
    };
    defer a.free(assigned);
    @memset(assigned, false);
    errdefer {
        for (out, assigned) |*item, ready| if (ready) deinitResult(a, item);
        a.free(out);
    }
    for (data.array.items, 0..) |*row, position| {
        if (row.* != .object) return error.InvalidReadResultCount;
        if (expected_images != null and !document_images) {
            const object = row.object.get("object") orelse return error.InvalidReadResultCount;
            if (object != .string) return error.InvalidReadResultCount;
        }
        const index = if (document_images)
            try documentImageIndex(a, row.object)
        else if (expected_images != null)
            try readUnsigned(usize, a, row.object.get("index") orelse return error.InvalidReadResultCount)
        else
            position;
        if (index >= out.len or assigned[index]) return error.InvalidReadResultCount;
        const item = &out[index];
        const text = row.object.get("text") orelse return error.InvalidReadResultCount;
        if (text != .string) return error.InvalidReadResultCount;
        item.* = .{ .text = try a.dupe(u8, text.string) };
        assigned[index] = true;
        const status = row.object.get("status") orelse .null;
        if (status != .null) {
            if (status != .string) return error.InvalidReadResultCount;
            item.completion = if (std.mem.eql(u8, status.string, "complete")) .complete else if (std.mem.eql(u8, status.string, "truncated")) .length else if (std.mem.eql(u8, status.string, "unresolved")) .unresolved else return error.InvalidReadResultCount;
        } else if (document_images) return error.InvalidReadResultCount;
        // Older servers can report a complete page alongside a failed grid.
        if (item.completion == .complete) {
            if (row.object.get("findings")) |findings| if (findings == .array) {
                for (findings.array.items) |finding| {
                    if (finding == .string and std.mem.eql(u8, finding.string, "unresolved_table_markup")) {
                        item.completion = .unresolved;
                        break;
                    }
                }
            };
        }
        if (check) |validate| if (item.completion == .complete) try validate(a, row.*, text.string);
        // The outer response is released here. Carry a disagreement with
        // each affected item without duplicating a server-supplied model
        // string across the batch or changing ordinary result payloads.
        if (model_mismatch) try row.object.put(parsed.arena.allocator(), "response_model_mismatch", .{ .bool = true });
        if (expected_images == null or model_mismatch or keepImageMetadata(row.object))
            item.document_json = try std.json.Stringify.valueAlloc(a, row.*, .{});
        if (!document_images) {
            if (row.object.get("source_id")) |id| if (id != .null) {
                if (id != .string) return error.InvalidReadResultCount;
                item.item_id = try a.dupe(u8, id.string);
            };
            if (row.object.get("number")) |number| if (number != .null) {
                const n = try readUnsigned(u32, a, number);
                if (n == 0) return error.InvalidReadResultCount;
                item.page_number = n;
            };
        }
        if (row.object.get("fields")) |value| if (value != .null) {
            item.fields_json = try std.json.Stringify.valueAlloc(a, value, .{});
        };
        if (row.object.get("regions")) |value| if (value != .null) {
            if (value != .array) return error.InvalidReadResultCount;
            var temp = std.heap.ArenaAllocator.init(a);
            defer temp.deinit();
            const regions = std.json.parseFromValueLeaky([]const Region, temp.allocator(), value, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidReadResultCount;
            item.regions = try cloneRegions(a, regions);
        };
    }
    var usage: ?inference_api.GenerateUsage = null;
    if (parsed.value.object.get("usage")) |value| if (value != .null) {
        var decoded = std.json.parseFromValue(inference_api.GenerateUsage, a, value, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidReadExecutionReport;
        defer decoded.deinit();
        const counts = decoded.value;
        if (counts.prompt_tokens < 0 or counts.completion_tokens < 0 or counts.total_tokens < 0) return error.InvalidReadExecutionReport;
        usage = counts;
    };
    var execution = try batchExecutionFromWire(null, out.len);
    if (parsed.value.object.get("execution")) |value| if (value != .null) {
        var decoded = std.json.parseFromValue(inference_api.BatchExecutionReport, a, value, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidReadExecutionReport;
        defer decoded.deinit();
        execution = try batchExecutionFromWire(decoded.value, out.len);
    };
    return .{ .items = out, .usage = usage, .execution = execution };
}

/// Each document-reader image has one synthetic source ID and one page.
fn documentImageIndex(a: Allocator, row: std.json.ObjectMap) !usize {
    const source = row.get("source_id") orelse return error.InvalidReadResultCount;
    if (source != .string or !std.mem.startsWith(u8, source.string, "image-"))
        return error.InvalidReadResultCount;
    const page = try readUnsigned(usize, a, row.get("number") orelse return error.InvalidReadResultCount);
    if (page != 1) return error.InvalidReadResultCount;
    const index = std.fmt.parseInt(usize, source.string["image-".len..], 10) catch return error.InvalidReadResultCount;
    var canonical: [32]u8 = undefined;
    const name = std.fmt.bufPrint(&canonical, "image-{d}", .{index}) catch return error.InvalidReadResultCount;
    if (!std.mem.eql(u8, source.string, name)) return error.InvalidReadResultCount;
    return index;
}

fn readUnsigned(comptime T: type, a: Allocator, value: std.json.Value) !T {
    if (value != .integer and value != .number_string) return error.InvalidReadResultCount;
    // Typed conversion keeps integer metadata (including exponent notation)
    // separate from the lossless structured payload. Primitive parsing allocates nothing.
    return std.json.parseFromValueLeaky(T, a, value, .{}) catch error.InvalidReadResultCount;
}

/// Plain-text materialization cannot carry completion metadata. Refuse partial
/// readings before ownership transfer or indexing; compositions opt in explicitly.
pub fn completionError(item: Result) ?anyerror {
    return switch (item.completion) {
        .complete => null,
        .length => error.ReadOutputTruncated,
        .unresolved => error.DocumentUnresolved,
    };
}

pub fn requireComplete(items: []const Result) !void {
    for (items) |item| if (completionError(item)) |err| return err;
}

test "antfly reader canonical decoding honors unresolved table findings" {
    const a = std.testing.allocator;
    var batch = try decodeReadBatch(a,
        \\{"data":[{"index":0,"text":"Total","status":"complete","findings":["unresolved_table_markup"]}]}
    , null);
    defer batch.deinit(a);
    try std.testing.expectError(error.DocumentUnresolved, requireComplete(batch.items));
}

test "antfly reader keeps model conflicts and nonliteral image evidence with each result" {
    const a = std.testing.allocator;
    const pin = "org/read@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    try std.testing.expect(imageModelMatches(pin, "hf:org/read"));
    try std.testing.expect(imageModelMatches(pin, "hf:org/read@AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"));
    try std.testing.expect(!imageModelMatches(pin, "other/read"));
    const body =
        \\{"object":"list","model":"org/read","data":[
        \\{"object":"read","index":2,"text":"third","origin":"interpretation"},
        \\{"object":"read","index":1,"text":"second","regions":[{"text":"second","origin":"estimated"}]},
        \\{"object":"read","index":0,"text":"first","origin":"transcription"}
        \\],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}
    ;
    var batch = try decodeImageBatch(a, body, 3, .read, pin);
    defer batch.deinit(a);
    try std.testing.expect(batch.items[0].document_json == null);
    try std.testing.expect(std.mem.indexOf(u8, batch.items[1].document_json.?, "estimated") != null);
    try std.testing.expect(std.mem.indexOf(u8, batch.items[2].document_json.?, "interpretation") != null);
    var other = try decodeImageBatch(a, body, 3, .read, "org/other");
    defer other.deinit(a);
    for (other.items) |result| try std.testing.expect(std.mem.indexOf(u8, result.document_json.?, "\"response_model_mismatch\":true") != null);
}

test "antfly reader retains ambiguous metadata for legacy images without copying plain results" {
    const a = std.testing.allocator;
    var batch = try decodeReadBatch(a,
        \\{"object":"list","model":"reader","data":[
        \\{"object":"read","index":0,"text":"first","regions":[{"text":"first","confidence":0.2}]},
        \\{"object":"read","index":1,"text":"second","confidence":0.2},
        \\{"object":"read","index":2,"text":"third","regions":[{"text":"third","validated":true}]},
        \\{"object":"read","index":3,"text":"warning","warning":"partial"},
        \\{"object":"read","index":4,"text":"composite","children":[{}]},
        \\{"object":"read","index":5,"text":"last","regions":[{"text":"last","status":"truncated"}]}
        \\],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}
    , 6);
    defer batch.deinit(a);
    try std.testing.expect(batch.items[0].document_json == null);
    try std.testing.expectEqual(@as(f64, 0.2), batch.items[0].regions[0].confidence.?);
    try std.testing.expect(std.mem.indexOf(u8, batch.items[1].document_json.?, "confidence") != null);
    try std.testing.expect(std.mem.indexOf(u8, batch.items[2].document_json.?, "validated") != null);
    try std.testing.expect(std.mem.indexOf(u8, batch.items[3].document_json.?, "partial") != null);
    try std.testing.expect(batch.items[4].document_json != null);
    try std.testing.expect(batch.items[5].document_json != null);
}

test "antfly reader rejects missing or malformed accounting with a typed report failure" {
    const row = "{\"object\":\"list\",\"model\":\"reader\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"ok\"}]";
    const usage = ",\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}";
    inline for (.{ "}", ",\"usage\":null}", ",\"usage\":{\"prompt_tokens\":\"invalid\"}}", usage ++ ",\"execution\":{\"native_batches\":-1}}" }) |tail| {
        try std.testing.expectError(error.InvalidReadExecutionReport, decodeReadBatch(std.testing.allocator, row ++ tail, 1));
    }
}

test "antfly reader canonical decoding preserves exact fields and indexed completion" {
    const Case = struct {
        fn run(a: Allocator) !void {
            const bytes =
                \\{"object":"list","model":"reader","data":[{"object":"read","index":1e0,"text":"Second","status":"unresolved","source_id":"receipt","number":2,"fields":{"amount":9007199254740993.01}},{"object":"read","index":0,"text":"First","status":"truncated","source_id":"receipt","number":1}],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5},"execution":{"requested_items":2,"native_batches":0,"native_items":0,"serial_items":2,"fallback_items":0,"rejected_items":0}}
            ;
            var batch = try decodeReadBatch(a, bytes, 2);
            defer batch.deinit(a);
            try std.testing.expectEqualStrings("First", batch.items[0].text);
            try std.testing.expectEqual(Completion.length, batch.items[0].completion);
            try std.testing.expectEqual(Completion.unresolved, batch.items[1].completion);
            try std.testing.expectEqual(@as(?u32, 2), batch.items[1].page_number);
            try std.testing.expectEqualStrings("{\"amount\":9007199254740993.01}", batch.items[1].fields_json.?);
            try std.testing.expect(std.mem.indexOf(u8, batch.items[1].document_json.?, "9007199254740993.01") != null);
            try std.testing.expectEqual(@as(i64, 5), batch.usage.?.total_tokens);
            try std.testing.expectError(error.ReadOutputTruncated, requireComplete(batch.items));
            try std.testing.expectError(error.DocumentUnresolved, requireComplete(batch.items[1..]));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
    const a = std.testing.allocator;
    for ([_][]const u8{
        "[{\"object\":\"read\",\"index\":0,\"text\":\"a\"},{\"object\":\"read\",\"index\":0,\"text\":\"b\"}]",
        "[{\"object\":\"read\",\"index\":2,\"text\":\"a\"},{\"object\":\"read\",\"index\":1,\"text\":\"b\"}]",
        "[{\"object\":\"read\",\"index\":0.5,\"text\":\"a\"},{\"object\":\"read\",\"index\":1,\"text\":\"b\"}]",
    }) |data| {
        const bytes = try std.fmt.allocPrint(a, "{{\"object\":\"list\",\"model\":\"reader\",\"usage\":{{\"prompt_tokens\":0,\"completion_tokens\":0,\"total_tokens\":0}},\"data\":{s}}}", .{data});
        defer a.free(bytes);
        try std.testing.expectError(error.InvalidReadResultCount, decodeReadBatch(a, bytes, 2));
    }
}

test "antfly reader URI and encoded transports retain composite completion and exact fields" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const Serve = struct {
        fn run(server: *httpx.TestServer) void {
            server.handleOne() catch {};
        }
    };
    const Headers = struct {
        fn partial(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expect(itemCompletionRequested(true, req.header(completion_header)));
            try std.testing.expect(!itemCompletionRequested(false, req.header(completion_header)));
        }
        fn strict(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expect(req.header(completion_header) == null);
        }
    };
    for (0..3) |mode| {
        var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/read", .assert_request = if (mode == 1) Headers.partial else Headers.strict, .respond = .{ .body = "{\"object\":\"list\",\"model\":\"agent\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"Partial receipt\",\"status\":\"truncated\",\"source_id\":\"image-0\",\"number\":1,\"fields\":{\"amount\":9007199254740993.01}}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2,\"total_tokens\":3}}" } }});
        defer server.deinit();
        var group = std.Io.Group.init;
        defer group.cancel(io);
        try group.concurrent(io, Serve.run, .{&server});
        var client = httpx.Client.init(a, io);
        defer client.deinit();
        const cfg = Config{ .provider = .antfly, .model = "agent", .api_url = server.baseUrl() };
        const encoded = EncodedRequest{ .allow_incomplete = mode == 1, .images = &.{.{ .bytes = &.{1}, .mime_type = "image/png", .item_id = "original", .page_number = 8 }} };
        if (mode == 2) {
            try std.testing.expectError(error.ReadOutputTruncated, readEncodedWithConfigReported(a, &client, cfg, encoded, .{}));
        } else {
            var batch = if (mode == 0)
                try readWithConfigReported(a, &client, cfg, .{ .images = &.{"https://example.invalid/receipt.png"} }, .{})
            else
                try readEncodedWithConfigReported(a, &client, cfg, encoded, .{});
            defer batch.deinit(a);
            try std.testing.expectEqual(Completion.length, batch.items[0].completion);
            try std.testing.expectEqualStrings("{\"amount\":9007199254740993.01}", batch.items[0].fields_json.?);
            if (mode == 1) {
                try std.testing.expectEqualStrings("original", batch.items[0].item_id);
                try std.testing.expectEqual(@as(?u32, 8), batch.items[0].page_number);
            }
        }
        try group.await(io);
    }
}

test "composed reader binds reversed page results to original image positions" {
    const a = std.testing.allocator;
    var batch = try decodeReadBatch(a,
        \\{"object":"list","model":"composed","document":{},"data":[{"source_id":"image-1","number":1,"text":"candidate","status":"unresolved"},{"source_id":"image-0","number":1,"text":"searchable","status":"complete"}]}
    , 2);
    defer batch.deinit(a);
    try std.testing.expectEqualStrings("searchable", batch.items[0].text);
    try std.testing.expectEqual(error.DocumentUnresolved, completionError(batch.items[1]).?);
    try std.testing.expectEqual(@as(usize, 2), batch.execution.requested_items);
    try std.testing.expectEqualStrings("", batch.items[0].item_id);
    try std.testing.expectEqual(@as(?u32, null), batch.items[0].page_number);
    try std.testing.expectError(error.InvalidReadResultCount, decodeReadBatch(a,
        \\{"object":"list","model":"composed","document":{},"data":[{"source_id":"image-0","number":2,"text":"wrong page","status":"complete"}]}
    , 1));
    try std.testing.expectError(error.InvalidReadResultCount, decodeReadBatch(a,
        \\{"object":"list","model":"composed","document":{},"data":[{"source_id":"image-0","number":1,"text":"missing outcome"}]}
    , 1));
}

test "document reader decoding preserves completion and usage with allocation rollback" {
    const Case = struct {
        fn check(a: Allocator) !void {
            var batch = try documentBatchResult(a,
                \\{"data":[{"source_id":"pdf","number":1,"text":"Partial","status":"truncated"},{"source_id":"pdf","number":2,"text":"Uncertain","status":"unresolved"}],"usage":{"prompt_tokens":2,"completion_tokens":7,"total_tokens":9}}
            );
            defer batch.deinit(a);
            try std.testing.expectEqual(Completion.length, batch.items[0].completion);
            try std.testing.expectEqual(Completion.unresolved, batch.items[1].completion);
            try std.testing.expectEqual(@as(i64, 9), batch.usage.?.total_tokens);
            try std.testing.expectEqual(@as(usize, 2), batch.execution.requested_items);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.check, .{});
}

test "hosted reader initialization rolls back every owned allocation" {
    const Runner = struct {
        fn run(a: Allocator) !void {
            var http = httpx.Client.init(a, std.testing.io);
            defer http.deinit();
            for ([_]Provider{ .cloudflare, .openai, .vertex }) |provider| {
                const reader = try initReaderWithOptions(a, &http, .{
                    .provider = provider,
                    .account_id = if (provider == .cloudflare) "account" else null,
                    .gateway_id = if (provider == .cloudflare) "gateway" else null,
                    .model = if (provider == .cloudflare) "@cf/mistralai/mistral-small-3.1-24b-instruct" else "reader",
                    .prompt = "Read all text",
                    .project_id = "project",
                    .bearer_token = "fixture",
                }, .{});
                defer reader.deinit();
            }
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "hosted reader transports enforce complete OCR and retain measured usage for every provider" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const Serve = struct {
        fn run(server: *httpx.TestServer) void {
            server.handleOne() catch {};
        }
    };
    const ImageOnly = struct {
        fn inspect(req: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            const messages = parsed.value.object.get("messages").?.array.items;
            const parts = messages[0].object.get("content").?.array.items;
            try std.testing.expectEqual(@as(usize, 1), parts.len);
            try std.testing.expectEqualStrings("image_url", parts[0].object.get("type").?.string);
        }
    };
    for ([_]Provider{ .cloudflare, .openai, .vertex }) |provider| {
        for ([_]u16{ 200, 200, 200, 200, 429, 524, 504, 408 }, 0..) |status, mode| {
            const body: []const u8 = if (provider == .vertex) switch (mode) {
                0 => "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Receipt \"},{\"text\":\"12.50\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":2,\"totalTokenCount\":9}}",
                1 => "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]},\"finishReason\":\"MAX_TOKENS\"}]}",
                2 => "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]},\"finishReason\":\"SAFETY\"}]}",
                else => "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]}}]}",
            } else switch (mode) {
                0 => "{\"choices\":[{\"message\":{\"content\":\"Receipt 12.50\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2,\"total_tokens\":9}}",
                1 => "{\"choices\":[{\"message\":{\"content\":\"partial\"},\"finish_reason\":\"length\"}]}",
                2 => "{\"choices\":[{\"message\":{\"content\":null},\"finish_reason\":\"content_filter\"}]}",
                else => "{\"choices\":[{\"message\":{\"content\":\"partial\"}}]}",
            };
            const path = if (provider == .vertex) "/projects/project/locations/us-central1/publishers/google/models/reader:generateContent" else "/chat/completions";
            var server = try httpx.TestServer.start(a, io, &.{.{
                .method = .POST,
                .path = path,
                .assert_request = if (provider == .openai) ImageOnly.inspect else null,
                .respond = .{ .status = status, .body = body, .headers = &.{.{ .name = "Retry-After", .value = "12" }} },
            }});
            defer server.deinit();
            var group = std.Io.Group.init;
            defer group.cancel(io);
            try group.concurrent(io, Serve.run, .{&server});
            var client = httpx.Client.init(a, io);
            defer client.deinit();
            const cfg = Config{
                .provider = provider,
                .account_id = if (provider == .cloudflare) "account" else null,
                .model = if (provider == .cloudflare) "@cf/mistralai/mistral-small-3.1-24b-instruct" else "reader",
                .base_url = if (provider == .openai) null else server.baseUrl(),
                .url = if (provider == .openai) server.baseUrl() else null,
                .prompt = if (provider == .openai) "" else null,
                .bearer_token = "fixture",
                .project_id = "project",
            };
            const request = Request{ .images = &.{"https://example.invalid/receipt.png"}, .max_tokens = 2 };
            if (mode == 0) {
                var result = try readWithConfigReported(a, &client, cfg, request, .{});
                defer result.deinit(a);
                try std.testing.expectEqualStrings("Receipt 12.50", result.items[0].text);
                try std.testing.expectEqual(Completion.complete, result.items[0].completion);
                // Hitting max_tokens alone never establishes truncation.
                try std.testing.expectEqual(@as(usize, 2), result.items[0].completion_tokens.?);
                try std.testing.expectEqual(@as(i64, 9), result.usage.?.total_tokens);
            } else if (status == 429) {
                var delay: ?u64 = null;
                try std.testing.expectError(error.InferenceUpstreamRateLimited, readWithConfigReported(a, &client, cfg, request, .{ .retry_after_ms = &delay }));
                try std.testing.expectEqual(@as(?u64, 12_000), delay);
            } else if (status != 200) {
                var delay: ?u64 = null;
                try std.testing.expectError(error.ReadRequestTimeout, readWithConfigReported(a, &client, cfg, request, .{ .retry_after_ms = &delay }));
                try std.testing.expectEqual(@as(?u64, null), delay);
            } else {
                const reader = try initReader(a, &client, cfg);
                defer reader.deinit();
                const expected = if (mode == 1) error.ReadOutputTruncated else error.DocumentUnresolved;
                if (mode == 2) try std.testing.expectError(expected, reader.read(a, request)) else try std.testing.expectError(expected, reader.readReported(a, request));
            }
        }
    }
}

test "Vertex OCR preserves legacy defaults and respects pinned modern profiles" {
    const alloc = std.testing.allocator;
    var client = httpx.Client.init(alloc, std.testing.io);
    defer client.deinit();
    const legacy = try VertexReaderState.init(alloc, &client, .{
        .provider = .vertex,
        .project_id = "project",
        .bearer_token = "test-token",
    }, .{});
    defer legacy.deinit();
    const legacy_state: *VertexReaderState = @ptrCast(@alignCast(legacy.ptr));
    try std.testing.expectEqualStrings("gemini-2.5-flash", legacy_state.model);
    try std.testing.expectEqualStrings("us-central1", legacy_state.location.?);
    for ([_][]const u8{ "global", "us", "eu" }) |location| {
        const modern = try VertexReaderState.init(alloc, &client, .{
            .provider = .vertex,
            .project_id = "project",
            .bearer_token = "test-token",
            .model = "gemini-3.8-flash",
            .location = location,
        }, .{});
        defer modern.deinit();
        const modern_state: *VertexReaderState = @ptrCast(@alignCast(modern.ptr));
        try std.testing.expectEqualStrings("gemini-3.8-flash", modern_state.model);
        try std.testing.expectEqualStrings(location, modern_state.location.?);
    }
}

pub const document_rpc = @import("document_rpc.zig");

pub const testing = document_runs.testing;

pub const document_stream = @import("document_stream.zig");

test "antfly audio reader preserves truncated completion and measured usage" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Case = struct {
        fn inspect(request: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, request.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqualStrings("data:video/mp4;base64,AAAA", parsed.value.object.get("audio").?.string);
            try std.testing.expect(!parsed.value.object.contains("images"));
            try std.testing.expect(!parsed.value.object.contains("documents"));
        }
        fn run(alloc: Allocator, reader: Reader, result: *?BatchResult, failure: *?anyerror) std.Io.Cancelable!void {
            result.* = reader.readReported(alloc, .{ .audio = "data:video/mp4;base64,AAAA" }) catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/read", .assert_request = Case.inspect, .respond = .{
        .body = "{\"object\":\"list\",\"model\":\"gemma4\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"partial speech\",\"origin\":\"transcription\",\"status\":\"truncated\"}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3,\"total_tokens\":15}}",
    } }});
    defer server.deinit();
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    const reader = try initReader(a, &client, .{ .provider = .antfly, .model = "gemma4", .api_url = server.baseUrl() });
    defer reader.deinit();
    var result: ?BatchResult = null;
    defer if (result) |*value| value.deinit(a);
    var failure: ?anyerror = null;
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    try group.concurrent(io, Case.run, .{ a, reader, &result, &failure });
    try server.handleOne();
    try group.await(io);
    if (failure) |err| return err;
    try std.testing.expectEqual(@as(usize, 1), result.?.items.len);
    try std.testing.expectEqual(Completion.length, result.?.items[0].completion);
    try std.testing.expectEqual(@as(i64, 15), result.?.usage.?.total_tokens);
    try std.testing.expectError(error.ReadOutputTruncated, requireComplete(result.?.items));
}

test "audio source URL schemes ignore case while signed paths and queries stay borrowed" {
    var scratch: [256]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&scratch);
    for ([_][]const u8{
        "https://example.com/Clip.WAV?token=AbCd", "HTTPS://example.com/Clip.WAV?token=AbCd",
        "http://example.com/Clip.WAV",             "Http://example.com/Clip.WAV",
        "s3://bucket/Clip.WAV?versionId=AbCd",     "S3://bucket/Clip.WAV?versionId=AbCd",
        "DATA:Audio/Wav;base64,AA==",
    }) |url| {
        const normalized = try audioSourceUrl(bounded.allocator(), url);
        try std.testing.expectEqualStrings(url, normalized);
        try std.testing.expect(normalized.ptr == url.ptr);
    }
    try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
    const wrapped = try audioSourceUrl(bounded.allocator(), "AA==");
    try std.testing.expectEqualStrings("data:application/octet-stream;base64,AA==", wrapped);
    try std.testing.expectError(error.InvalidDocumentSource, audioSourceUrl(bounded.allocator(), ""));
    try std.testing.expectError(error.InvalidBase64, audioSourceUrl(bounded.allocator(), "not audio"));
}

test {
    _ = pipeline_metrics;
}

test "reader cold start is admission refusal while execution errors remain budgeted" {
    const a = std.testing.allocator;
    const body = "{\"error\":\"INFERENCE_STARTING\",\"retryable\":true}";
    try std.testing.expectEqual(error.InferenceCapacityUnavailable, readAntflyHttpError(a, null, 503, false, body));
    try std.testing.expectEqual(error.InferenceEndpointAccessDenied, readAntflyHttpError(a, null, 403, false, body));
    for ([_]u16{ 400, 401, 403, 413 }) |status| {
        const cause = readAntflyHttpError(a, null, status, false, "{}");
        try std.testing.expect(!document_failure.fromError(cause).retryable);
    }
    try std.testing.expectEqual(error.ReadTransientFailure, readAntflyHttpError(a, null, 503, false, "{\"error\":\"MODEL_FAILED\",\"retryable\":true}"));
}

test "weighted HTTP admission preserves Retry-After only for the refused invocation" {
    const a = std.testing.allocator;
    var response = httpx.Response.init(a, 503);
    defer response.deinit();
    response.body = "{\"error\":\"SERVICE_UNAVAILABLE\",\"retryable\":true,\"reason\":\"inference_admission\"}";
    try response.headers.set("Retry-After", "12");
    var delay: ?u64 = null;
    try std.testing.expectEqual(error.InferenceCapacityUnavailable, readAntflyResponseError(a, response, std.testing.io, &delay));
    try std.testing.expectEqual(@as(?u64, 12000), delay);
    response.body = "{\"error\":\"SERVICE_UNAVAILABLE\",\"retryable\":true}";
    delay = null;
    try std.testing.expectEqual(error.ReadTransientFailure, readAntflyResponseError(a, response, std.testing.io, &delay));
    try std.testing.expectEqual(@as(?u64, null), delay);
    response.status.code = 429;
    try std.testing.expectEqual(error.InferenceUpstreamRateLimited, readAntflyResponseError(a, response, std.testing.io, &delay));
    try std.testing.expectEqual(@as(?u64, 12000), delay);
}

test "audio source validates an inline recording once and carries the result" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const uri = "data:audio/wav;base64,AQIDBA==";
    const inline_source = try audioSource(a, uri);
    try std.testing.expectEqual(uri.ptr, inline_source.url.ptr);
    try std.testing.expectEqual(@as(usize, 4), inline_source.inline_data.?.decoded_size);
    try std.testing.expectEqualStrings("audio/wav", inline_source.inline_data.?.parsed.media_type_essence);

    const wrapped = try audioSource(a, "AQIDBA==");
    try std.testing.expectEqualStrings("data:application/octet-stream;base64,AQIDBA==", wrapped.url);
    try std.testing.expectEqual(wrapped.url.ptr, wrapped.inline_data.?.uri.ptr);
    try std.testing.expectEqual(@as(usize, 4), wrapped.inline_data.?.decoded_size);

    inline for (.{ "https://example.com/a.wav", "HTTP://example.com/a.wav", "s3://bucket/a.wav" }) |remote| {
        const source = try audioSource(a, remote);
        try std.testing.expectEqual(@as([]const u8, remote).ptr, source.url.ptr);
        try std.testing.expect(source.inline_data == null);
    }
    try std.testing.expectError(error.InvalidDocumentSource, audioSource(a, ""));
    try std.testing.expectError(error.InvalidBase64, audioSource(a, "data:audio/wav;base64,AQID*A=="));
    try std.testing.expectError(error.InvalidBase64, audioSource(a, "data:audio/wav;base64,AQIDBB=="));
    try std.testing.expectError(error.InvalidBase64, audioSource(a, "not audio"));
    try std.testing.expectError(error.InvalidDataUri, audioSource(a, "data:audio/wav"));
    try std.testing.expectEqualStrings(uri, try audioSourceUrl(a, uri));
}

/// Diagnostic only. Legitimate blank grids and lists can be periodic too.
/// Inspect a bounded suffix only after the decoder has exhausted its budget.
pub fn repetitiveTail(text: []const u8) bool {
    if (text.len < 512) return false;
    const tail = text[text.len - 512 ..];
    for (1..65) |period| {
        if (std.mem.eql(u8, tail[period..], tail[0 .. tail.len - period])) return true;
    }
    return false;
}

test "truncated OCR repetition hint checks only a sustained periodic suffix" {
    var repeated: [520]u8 = undefined;
    for (&repeated, 0..) |*b, i| b.* = "abcde"[i % 5];
    try std.testing.expect(repetitiveTail(&repeated));
    try std.testing.expect(!repetitiveTail(repeated[0..511]));
    repeated[519] = 'x';
    try std.testing.expect(!repetitiveTail(&repeated));
}

test "reader task detection transports typed regions and preserves response ownership" {
    const a = std.testing.allocator;
    const request = inference_api.ReadRequest{ .model = "det", .task = "detect", .images = &.{.{ .url = "attachment:0" }} };
    const body = try encodeReadRequestAlloc(a, request);
    defer a.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"task\":\"detect\"") != null);
    const raw =
        \\{"data":[{"text":"","regions":[{"text":"","confidence":0.97,"bbox":[1,2,31,40],"polygon":[[1,2],[31,2],[31,40]],"coordinate_space":"image_pixels_top_left","label":"text"}]}]}
    ;
    var batch = try documentBatchResult(a, raw);
    defer batch.deinit(a);
    const regions = try cloneRegions(a, batch.items[0].regions);
    defer freeRegions(a, regions);
    try std.testing.expectEqual([4]f64{ 1, 2, 31, 40 }, regions[0].bbox.?);
    try std.testing.expectEqual(@as(f64, 0.97), regions[0].confidence.?);
    try std.testing.expectEqualStrings("image_pixels_top_left", regions[0].coordinate_space.?);
    try std.testing.expect(regions[0].polygon.?.ptr != batch.items[0].regions[0].polygon.?.ptr);
    try std.testing.expectEqual([2]f64{ 31, 40 }, regions[0].polygon.?[2]);
    try std.testing.expect(regions[0].label.?.ptr != batch.items[0].regions[0].label.?.ptr);
}

test "detection cannot fall through to transcription or a document provider" {
    const a = std.testing.allocator;
    var http = httpx.Client.init(a, std.testing.io);
    defer http.deinit();
    const reader = try initReader(a, &http, .{ .provider = .antfly, .model = "detector", .api_url = "http://localhost" });
    defer reader.deinit();
    try std.testing.expectError(error.InvalidDocumentSource, reader.readReported(a, .{ .task = .detect, .audio = "audio" }));
    try std.testing.expectError(error.InvalidDocumentSource, reader.read(a, .{ .task = .detect }));
    try std.testing.expectError(error.UnsupportedReaderProvider, readEncodedWithConfigReported(a, &http, .{ .provider = .apple }, .{ .task = .detect, .images = &.{} }, .{}));
}
