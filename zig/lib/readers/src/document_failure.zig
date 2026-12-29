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

//! Stable failure policy shared by durable document owners and provider adapters.
const std = @import("std");
const A = std.mem.Allocator;
pub const max_envelope_bytes = 4096;
pub const Failure = struct {
    retryable: bool,
    code: []const u8,
    /// Present only for recognized protocol errors, never caller-provided text.
    cause: ?anyerror = null,
};
const terminal = .{
    error.InferenceAttributionDenied,
    error.DocumentStorageNotConfigured,
    error.DocumentModelRevisionMismatch,
    error.DocumentBudgetExhausted,
    error.UnsupportedMediaTokenBudget,
    error.InvalidDocumentCheckpoint,
    error.InvalidDocumentSource,
    error.UnsupportedDocumentFormat,
    error.ReadRequestFailed,
    error.ReaderRequestTooLarge,
    error.InvalidImageDimensions,
    error.ImageAspectRatioExceeded,
    error.DocumentSourceLimitExceeded,
    error.ImageTooLarge,
    error.ImageBatchTooLarge,
    error.DocumentOutputTooLarge,
    error.DocumentPageLimitExceeded,
    error.DocumentPixelLimitExceeded,
    error.DocumentMediaTypeMismatch,
    error.DocumentTokenLimitExceeded,
    error.InvalidDocumentSelection,
    error.DuplicateDocumentSource,
    error.DocumentUnresolved,
    error.DocumentCapabilityMismatch,
    error.UnsupportedDocumentRequestField,
    error.ModelNotFound,
    error.RemoteDocumentModelDenied,
    error.CloudflareCredentialMissing,
    error.InvalidCloudflareConfig,
    error.UnsupportedCloudflareModel,
    error.UnsupportedCloudflareSchema,
    error.CloudflareAuthenticationFailed,
    error.InvalidExtractorResponse,
    error.UnsupportedExtractionSchemaVersion,
    error.InvalidInferenceRequest,
    error.InferenceEndpointAccessDenied,
    error.DocumentArtifactNotFound,
    error.DocumentArtifactExpired,
    error.UnsupportedAudioReadCapability,
    error.InvalidReadCacheDType,
    error.UnsupportedReadCacheDType,
    error.AudioTooLong,
    error.UnsupportedAudioInput,
    error.InvalidTranscriptionLanguage,
    error.SpeakerModelUnavailable,
    error.ResourceLimitExceeded,
    error.MemoryBudgetExceeded,
    error.ReadOutputTruncated,
};
const transient = .{
    error.CloudflareRateLimited,          error.InferenceUpstreamRateLimited,
    error.InferenceCapacityUnavailable,   error.InferenceTransportUnavailable,
    error.DocumentRunLeaseLost,           error.DocumentRunStoreNeedsRecovery,
    error.ReadRequestTimeout,             error.ReadModelLoadTimeout,
    error.ReadExecutionTimeout,           error.DocumentRunBusy,
    error.DocumentStageInFlight,          error.Timeout,
    error.ResourceTemporarilyUnavailable, error.CloudflareInferenceFailed,
    error.InvalidCloudflareResponse,      error.OutOfMemory,
};
pub fn fromError(err: anyerror) Failure {
    inline for (terminal) |candidate| if (err == candidate) return .{ .retryable = false, .code = @errorName(err), .cause = err };
    return .{ .retryable = true, .code = @errorName(err), .cause = err };
}
/// Decode only a bounded, recognized error envelope. Protocol errors retain
/// their native meaning even when a peer maps them to a generic HTTP status.
pub fn recognized(a: A, body: []const u8) ?Failure {
    if (body.len > max_envelope_bytes) return null;
    var parsed = std.json.parseFromSlice(struct { @"error": []const u8 = "" }, a, body, .{ .ignore_unknown_fields = true, .duplicate_field_behavior = .@"error" }) catch return null;
    defer parsed.deinit();
    // /read's image endpoint predates the native error-name envelope.
    if (std.mem.eql(u8, parsed.value.@"error", "IMAGE_TOO_LARGE")) return fromError(error.ImageTooLarge);
    if (std.mem.eql(u8, parsed.value.@"error", "IMAGE_BATCH_TOO_LARGE")) return fromError(error.ImageBatchTooLarge);
    if (std.mem.eql(u8, parsed.value.@"error", "OUTPUT_TRUNCATED")) return fromError(error.ReadOutputTruncated);
    if (std.mem.eql(u8, parsed.value.@"error", "MODEL_NOT_FOUND")) return fromError(error.ModelNotFound);
    if (std.mem.eql(u8, parsed.value.@"error", "MODEL_RESOURCE_LIMIT")) return fromError(error.ResourceLimitExceeded);
    if (std.mem.eql(u8, parsed.value.@"error", "MEMORY_BUDGET_EXCEEDED")) return fromError(error.MemoryBudgetExceeded);
    inline for (terminal ++ transient) |err| if (std.mem.eql(u8, parsed.value.@"error", @errorName(err))) return fromError(err);
    return null;
}
/// An admission refusal precedes model execution and must retain its capacity
/// identity. Neither an arbitrary retryable flag nor an authentication failure
/// can claim this exemption from a document's execution-attempt budget.
pub fn capacityRefusal(a: A, status: u16, body: []const u8) bool {
    return captureCapacityRefusal(a, status, body, null);
}

pub fn captureCapacityRefusal(a: A, status: u16, body: []const u8, retry_after_ms: ?*?u64) bool {
    return capacityReason(a, status, body, retry_after_ms) != null;
}

pub const CapacityReason = enum { inference_starting, model_resource_busy, inference_admission, inference_capacity };

pub fn capacityReason(a: A, status: u16, body: []const u8, retry_after_ms: ?*?u64) ?CapacityReason {
    if (status != 503 or body.len > max_envelope_bytes) return null;
    const Envelope = struct {
        @"error": std.json.Value = .null,
        retryable: bool = false,
        reason: std.json.Value = .null,
        retry_after_ms: std.json.Value = .null,
    };
    var parsed = std.json.parseFromSlice(Envelope, a, body, .{ .ignore_unknown_fields = true, .duplicate_field_behavior = .@"error" }) catch return null;
    defer parsed.deinit();
    if (!parsed.value.retryable or parsed.value.@"error" != .string) return null;
    const code = parsed.value.@"error".string;
    const reason = parsed.value.reason;
    const admission: CapacityReason = if (std.mem.eql(u8, code, "INFERENCE_STARTING"))
        .inference_starting
    else if (std.mem.eql(u8, code, "MODEL_RESOURCE_BUSY"))
        .model_resource_busy
    else if (std.mem.eql(u8, code, "SERVICE_UNAVAILABLE") and reason == .string and std.mem.eql(u8, reason.string, "inference_admission"))
        .inference_admission
    else if (std.mem.eql(u8, code, "SERVICE_UNAVAILABLE") and reason == .string and std.mem.eql(u8, reason.string, "inference_capacity"))
        .inference_capacity
    else
        return null;
    // A framed final carries the native delay in its body because its outer
    // HTTP headers have already been sent. Ignore invalid optional metadata.
    if (retry_after_ms) |out| {
        const value = parsed.value.retry_after_ms;
        if (value == .integer and value.integer >= 0) out.* = @max(out.* orelse 0, @as(u64, @intCast(value.integer)));
    }
    return admission;
}

/// A transport deadline carries no evidence of model execution. Owners
/// still check the inherited cancellation/deadline when the call unwinds.
pub fn readTransportError(err: anyerror) anyerror {
    return switch (err) {
        error.Timeout, error.ConnectionTimedOut, error.DeadlineExceeded => error.ReadRequestTimeout,
        else => err,
    };
}

pub const proxy_timeout_status = 524;

/// Hosted readers have no Antfly phase envelope. Use the same
/// deadline statuses as native reads without inferring a model phase.
pub fn isRequestTimeoutStatus(status: i32) bool {
    return status == 408 or status == 504 or status == proxy_timeout_status;
}

/// A gateway deadline cannot establish whether the model ran. Trust only
/// the phase on a bounded, unambiguous native timeout response.
pub fn readTimeout(a: A, status: i32, body: []const u8) ?anyerror {
    // A proxy's 524 is a request deadline, even if the origin was
    // starting a GPU. It cannot authenticate an inference phase.
    if (status == proxy_timeout_status) return error.ReadRequestTimeout;
    if (!isRequestTimeoutStatus(status)) return null;
    if (body.len > max_envelope_bytes) return error.ReadRequestTimeout;
    const Envelope = struct { @"error": []const u8, phase: []const u8 = "", retryable: bool };
    var parsed = std.json.parseFromSlice(Envelope, a, body, .{ .ignore_unknown_fields = true, .duplicate_field_behavior = .@"error" }) catch return error.ReadRequestTimeout;
    defer parsed.deinit();
    const e = parsed.value;
    // A peer's explicit cancellation is a request rejection. Local owner
    // cancellation is checked separately and must retain its control identity.
    if (status == 408 and !e.retryable and std.mem.eql(u8, e.@"error", "INFERENCE_CANCELLED")) return error.ReadRequestFailed;
    if (status == 504 and e.retryable and std.mem.eql(u8, e.@"error", "INFERENCE_TIMEOUT")) {
        if (std.mem.eql(u8, e.phase, "executing")) return error.ReadExecutionTimeout;
        if (std.mem.eql(u8, e.phase, "loading_model")) return error.ReadModelLoadTimeout;
    }
    return error.ReadRequestTimeout;
}

/// Older Antfly readers wrapped deterministic model geometry rejections
/// in a generic 500. Only accept that exact envelope during rolling upgrades.
pub fn legacyImageGeometryError(a: A, status: u16, body: []const u8) ?anyerror {
    if (status != 500 or body.len > max_envelope_bytes) return null;
    const Envelope = struct { @"error": []const u8, message: []const u8 };
    var parsed = std.json.parseFromSlice(Envelope, a, body, .{}) catch return null;
    defer parsed.deinit();
    if (!std.mem.eql(u8, parsed.value.@"error", "INFERENCE_FAILED")) return null;
    inline for (.{ error.InvalidImageDimensions, error.ImageAspectRatioExceeded }) |cause| {
        if (std.mem.eql(u8, parsed.value.message, @errorName(cause))) return cause;
    }
    return null;
}

/// Framed document errors may carry a native error name across a
/// generic status. A proxy deadline never carries a trusted peer body.
pub fn documentResponseError(a: A, status: i32, body: []const u8) ?anyerror {
    if (status != proxy_timeout_status) {
        if (recognized(a, body)) |failure| return failure.cause;
    }
    return readTimeout(a, status, body);
}

pub fn fromResponse(a: A, status: u16, body: []const u8) Failure {
    if (legacyImageGeometryError(a, status, body)) |err| return fromError(err);
    if (capacityRefusal(a, status, body)) return fromError(error.InferenceCapacityUnavailable);
    if (documentResponseError(a, status, body)) |err| return fromError(err);
    return switch (status) {
        425, 429 => .{ .retryable = true, .code = "InferenceUpstreamTemporarilyUnavailable" },
        400...407, 409...424, 426...428, 430...499 => .{ .retryable = false, .code = "DocumentRequestRejected" },
        else => .{ .retryable = true, .code = "InferenceTransportUnavailable" },
    };
}

test "document failure classification preserves native error identity across HTTP statuses" {
    const a = std.testing.allocator;
    for ([_]u16{ 400, 408, 429, 500, 502, 504 }) |status| {
        const rate = fromResponse(a, status, "{\"error\":\"CloudflareRateLimited\"}");
        try std.testing.expect(rate.retryable);
        try std.testing.expectEqual(fromError(error.CloudflareRateLimited), rate);
        const budget = fromResponse(a, status, "{\"error\":\"DocumentBudgetExhausted\"}");
        try std.testing.expect(!budget.retryable);
        try std.testing.expectEqual(fromError(error.DocumentBudgetExhausted), budget);
        const tokens = fromResponse(a, status, "{\"error\":\"DocumentTokenLimitExceeded\"}");
        try std.testing.expect(!tokens.retryable);
        try std.testing.expectEqual(fromError(error.DocumentTokenLimitExceeded), tokens);
    }
    for ([_]u16{ 408, 425, 429, 500, 502, 503, 504 }) |status| try std.testing.expect(fromResponse(a, status, "invalid upstream error body").retryable);
    for ([_]u16{ 400, 401, 403, 404, 409, 413, 415, 422 }) |status| try std.testing.expect(!fromResponse(a, status, "{}").retryable);
    try std.testing.expect(recognized(a, "{\"error\":\"unrecognized user-controlled error\"}") == null);
    try std.testing.expect(recognized(a, "{\"error\":\"Timeout\",\"error\":\"DocumentBudgetExhausted\"}") == null);
    try std.testing.expect(recognized(a, &@as([4097]u8, @splat(' '))) == null);
}

test "cold start and resource refusal require bounded explicit protocol evidence" {
    const a = std.testing.allocator;
    const starting = "{\"error\":\"INFERENCE_STARTING\",\"retryable\":true,\"phase\":\"starting_gpu\",\"retry_after_ms\":30000}";
    try std.testing.expectEqual(CapacityReason.inference_starting, capacityReason(a, 503, starting, null).?);
    try std.testing.expectEqual(CapacityReason.model_resource_busy, capacityReason(a, 503, "{\"error\":\"MODEL_RESOURCE_BUSY\",\"retryable\":true}", null).?);
    try std.testing.expectEqual(fromError(error.InferenceCapacityUnavailable), fromResponse(a, 503, starting));
    for ([_]u16{ 200, 400, 401, 403, 429, 500 }) |status| try std.testing.expect(!capacityRefusal(a, status, starting));
    for ([_][]const u8{
        "{}",
        "{\"error\":\"INFERENCE_STARTING\"}",
        "{\"error\":\"INFERENCE_STARTING\",\"retryable\":false}",
        "{\"error\":\"UNKNOWN\",\"retryable\":true}",
        "{\"error\":\"INFERENCE_STARTING\",\"retryable\":true,\"retryable\":false}",
        "{\"error\":\"INFERENCE_STARTING\",\"retryable\":\"true\"}",
    }) |body| try std.testing.expect(!capacityRefusal(a, 503, body));
    try std.testing.expect(!capacityRefusal(a, 503, &@as([4097]u8, @splat(' '))));
}

test "only explicit proxy and native admission envelopes exempt service unavailable from document retries" {
    const a = std.testing.allocator;
    const denied =
        \\{"error":"SERVICE_UNAVAILABLE","message":"server at capacity, try again later","reason":"inference_admission","retryable":true,"retry_after_ms":1000}
    ;
    try std.testing.expectEqual(CapacityReason.inference_admission, capacityReason(a, 503, denied, null).?);
    try std.testing.expectEqual(error.InferenceCapacityUnavailable, fromResponse(a, 503, denied).cause.?);
    // Older refusal codes do not constrain provider-specific reason metadata.
    try std.testing.expect(capacityRefusal(a, 503,
        \\{"error":"MODEL_RESOURCE_BUSY","reason":{"resource":"memory"},"retryable":true}
    ));
    for ([_][]const u8{
        "{\"error\":\"SERVICE_UNAVAILABLE\",\"retryable\":true}",
        "{\"error\":\"SERVICE_UNAVAILABLE\",\"reason\":\"other\",\"retryable\":true}",
        "{\"error\":\"SERVICE_UNAVAILABLE\",\"reason\":\"inference_admission\",\"retryable\":false}",
    }) |body| try std.testing.expect(!capacityRefusal(a, 503, body));
}

test "reader deadlines and Cloud capacity have distinct retry ownership" {
    const a = std.testing.allocator;
    const busy =
        \\{"error":"SERVICE_UNAVAILABLE","reason":"inference_capacity","retryable":true,"retry_after_ms":1000}
    ;
    var hint: ?u64 = null;
    try std.testing.expectEqual(CapacityReason.inference_capacity, capacityReason(a, 503, busy, &hint).?);
    try std.testing.expectEqual(@as(?u64, 1000), hint);
    try std.testing.expect(!capacityRefusal(a, 504, busy));
    try std.testing.expect(!capacityRefusal(a, 503,
        \\{"error":"SERVICE_UNAVAILABLE","reason":"inference_capacity","retryable":false}
    ));
    const active =
        \\{"error":"INFERENCE_TIMEOUT","phase":"executing","retryable":true}
    ;
    try std.testing.expectEqual(error.ReadExecutionTimeout, fromResponse(a, 504, active).cause.?);
    try std.testing.expect(readTimeout(a, 403, active) == null);
    try std.testing.expectEqual(error.ReadRequestTimeout, readTimeout(a, 408, active).?);
    try std.testing.expectEqual(fromError(error.ReadRequestTimeout), fromResponse(a, 524, "<html>gateway timeout</html>"));
    try std.testing.expectEqual(error.ReadRequestTimeout, readTimeout(a, 524, active).?);
    // A proxy timeout cannot authenticate a phase or a terminal refusal.
    for ([_][]const u8{ "{\"error\":\"ReadExecutionTimeout\"}", "{\"error\":\"DocumentBudgetExhausted\"}" }) |body| {
        const failure = fromResponse(a, 524, body);
        try std.testing.expect(failure.retryable);
        try std.testing.expectEqual(error.ReadRequestTimeout, failure.cause.?);
    }
    try std.testing.expect(!fromResponse(a, 408,
        \\{"error":"INFERENCE_CANCELLED","retryable":false}
    ).retryable);
    try std.testing.expectEqual(error.ReadModelLoadTimeout, readTimeout(a, 504,
        \\{"error":"INFERENCE_TIMEOUT","phase":"loading_model","retryable":true}
    ).?);
    for ([_][]const u8{ "gateway timeout", "{\"error\":\"INFERENCE_TIMEOUT\"}", "{\"error\":\"INFERENCE_TIMEOUT\",\"phase\":\"executing\",\"phase\":\"loading_model\",\"retryable\":true}", "{\"error\":\"UNRECOGNIZED\",\"phase\":\"executing\",\"retryable\":true}" }) |raw| try std.testing.expectEqual(error.ReadRequestTimeout, readTimeout(a, 504, raw).?);
}
