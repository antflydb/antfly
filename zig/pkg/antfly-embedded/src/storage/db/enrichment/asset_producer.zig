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
const antfly_image = @import("antfly_image");
const inference_work = @import("antfly_inference_work");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const request_context = @import("antfly_inference_execution_context");
const RequestContext = request_context.RequestContext;

const Allocator = std.mem.Allocator;

/// Controls owned by the logical invocation rather than by a shared producer.
/// A producer handle is copied before these controls are installed, so a
/// foreground deadline can safely overlap the background worker's lifecycle
/// cancellation without mutating provider-global state.
pub const InvocationContext = struct {
    io: ?std.Io = null,
    deadline_ns: ?u64 = null,
    cancellation: CancellationToken = .none,
    max_response_bytes: ?usize = null,
    /// Optional execution fence for speculative results. Supporting producers
    /// reject an unprovable/different revision before dispatch and report the
    /// bound revision on ProducedBatch. Other producers leave the report null.
    expected_model_revision: ?[32]u8 = null,
    document_checkpoints: ?@import("antfly_readers").document_rpc.Factory = null,
    progress: ?request_context.ProgressSink = null,
    retry_after_ms: ?*?u64 = null,

    pub fn check(self: InvocationContext) !void {
        try self.cancellation.check();
        if (self.deadline_ns) |deadline| {
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
        }
    }

    pub fn fromRequestContext(context: RequestContext) InvocationContext {
        return .{
            .io = context.io,
            .deadline_ns = context.deadline_ns,
            .cancellation = context.cancellation orelse .none,
            .progress = context.progress,
        };
    }
};

// Generic text/JSON assets can feed native chunks without pretending to be
// document-extraction manifests. Binary media still requires an explicit text
// producer; ordered document extraction keeps its unit publication protocol.
pub fn supportsScalarTextProjection(kind: ProducerType, content_type: []const u8) bool {
    if (kind == .media_output) return true;
    if (!std.mem.eql(u8, content_type, "text/plain") and !std.mem.eql(u8, content_type, "application/json")) return false;
    return switch (kind) {
        .copy, .generator, .extractor, .decision, .reader, .transcriber => true,
        else => false,
    };
}

/// A borrowed routing decision. Classification retains neither payload strings
/// nor JSON values; only the scanner's nesting stack requires scratch memory.
pub const ExtractionDocumentInput = union(enum) {
    documents_json: []const u8,
    locator: struct { url: []const u8, mime: []const u8 },

    /// Materialize only after invocation admission, when document execution
    /// actually needs the descriptor. URI bytes remain borrowed until encoding.
    pub fn materialize(self: @This(), a: Allocator) !std.json.Value {
        switch (self) {
            .documents_json => |raw| return std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .parse_numbers = false }),
            .locator => |source| {
                var object: std.json.Value = .{ .object = .empty };
                try object.object.put(a, "id", .{ .string = "source" });
                try object.object.put(a, "url", .{ .string = source.url });
                try object.object.put(a, "media_type", .{ .string = source.mime });
                var documents: std.json.Value = .{ .array = .init(a) };
                try documents.array.append(object);
                return documents;
            },
        }
    }
};

pub fn extractionDocumentInput(a: Allocator, request: Request) !?ExtractionDocumentInput {
    const input = std.mem.trim(u8, request.source_text, " \t\r\n");
    const raw = std.mem.trim(u8, request.source_parts_json orelse input, " \t\r\n");
    if (std.mem.startsWith(u8, raw, "{")) {
        const documents = scanExtractionDocuments(a, raw) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null, // Ordinary text may start with a literal '{'.
        };
        if (documents) |value| return .{ .documents_json = value };
    }
    if (documentSourceMediaType(input, request.content_type)) |mime|
        return .{ .locator = .{ .url = input, .mime = mime } };
    return null;
}

fn scanExtractionDocuments(a: Allocator, raw: []const u8) !?[]const u8 {
    var scanner = std.json.Scanner.initCompleteInput(a, raw);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return error.SyntaxError;
    var documents: ?[]const u8 = null;
    while (try scanner.peekNextTokenType() != .object_end) {
        const selected = try nextExtractionDocumentKey(&scanner);
        const kind = try scanner.peekNextTokenType();
        switch (kind) {
            .object_end, .array_end, .end_of_document => return error.SyntaxError,
            else => {},
        }
        const start = scanner.cursor;
        try scanner.skipValue();
        if (selected) {
            if (documents != null) return error.SyntaxError;
            documents = raw[start..scanner.cursor];
        }
    }
    _ = try scanner.next();
    if (try scanner.next() != .end_of_document) return error.SyntaxError;
    return documents;
}

// Compare decoded key fragments without allocating even for huge or escaped
// unknown keys. The scanner still validates every discarded value's syntax.
fn nextExtractionDocumentKey(scanner: *std.json.Scanner) !bool {
    const name = "documents";
    var matched = true;
    var length: usize = 0;
    while (true) {
        const token = try scanner.next();
        var escaped: [4]u8 = undefined;
        const bytes: []const u8 = switch (token) {
            .string, .partial_string => |value| value,
            .partial_string_escaped_1 => |value| blk: {
                @memcpy(escaped[0..1], &value);
                break :blk escaped[0..1];
            },
            .partial_string_escaped_2 => |value| blk: {
                @memcpy(escaped[0..2], &value);
                break :blk escaped[0..2];
            },
            .partial_string_escaped_3 => |value| blk: {
                @memcpy(escaped[0..3], &value);
                break :blk escaped[0..3];
            },
            .partial_string_escaped_4 => |value| blk: {
                @memcpy(escaped[0..4], &value);
                break :blk escaped[0..4];
            },
            else => return error.SyntaxError,
        };
        if (matched) {
            if (bytes.len > name.len - length or !std.mem.eql(u8, bytes, name[length..][0..bytes.len])) {
                matched = false;
            } else length += bytes.len;
        }
        if (token == .string) return matched and length == name.len;
    }
}

pub fn documentSourceMediaType(url: []const u8, supplied: []const u8) ?[]const u8 {
    if (std.mem.eql(u8, supplied, "application/pdf") or std.mem.eql(u8, supplied, "application/vnd.openxmlformats-officedocument.presentationml.presentation")) return supplied;
    if (std.mem.indexOf(u8, url, "://") == null and !std.ascii.startsWithIgnoreCase(url, "data:")) return null;
    const path = url[0 .. std.mem.indexOfAny(u8, url, "?#") orelse url.len];
    if (std.ascii.endsWithIgnoreCase(path, ".pdf") or std.ascii.startsWithIgnoreCase(url, "data:application/pdf;")) return "application/pdf";
    if (std.ascii.endsWithIgnoreCase(path, ".pptx")) return "application/vnd.openxmlformats-officedocument.presentationml.presentation";
    return null;
}

pub const ProducerType = enum {
    copy,
    document_extraction,
    generator,
    reader,
    transcriber,
    extractor,
    decision,
    vector_labels,
    media_output,

    /// Whether a source template is interpreted as content parts after rendering.
    /// Copy preserves its output verbatim; document extraction consumes a locator.
    pub fn rendersTemplateParts(self: ProducerType) bool {
        return switch (self) {
            .copy, .document_extraction, .vector_labels, .media_output => false,
            .generator, .reader, .transcriber, .extractor, .decision => true,
        };
    }

    pub fn usesTemplateParts(self: ProducerType, source_template: []const u8) bool {
        return source_template.len > 0 and self.rendersTemplateParts();
    }

    pub fn parse(text: []const u8) ?ProducerType {
        if (std.mem.eql(u8, text, "vector_labels")) return .vector_labels;
        if (std.mem.eql(u8, text, "media_output")) return .media_output;
        if (std.mem.eql(u8, text, "decision")) return .decision;
        if (std.mem.eql(u8, text, "copy")) return .copy;
        if (std.mem.eql(u8, text, "document_extraction")) return .document_extraction;
        if (std.mem.eql(u8, text, "generator")) return .generator;
        if (std.mem.eql(u8, text, "reader")) return .reader;
        if (std.mem.eql(u8, text, "transcriber")) return .transcriber;
        if (std.mem.eql(u8, text, "extractor")) return .extractor;
        return null;
    }
};

const models = @import("../../../common/model_replacement.zig");

/// A borrowed slot in the parsed adapter. Keep the full configured ID in
/// the recipe, dispatch receipt and selector, including the connection.
pub const ModelSpec = struct {
    kind: ProducerType,
    provider: []const u8,
    model: []const u8,
    adapter: *std.json.Value,

    pub fn init(kind: ProducerType, adapter: *std.json.Value) !ModelSpec {
        const provider = models.providerName(adapter.*, kind == .decision) orelse return error.InvalidEnrichmentExecutionConfig;
        const model = models.modelName(adapter.*, switch (kind) {
            .reader => .reader,
            .transcriber => .transcriber,
            .decision => .decision,
            else => .other,
        }) orelse return error.InvalidEnrichmentExecutionConfig;
        return .{ .kind = kind, .provider = provider, .model = model, .adapter = adapter };
    }

    pub fn replace(self: *ModelSpec, arena: Allocator, next: []const u8) !void {
        const name = models.replacementName(self.model, next) orelse return error.InvalidEnrichmentExecutionConfig;
        if (std.mem.eql(u8, self.provider, "antfly")) {
            if (!validAntflyModel(name)) return error.InvalidEnrichmentExecutionConfig;
        } else if (std.mem.eql(u8, self.provider, "cloudflare")) {
            const cloudflare = @import("antfly_reader_config").cloudflare;
            switch (self.kind) {
                .decision => if (cloudflare.nativeTask(name) != .decide) return error.InvalidEnrichmentExecutionConfig,
                .extractor => if (cloudflare.nativeTask(name) != .extract) return error.InvalidEnrichmentExecutionConfig,
                .transcriber => if (!cloudflare.transcriptionModel(name)) return error.InvalidEnrichmentExecutionConfig,
                else => cloudflare.modelId(name) catch return error.InvalidEnrichmentExecutionConfig,
            }
        } else if (std.mem.indexOfScalar(u8, name, '@') != null) return error.InvalidEnrichmentExecutionConfig;
        try self.adapter.object.put(arena, "model", .{ .string = next });
        self.model = next;
    }

    fn digest(self: ModelSpec) [32]u8 {
        var out: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(self.model, &out, .{});
        return out;
    }
};

/// Resolve only the adapter-owned model. Schemas, prompts, endpoints and
/// credentials are immutable here. Never traverse arbitrary user objects.
pub fn modelSpec(kind: ProducerType, cfg: *std.json.Value) !ModelSpec {
    if (cfg.* != .object) return error.InvalidEnrichmentExecutionConfig;
    const inner = switch (kind) {
        .decision => cfg.object.getPtr("decider") orelse return error.InvalidEnrichmentExecutionConfig,
        .generator, .reader, .transcriber, .extractor => cfg,
        else => return error.InvalidEnrichmentExecutionConfig,
    };
    if (!models.compatible(inner.*)) return error.InvalidEnrichmentExecutionConfig;
    if (kind == .generator) return ModelSpec.init(kind, @import("execution_policy.zig").OutputAdapter.generator.target(inner));
    if (kind == .decision or kind == .extractor) {
        if (inner.object.getPtr("generator")) |generator| {
            if (generator.* != .null) return ModelSpec.init(.generator, generator);
        }
    }
    return ModelSpec.init(kind, inner);
}

fn invocationDigest(kind: ProducerType, cfg: *std.json.Value) ?[32]u8 {
    const spec = modelSpec(kind, cfg) catch return null;
    return spec.digest();
}

// Keep the original 32-byte input digest as the cache key. The suffix
// records a dispatch, never a seed or a cache hit. Bind attribution to the
// output as well, so a manual correction cannot inherit an old receipt.
pub const ModelReceipt = struct {
    buf: [132]u8 = undefined,

    pub fn encode(self: *ModelReceipt, state: []const u8, invocation: ?[32]u8, output: []const u8) []const u8 {
        return self.encodeReplay(state, invocation, output, null);
    }

    /// Only an explicit local replay stores a completion token. Its
    /// output can be durable before the consumer window is checkpointed.
    pub fn encodeReplay(self: *ModelReceipt, state: []const u8, invocation: ?[32]u8, output: []const u8, completion: ?[32]u8) []const u8 {
        if (state.len != 32) return state;
        const digest = invocation orelse return state;
        @memcpy(self.buf[0..32], state);
        @memcpy(self.buf[36..68], &digest);
        std.crypto.hash.sha2.Sha256.hash(output, self.buf[68..100], .{});
        if (completion) |token| {
            @memcpy(self.buf[32..36], "AMD2");
            @memcpy(self.buf[100..], &token);
            return &self.buf;
        }
        @memcpy(self.buf[32..36], "AMD1");
        return self.buf[0..100];
    }

    pub fn recognized(stored: []const u8) bool {
        return (stored.len == 100 and std.mem.eql(u8, stored[32..36], "AMD1")) or
            (stored.len == 132 and std.mem.eql(u8, stored[32..36], "AMD2"));
    }

    pub const Matched = struct {
        output: []const u8,
        receipt: []const u8,
        invocation: ?[32]u8 = null,
    };

    /// Reject misses using only the small receipt. The probe can advance
    /// before the batch, so recheck it alongside the output in one commit.
    /// Both slices are borrowed until the caller releases the batch reader.
    pub fn match(read: anytype, key: []const u8, state_key: []const u8, expected: []const u8) !?Matched {
        const prior = read.get(state_key) catch |err| if (err == error.NotFound) return null else return err;
        if (!sameInput(prior, expected)) return null;
        std.debug.assert(std.mem.lessThan(u8, key, state_key));
        var values: [2]?[]const u8 = undefined;
        try read.getManySorted(&.{ key, state_key }, &values);
        const stored = values[1] orelse return null;
        if (!sameInput(stored, expected)) return null;
        const output = values[0] orelse return null;
        const invocation = if (recognized(stored)) invocationForOutput(stored, output) orelse return null else null;
        return .{ .output = output, .receipt = stored, .invocation = invocation };
    }

    pub fn completedOutput(stored: []const u8, token: *const [32]u8) ?[32]u8 {
        if (stored.len != 132 or !recognized(stored) or !std.mem.eql(u8, stored[100..], token)) return null;
        return stored[68..100].*;
    }

    pub fn inputDigest(stored: []const u8) []const u8 {
        if (recognized(stored)) return stored[0..32];
        return stored;
    }

    pub fn sameInput(stored: []const u8, expected: []const u8) bool {
        return std.mem.eql(u8, inputDigest(stored), expected);
    }

    pub fn invocationForOutput(stored: []const u8, output: []const u8) ?[32]u8 {
        if (!recognized(stored)) return null;
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(output, &hash, .{});
        if (!std.mem.eql(u8, stored[68..100], &hash)) return null;
        return stored[36..68].*;
    }

    /// Check the small receipt before fetching a possibly large output.
    /// The caller must still verify these bytes against the selected value.
    pub fn attributedOutput(stored: []const u8, outgoing: *const [32]u8) ?[32]u8 {
        if (!recognized(stored) or !std.mem.eql(u8, stored[36..68], outgoing)) return null;
        return stored[68..100].*;
    }
};

/// Carry just the numeric limits used during batching. Model names
/// belong to the resolved adapter, never a second per-row policy copy.
pub const BatchLimits = struct {
    batch_items: ?usize = null,
    batch_bytes: ?usize = null,
    max_encoded_bytes_per_attachment: ?usize = null,

    pub fn fromPolicy(policy: *const @import("execution_policy.zig").ExecutionPolicy) BatchLimits {
        return .{
            .batch_items = policy.batch_items,
            .batch_bytes = policy.batch_bytes,
            .max_encoded_bytes_per_attachment = policy.max_encoded_bytes_per_attachment,
        };
    }
};

pub const ProducerConfig = struct {
    limits: BatchLimits = .{},
    invocation_digest: ?[32]u8 = null,
    type: ProducerType = .copy,
    config_json: []const u8 = "",

    pub fn deinit(self: *ProducerConfig, alloc: Allocator) void {
        if (self.config_json.len > 0) alloc.free(@constCast(self.config_json));
        self.* = undefined;
    }
};

pub fn parseProducerConfig(alloc: Allocator, raw: []const u8) !ProducerConfig {
    return parseInvocation(alloc, raw, "");
}

/// The active batch already owns the resolved adapter for matching
/// requests. Copy its final bytes before append can flush the batch.
/// A managed producer can have a separate, mutable execution override.
pub fn parseBatchProducer(alloc: Allocator, request: @import("enrichment_types.zig").GeneratedEnrichmentRequest, items: anytype) !ProducerConfig {
    if (items.len != 0) {
        const prior = &items[0];
        const artifact = @import("enrichment_types.zig").requestArtifactName;
        const name = artifact(request);
        if (!@import("../../../privacy/document.zig").isArtifactName(name) and
            std.mem.eql(u8, name, artifact(prior.request)) and
            std.mem.eql(u8, request.execution_json, prior.request.execution_json) and
            std.mem.eql(u8, request.producer_json, prior.request.producer_json))
        {
            return .{
                .type = prior.producer_type,
                .config_json = try alloc.dupe(u8, prior.config_json),
                .invocation_digest = prior.invocation_digest,
                .limits = prior.limits,
            };
        }
    }
    return parseInvocation(alloc, request.producer_json, request.execution_json);
}

/// Resolve the model and output budget on the same tree before encoding
/// the adapter once. Fingerprints still use the original recipe. Document
/// extraction applies its own per-role policy after parsing the routes.
pub fn parseInvocation(alloc: Allocator, raw: []const u8, execution_json: []const u8) !ProducerConfig {
    if (raw.len == 0) return .{};

    // A model overlay never interprets schema bounds or other numbers.
    // Preserve their literal values until the owning adapter parses them.
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .parse_numbers = false });
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidAssetProducerConfig;

    const type_value = parsed.value.object.get("type") orelse return error.InvalidAssetProducerConfig;
    if (type_value != .string) return error.InvalidAssetProducerConfig;
    const producer_type = ProducerType.parse(type_value.string) orelse return error.InvalidAssetProducerConfig;

    var config_value = parsed.value.object.get("config") orelse .null;
    const execution = @import("execution_policy.zig");
    const policy = if (producer_type == .document_extraction or execution_json.len == 0)
        execution.ExecutionPolicy{}
    else
        try execution.parseExecutionPolicyJson(alloc, execution_json);
    if (producer_type == .reader or producer_type == .generator) {
        if (policy.max_output_tokens_per_item) |budget| {
            if (config_value != .object) return error.InvalidEnrichmentExecutionConfig;
            const adapter: execution.OutputAdapter = if (producer_type == .generator) .generator else .reader;
            try adapter.setBudget(parsed.arena.allocator(), adapter.target(&config_value), budget);
        }
    }
    const digest = if (policy.invocation_model) |*name| blk: {
        var spec = try modelSpec(producer_type, &config_value);
        try spec.replace(parsed.arena.allocator(), name.slice());
        break :blk spec.digest();
    } else invocationDigest(producer_type, &config_value);

    const config_json = if (config_value == .null)
        ""
    else
        try std.json.Stringify.valueAlloc(alloc, config_value, .{});

    return .{
        .type = producer_type,
        .config_json = config_json,
        .invocation_digest = digest,
        .limits = BatchLimits.fromPolicy(&policy),
    };
}

pub const Request = struct {
    reader_task: enum { read, detect } = .read,
    producer_type: ProducerType,
    config_json: []const u8,
    source_text: []const u8,
    source_parts_json: ?[]const u8 = null,
    content_type: []const u8 = "",
    /// Only producers that generated the inline media themselves may set this
    /// value. User-authored fields and URLs remain untrusted by default.
    inline_media_trusted: bool = false,
    /// Recovery must distinguish a complete transcription from a capped prefix.
    require_complete_generation: bool = false,
    /// Stable source fingerprint for opt-in producer/inference profiling.
    source_fingerprint: ?[]const u8 = null,
    /// Stable per-item identity used when compatible requests from different
    /// documents share one provider batch.
    item_id: []const u8 = "",
    page_number: ?u32 = null,
    /// Trusted, borrowed encoded media generated inside Antfly. Providers that
    /// cannot consume binary media directly adapt this to their wire format at
    /// the final transport boundary.
    media: []const EncodedMedia = &.{},
    max_encoded_bytes_per_attachment: ?usize = null,
};

/// A model name follows the active installation. An explicit revision must
/// still be enforceable by registry selection, never silently downgraded.
pub fn validAntflyModel(name: []const u8) bool {
    if (std.mem.indexOfScalar(u8, name, '@') != null) return immutableAntflyModel(name);
    const id = if (std.mem.startsWith(u8, name, "hf:")) name[3..] else name;
    if (name.len > 256 or !models.validName(id) or std.mem.startsWith(u8, id, "connections/")) return false;
    var components = std.mem.splitScalar(u8, id, '/');
    while (components.next()) |part| {
        if (part[0] == ':' or part[part.len - 1] == ':' or std.mem.indexOf(u8, part, "::") != null) return false;
    }
    return true;
}

pub fn immutableAntflyModel(model: ?[]const u8) bool {
    const raw = model orelse return false;
    const name = if (std.mem.startsWith(u8, raw, "hf:")) raw[3..] else raw;
    const separator = std.mem.lastIndexOfScalar(u8, name, '@') orelse return false;
    const revision = name[separator + 1 ..];
    if (revision.len != 40 and revision.len != 64) return false;
    for (revision) |c| if (!std.ascii.isHex(c)) return false;
    // Only registry references enforce the revision at model selection. A
    // mutable directory or friendly alias named "model@<sha>" is not a pin.
    const reference = name[0..separator];
    const slash = std.mem.indexOfScalar(u8, reference, '/') orelse return false;
    const owner = reference[0..slash];
    const rest = reference[slash + 1 ..];
    const model_end = std.mem.indexOfScalar(u8, rest, ':') orelse rest.len;
    for ([_][]const u8{ owner, rest[0..model_end] }) |component| {
        if (component.len == 0 or std.mem.eql(u8, component, ".") or std.mem.eql(u8, component, "..")) return false;
        for (component) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.') return false;
    }
    if (model_end < rest.len) {
        const variant = rest[model_end + 1 ..];
        if (variant.len == 0) return false;
        for (variant) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.' and c != ':') return false;
    }
    return true;
}

pub const EncodedMedia = struct {
    bytes: []const u8,
    mime_type: []const u8,
};

pub const ProducedItem = inference_work.WorkItemResult([]u8);

pub const ProducedBatch = struct {
    items: []ProducedItem,
    execution: inference_work.ExecutionReport,
    /// Revision of the model actually dispatched, bound by an immutable model
    /// reference or a server-enforced capability lease. Discovery metadata and
    /// model_revision_pinning alone cannot populate this field.
    executed_model_revision: ?[32]u8 = null,
    /// An adapter can attest to dispatching the configured selector without
    /// claiming a weight revision. Only compatible recipes may reuse it.
    executed_selector: bool = false,
    observed_model_revision: ?[32]u8 = null,

    pub fn matchesExecution(self: *const @This(), caps: inference_work.InferenceCapabilities) bool {
        if (caps.model_revision) |expected|
            return std.meta.eql(expected, self.executed_model_revision orelse return false);
        return self.executed_selector and self.executed_model_revision == null and
            std.meta.eql(self.observed_model_revision, caps.observed_model_revision);
    }

    /// Validate the complete producer envelope against the logical requests
    /// that own its results. Execution telemetry is request-scoped at this
    /// boundary; task executors may keep finer-grained model telemetry inside
    /// their typed response, but it must not be confused with these items.
    pub fn validateForRequests(self: @This(), requests: []const Request) !void {
        try self.execution.validate();
        if (self.items.len != requests.len)
            return error.InvalidProducedBatchCardinality;
        if (self.execution.requested_items != requests.len)
            return error.InvalidProducedBatchExecutionCardinality;
        for (self.items, requests) |item, request| {
            const expected = inference_work.WorkIdentity{
                .item_id = request.item_id,
                .source_fingerprint = request.source_fingerprint,
                .page_number = request.page_number,
            };
            if (!item.identity.eql(expected))
                return error.InvalidAssetProducerResponseIdentity;
        }
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.items) |item| switch (item.result) {
            .value => |value| if (value.len > 0) alloc.free(value),
            .item_error => {},
        };
        if (self.items.len > 0) alloc.free(self.items);
        self.* = undefined;
    }

    /// Compatibility transfer for callers that cannot represent per-item
    /// failures. No successful sibling is leaked when one item failed.
    pub fn intoOutputs(self: *@This(), alloc: Allocator) ![][]u8 {
        for (self.items) |item| switch (item.result) {
            .value => {},
            .item_error => |failure| return failure.cause,
        };
        const out = try alloc.alloc([]u8, self.items.len);
        for (self.items, 0..) |*item, i| switch (item.result) {
            .value => |value| {
                out[i] = value;
                item.result = .{ .value = &.{} };
            },
            .item_error => unreachable,
        };
        return out;
    }
};

pub fn producedBatchFromOutputs(
    alloc: Allocator,
    requests: []const Request,
    outputs: [][]u8,
    execution: inference_work.ExecutionReport,
) !ProducedBatch {
    var outputs_owned = true;
    defer if (outputs_owned) {
        for (outputs) |output| alloc.free(output);
        alloc.free(outputs);
    };
    if (outputs.len != requests.len) return error.InvalidProducedBatchCardinality;
    try execution.validate();
    if (execution.requested_items != requests.len)
        return error.InvalidProducedBatchExecutionCardinality;
    const items = try alloc.alloc(ProducedItem, outputs.len);
    errdefer alloc.free(items);
    for (outputs, requests, 0..) |output, request, i| items[i] = .{
        .identity = .{
            .item_id = request.item_id,
            .source_fingerprint = request.source_fingerprint,
            .page_number = request.page_number,
        },
        .result = .{ .value = output },
    };
    alloc.free(outputs);
    outputs_owned = false;
    return .{ .items = items, .execution = execution };
}

pub const Producer = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    invocation_context: InvocationContext = .{},

    pub const VTable = struct {
        /// Supports selector-level acknowledgement when discovery cannot
        /// bind execution to a revision. Opaque adapters default to serial.
        reports_selector: bool = false,
        /// All entry points enforce Request.require_complete_generation against
        /// provider completion metadata or return an error.
        verifies_generation_completion: bool = false,
        produce: *const fn (ptr: *anyopaque, alloc: Allocator, request: Request) anyerror![]u8,
        produce_with_context: ?*const fn (ptr: *anyopaque, alloc: Allocator, request: Request, context: InvocationContext) anyerror![]u8 = null,
        produce_batch: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request) anyerror![][]u8 = null,
        produce_batch_with_context: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request, context: InvocationContext) anyerror![][]u8 = null,
        produce_batch_reported: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!ProducedBatch = null,
        produce_batch_reported_with_context: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request, context: InvocationContext) anyerror!ProducedBatch = null,
        batch_mode: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!inference_work.BatchMode = null,
        batch_mode_with_context: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request, context: InvocationContext) anyerror!inference_work.BatchMode = null,
        can_produce_batch: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!bool = null,
        capabilities_for_requests: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!?inference_work.InferenceCapabilities = null,
        capabilities_for_requests_with_context: ?*const fn (ptr: *anyopaque, alloc: Allocator, requests: []const Request, context: InvocationContext) anyerror!?inference_work.InferenceCapabilities = null,
        /// Complete peak-memory and result contract for the concrete route
        /// selected by these requests. Implementations that publish this hook
        /// apply it to every invocation, independent of how media is encoded.
        invocation_memory_for_requests: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
        ) anyerror!inference_work.InvocationMemoryPlan = null,
        invocation_memory_for_requests_with_context: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
            context: InvocationContext,
        ) anyerror!inference_work.InvocationMemoryPlan = null,
        deinit: ?*const fn (ptr: *anyopaque, alloc: Allocator) void = null,
        /// See embedder.DenseEmbedder.foreground_bounded. This is deliberately
        /// opt-in so a custom callback cannot silently defeat the write
        /// visibility deadline.
        foreground_bounded: bool = false,
        /// Optional request-aware refinement of foreground_bounded. Producers
        /// that can dispatch to both bounded transports and unbounded local
        /// callbacks use this hook to preserve the bounded fast path without
        /// overstating the contract for a particular request.
        foreground_bounded_for_requests: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
        ) anyerror!bool = null,
        /// Task-neutral physical raster transport. The logical task remains
        /// encoded by each Request and only resolved executors which advertise
        /// borrowed-raster support may install this callback. Every raster and
        /// identity slice is borrowed strictly for the synchronous call.
        produce_borrowed_raster_batch_reported: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
            rasters: []const antfly_image.BorrowedRasterAttachment,
        ) anyerror!ProducedBatch = null,
        produce_borrowed_raster_batch_reported_with_context: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
            rasters: []const antfly_image.BorrowedRasterAttachment,
            context: InvocationContext,
        ) anyerror!ProducedBatch = null,
        borrowed_raster_batch_available: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
        ) anyerror!bool = null,
        borrowed_raster_batch_available_with_context: ?*const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            requests: []const Request,
            context: InvocationContext,
        ) anyerror!bool = null,
    };

    pub fn withInvocationContext(self: Producer, context: InvocationContext) Producer {
        var scoped = self;
        scoped.invocation_context = context;
        return scoped;
    }

    pub fn foregroundBoundedForRequests(self: Producer, alloc: Allocator, requests: []const Request) !bool {
        // A finite implementation-specific timeout is not sufficient for a
        // foreground request: the provider must accept the caller's actual
        // deadline and cancellation token. Legacy callbacks remain available
        // to durable background replay, but can never advertise foreground
        // cancellability.
        if (self.vtable.produce_with_context == null) return false;
        if (self.vtable.foreground_bounded_for_requests) |foreground_bounded|
            return try foreground_bounded(self.ptr, alloc, requests);
        return self.vtable.foreground_bounded;
    }

    pub fn produce(self: Producer, alloc: Allocator, request: Request) ![]u8 {
        const requests = [_]Request{request};
        const plan = try self.resolvedInvocationPlan(alloc, &requests);
        if (plan) |resolved| {
            var bounded = inference_work.BoundedInvocationAllocator.init(
                alloc,
                try invocationAllocatorLimit(resolved, &requests),
            );
            const bounded_alloc = bounded.allocator();
            const output = self.invokeProduce(bounded_alloc, request) catch |err| {
                if (bounded.limit_exceeded) {
                    std.log.warn(
                        "asset producer invocation exceeded its memory plan: limit_bytes={d} peak_live_bytes={d} source_bytes={d} producer={s}",
                        .{ bounded.max_live_bytes, bounded.peak_live_bytes, request.source_text.len, @tagName(request.producer_type) },
                    );
                    return error.InferenceInvocationMemoryExceeded;
                }
                return err;
            };
            if (output.len > resolved.max_result_bytes_per_item or output.len > resolved.max_result_bytes) {
                alloc.free(output);
                return error.InferenceResultTooLarge;
            }
            return output;
        }
        return try self.invokeProduce(alloc, request);
    }

    fn invokeProduce(self: Producer, alloc: Allocator, request: Request) ![]u8 {
        if (self.vtable.produce_with_context) |produce_fn|
            return try produce_fn(self.ptr, alloc, request, self.invocation_context);
        return try self.vtable.produce(self.ptr, alloc, request);
    }

    pub fn produceWithContext(self: Producer, alloc: Allocator, request: Request, context: RequestContext) ![]u8 {
        try context.check();
        const output = try self.withInvocationContext(.fromRequestContext(context)).produce(alloc, request);
        context.check() catch |err| {
            alloc.free(output);
            return err;
        };
        return output;
    }

    pub fn produceBatch(self: Producer, alloc: Allocator, requests: []const Request) ![][]u8 {
        const plan = try self.resolvedInvocationPlan(alloc, requests);
        if (plan) |resolved| {
            var bounded = inference_work.BoundedInvocationAllocator.init(
                alloc,
                try invocationAllocatorLimit(resolved, requests),
            );
            const outputs = self.produceBatchUnchecked(bounded.allocator(), requests) catch |err| {
                if (bounded.limit_exceeded) return error.InferenceInvocationMemoryExceeded;
                return err;
            };
            validateOutputBytes(outputs, resolved.max_result_bytes_per_item, resolved.max_result_bytes) catch |err| {
                for (outputs) |output| if (output.len > 0) alloc.free(output);
                alloc.free(outputs);
                return err;
            };
            return outputs;
        }
        return try self.produceBatchUnchecked(alloc, requests);
    }

    fn produceBatchUnchecked(self: Producer, alloc: Allocator, requests: []const Request) ![][]u8 {
        if (self.vtable.produce_batch_with_context) |produce_batch|
            return try produce_batch(self.ptr, alloc, requests, self.invocation_context);
        if (self.vtable.produce_batch_reported_with_context != null or self.vtable.produce_batch_reported != null) {
            var batch = if (self.vtable.produce_batch_reported_with_context) |reported|
                try reported(self.ptr, alloc, requests, self.invocation_context)
            else
                try self.vtable.produce_batch_reported.?(self.ptr, alloc, requests);
            defer batch.deinit(alloc);
            return try batch.intoOutputs(alloc);
        }
        if (self.vtable.produce_batch) |produce_batch| return try produce_batch(self.ptr, alloc, requests);

        const out = try alloc.alloc([]u8, requests.len);
        errdefer {
            for (out) |item| {
                if (item.len > 0) alloc.free(item);
            }
            alloc.free(out);
        }
        for (out) |*item| item.* = "";
        for (requests, 0..) |request, i| {
            out[i] = try self.invokeProduce(alloc, request);
        }
        return out;
    }

    /// Returns the execution path that actually completed. Legacy callbacks
    /// are conservatively classified as compatibility execution; capability
    /// prediction is never presented as observed telemetry.
    pub fn produceBatchReported(self: Producer, alloc: Allocator, requests: []const Request) !ProducedBatch {
        const plan = try self.resolvedInvocationPlan(alloc, requests);
        if (plan) |resolved| {
            var bounded = inference_work.BoundedInvocationAllocator.init(
                alloc,
                try invocationAllocatorLimit(resolved, requests),
            );
            var batch = self.produceBatchReportedUnchecked(bounded.allocator(), requests) catch |err| {
                if (bounded.limit_exceeded) return error.InferenceInvocationMemoryExceeded;
                return err;
            };
            validateProducedResultBytes(
                batch.items,
                resolved.max_result_bytes_per_item,
                resolved.max_result_bytes,
            ) catch |err| {
                batch.deinit(alloc);
                return err;
            };
            return batch;
        }
        return try self.produceBatchReportedUnchecked(alloc, requests);
    }

    /// Execute a batch directly from caller-owned decoded rasters. This is a
    /// distinct transport entry point rather than a raw pseudo-MIME in
    /// Request.media: encoded and decoded byte limits have different meanings,
    /// and remote executors must continue through the encoded compatibility
    /// path. The callback must complete before this function returns.
    pub fn produceBorrowedRasterBatchReported(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
        rasters: []const antfly_image.BorrowedRasterAttachment,
    ) !ProducedBatch {
        if (requests.len == 0 or requests.len != rasters.len)
            return error.InvalidBorrowedRasterCardinality;
        for (rasters, requests) |raster, request| {
            try raster.validate();
            const expected = inference_work.WorkIdentity{
                .item_id = request.item_id,
                .source_fingerprint = request.source_fingerprint,
                .page_number = request.page_number,
            };
            const actual = inference_work.WorkIdentity{
                .item_id = raster.item_id,
                .source_fingerprint = raster.source_fingerprint,
                .page_number = raster.page_number,
            };
            if (!actual.eql(expected)) return error.InvalidBorrowedRasterIdentity;
        }
        const capabilities = (try self.capabilitiesForRequests(alloc, requests)) orelse
            return error.BorrowedRasterUnsupported;
        if (!capabilities.borrowed_rasters) return error.BorrowedRasterUnsupported;

        const plan = try self.resolvedInvocationPlan(alloc, requests);
        if (plan) |resolved| {
            var bounded = inference_work.BoundedInvocationAllocator.init(
                alloc,
                try invocationAllocatorLimit(resolved, requests),
            );
            var batch = self.produceBorrowedRasterBatchReportedUnchecked(
                bounded.allocator(),
                requests,
                rasters,
            ) catch |err| {
                if (bounded.limit_exceeded) return error.InferenceInvocationMemoryExceeded;
                return err;
            };
            validateProducedResultBytes(
                batch.items,
                resolved.max_result_bytes_per_item,
                resolved.max_result_bytes,
            ) catch |err| {
                batch.deinit(alloc);
                return err;
            };
            return batch;
        }
        return try self.produceBorrowedRasterBatchReportedUnchecked(alloc, requests, rasters);
    }

    /// Resolve both the logical model capability and the physical transport.
    /// Callers use this before choosing a render representation so a remote or
    /// older executor is rendered directly as encoded media, never rendered
    /// raw and then rerendered after a transport failure.
    pub fn borrowedRasterBatchAvailable(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
    ) !bool {
        if (requests.len == 0) return false;
        if (self.vtable.borrowed_raster_batch_available_with_context) |available|
            return try available(self.ptr, alloc, requests, self.invocation_context);
        if (self.vtable.borrowed_raster_batch_available) |available|
            return try available(self.ptr, alloc, requests);
        return false;
    }

    fn produceBorrowedRasterBatchReportedUnchecked(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
        rasters: []const antfly_image.BorrowedRasterAttachment,
    ) !ProducedBatch {
        var batch = if (self.vtable.produce_borrowed_raster_batch_reported_with_context) |reported|
            try reported(self.ptr, alloc, requests, rasters, self.invocation_context)
        else if (self.vtable.produce_borrowed_raster_batch_reported) |reported|
            try reported(self.ptr, alloc, requests, rasters)
        else
            return error.BorrowedRasterUnsupported;
        errdefer batch.deinit(alloc);
        try batch.validateForRequests(requests);
        return batch;
    }

    fn produceBatchReportedUnchecked(self: Producer, alloc: Allocator, requests: []const Request) !ProducedBatch {
        if (self.vtable.produce_batch_reported_with_context) |reported| {
            var batch = try reported(self.ptr, alloc, requests, self.invocation_context);
            errdefer batch.deinit(alloc);
            try batch.validateForRequests(requests);
            return batch;
        }
        if (self.vtable.produce_batch_reported) |reported| {
            var batch = try reported(self.ptr, alloc, requests);
            errdefer batch.deinit(alloc);
            try batch.validateForRequests(requests);
            return batch;
        }
        const items = try self.produceBatchUnchecked(alloc, requests);
        return try producedBatchFromOutputs(alloc, requests, items, inference_work.ExecutionReport.compatibility(requests.len));
    }

    fn resolvedInvocationPlan(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
    ) !?inference_work.InvocationMemoryPlan {
        if (requests.len == 0) return null;
        if (!self.vtable.verifies_generation_completion) for (requests) |request| {
            if (request.require_complete_generation) return error.UnsupportedInferenceFeature;
        };
        if (self.vtable.invocation_memory_for_requests == null and
            self.vtable.invocation_memory_for_requests_with_context == null)
        {
            if (requestsRequireInvocationContract(requests))
                return error.InferenceInvocationMemoryUnavailable;
            return null;
        }
        var plan = try self.resolveInvocationMemoryForRequests(alloc, requests);
        if (self.invocation_context.max_response_bytes) |limit| {
            plan.max_result_bytes = @min(plan.max_result_bytes, limit);
            plan.max_result_bytes_per_item = @min(plan.max_result_bytes_per_item, limit);
        }
        return plan;
    }

    /// Describes how the request set will execute. This preserves the important
    /// distinction between a fused/native model batch and an API-compatible
    /// serial loop.
    pub fn batchMode(self: Producer, alloc: Allocator, requests: []const Request) !inference_work.BatchMode {
        if (self.vtable.produce_batch == null and self.vtable.produce_batch_with_context == null and
            self.vtable.produce_batch_reported == null and self.vtable.produce_batch_reported_with_context == null) return .none;
        if (self.vtable.batch_mode_with_context) |batch_mode|
            return try batch_mode(self.ptr, alloc, requests, self.invocation_context);
        if (self.vtable.batch_mode) |batch_mode|
            return try batch_mode(self.ptr, alloc, requests);
        if (self.vtable.can_produce_batch) |can_produce_batch|
            return if (try can_produce_batch(self.ptr, alloc, requests)) .native else .none;
        return .serial_compatibility;
    }

    pub fn produceBatchWithContext(self: Producer, alloc: Allocator, requests: []const Request, context: RequestContext) ![][]u8 {
        try context.check();
        const out = try self.withInvocationContext(.fromRequestContext(context)).produceBatch(alloc, requests);
        context.check() catch |err| {
            for (out) |item| if (item.len > 0) alloc.free(item);
            alloc.free(out);
            return err;
        };
        return out;
    }

    /// Compatibility wrapper for callers that only need to choose between the
    /// batch entry point and singleton execution.
    pub fn canProduceBatch(self: Producer, alloc: Allocator, requests: []const Request) !bool {
        return try self.batchMode(alloc, requests) != .none;
    }

    pub fn capabilitiesForRequests(self: Producer, alloc: Allocator, requests: []const Request) !?inference_work.InferenceCapabilities {
        if (self.vtable.capabilities_for_requests_with_context) |resolve| {
            const result = try resolve(self.ptr, alloc, requests, self.invocation_context);
            if (result) |capabilities| try capabilities.validate();
            return result;
        }
        const resolve = self.vtable.capabilities_for_requests orelse return null;
        const result = try resolve(self.ptr, alloc, requests);
        if (result) |capabilities| try capabilities.validate();
        return result;
    }

    pub fn invocationMemoryForRequests(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
    ) !inference_work.InvocationMemoryPlan {
        if (self.vtable.invocation_memory_for_requests == null and
            self.vtable.invocation_memory_for_requests_with_context == null)
        {
            if (requestsRequireInvocationContract(requests))
                return error.InferenceInvocationMemoryUnavailable;
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 0 };
        }
        return try self.resolveInvocationMemoryForRequests(alloc, requests);
    }

    fn resolveInvocationMemoryForRequests(
        self: Producer,
        alloc: Allocator,
        requests: []const Request,
    ) !inference_work.InvocationMemoryPlan {
        const resolve = self.vtable.invocation_memory_for_requests;
        const resolve_with_context = self.vtable.invocation_memory_for_requests_with_context;
        if (resolve == null and resolve_with_context == null)
            return error.InferenceInvocationMemoryUnavailable;
        var bounded = inference_work.BoundedInvocationAllocator.init(
            alloc,
            try invocationResolutionLimit(requests),
        );
        const plan = (if (resolve_with_context) |contextual|
            contextual(self.ptr, bounded.allocator(), requests, self.invocation_context)
        else
            resolve.?(self.ptr, bounded.allocator(), requests)) catch |err| {
            if (bounded.limit_exceeded) return error.InferenceInvocationMemoryExceeded;
            return err;
        };
        if (requests.len > 0) try plan.validate();
        return plan;
    }

    pub fn deinit(self: Producer, alloc: Allocator) void {
        if (self.vtable.deinit) |deinit_fn| deinit_fn(self.ptr, alloc);
    }
};

fn requestsRequireInvocationContract(requests: []const Request) bool {
    for (requests) |request| {
        if (request.media.len > 0 or request.source_parts_json != null or
            switch (request.producer_type) {
                .reader, .generator, .extractor, .transcriber, .decision => true,
                .copy, .document_extraction, .vector_labels, .media_output => false,
            }) return true;
    }
    return false;
}

/// Planning a request (resolveInvocationMemoryForRequests) parses the
/// producer configuration into a generic JSON value tree and routes it. Those
/// allocations -- object maps, arena chunks, duplicated strings -- have a fixed
/// cost that does not shrink with the source text, so a budget derived only
/// from the request's own bytes starves the smallest requests: a 150-byte
/// markdown section with the ordinary GLiNER extractor config (schema with a
/// dozen entity and relation types, long-document options) resolved to a
/// budget of about 10 KB and failed with InferenceInvocationMemoryExceeded,
/// which is a terminal disposition, while every larger section passed. This
/// floor is a planning-only budget (the invocation itself is bounded by the
/// resolved plan), so it is set generously above what configuration parsing
/// can need.
const invocation_resolution_floor_bytes: usize = 1 << 20;

fn invocationResolutionLimit(requests: []const Request) !usize {
    return @max(invocation_resolution_floor_bytes, try invocationResolutionScaledLimit(requests));
}

fn invocationResolutionScaledLimit(requests: []const Request) !usize {
    var source_bytes: usize = 0;
    var config_structure: usize = 0;
    var source_structure: usize = 0;
    for (requests, 0..) |request, index| {
        const privacy = @import("../../../privacy/document.zig");
        if (std.mem.indexOf(u8, request.config_json, privacy.config_key) != null) {
            if (index == 0 or !std.mem.eql(u8, request.config_json, requests[index - 1].config_json)) {
                config_structure = try std.math.add(usize, config_structure, try std.math.mul(usize, 4, try privacy.jsonStructureBytes(request.config_json)));
            }
            source_structure = @max(source_structure, try privacy.jsonStructureBytes(request.source_text));
        }
        source_bytes = std.math.add(usize, source_bytes, request.config_json.len) catch
            return error.InferenceEncodedBytesExceeded;
        source_bytes = std.math.add(usize, source_bytes, request.source_text.len) catch
            return error.InferenceEncodedBytesExceeded;
        if (request.source_parts_json) |parts| source_bytes = std.math.add(
            usize,
            source_bytes,
            parts.len,
        ) catch return error.InferenceEncodedBytesExceeded;
    }
    const parsed = std.math.mul(usize, source_bytes, 8) catch
        return error.InferenceEncodedBytesExceeded;
    const control = std.math.mul(usize, @max(requests.len, 1), 4096) catch
        return error.InferenceEncodedBytesExceeded;
    const structures = std.math.add(usize, config_structure, source_structure) catch return error.InferenceEncodedBytesExceeded;
    const base = std.math.add(usize, parsed, control) catch return error.InferenceEncodedBytesExceeded;
    return std.math.add(usize, base, structures) catch error.InferenceEncodedBytesExceeded;
}

test "invocation resolution budget never falls below the fixed planning floor" {
    // Regression for the dogfood ingest: tiny sections with an ordinary
    // extractor config were rejected during planning, before any provider
    // ran, because the scaled budget was smaller than config parsing itself.
    const tiny = Request{
        .producer_type = .extractor,
        .config_json = "{\"provider\":\"antfly\",\"model\":\"gliner-boundary\",\"schema\":{\"entities\":[\"person\"]}}",
        .source_text = "This document tracks reader and OCR parity.",
        .content_type = "application/json",
    };
    const scaled = try invocationResolutionScaledLimit(&.{tiny});
    try std.testing.expect(scaled < invocation_resolution_floor_bytes);
    try std.testing.expectEqual(invocation_resolution_floor_bytes, try invocationResolutionLimit(&.{tiny}));

    // A large request still scales past the floor.
    const large_source = try std.testing.allocator.alloc(u8, 2 << 20);
    defer std.testing.allocator.free(large_source);
    @memset(large_source, 'a');
    var large = tiny;
    large.source_text = large_source;
    try std.testing.expect(try invocationResolutionLimit(&.{large}) > invocation_resolution_floor_bytes);
    try std.testing.expectEqual(try invocationResolutionScaledLimit(&.{large}), try invocationResolutionLimit(&.{large}));
}

fn invocationAllocatorLimit(
    plan: inference_work.InvocationMemoryPlan,
    requests: []const Request,
) !usize {
    var transport_copy_bytes: usize = 0;
    for (requests) |request| for (request.media) |media| {
        const resident = try plan.attachment_transport.peakResidentSize(media.bytes.len, media.mime_type.len);
        transport_copy_bytes = std.math.add(
            usize,
            transport_copy_bytes,
            resident - media.bytes.len,
        ) catch return error.InferenceEncodedBytesExceeded;
    };
    return std.math.add(usize, plan.allocator_limit_bytes, transport_copy_bytes) catch
        error.InferenceEncodedBytesExceeded;
}

fn validateOutputBytes(outputs: []const []u8, per_item_limit: usize, aggregate_limit: usize) !void {
    var total: usize = 0;
    for (outputs) |output| {
        if (output.len > per_item_limit) return error.InferenceResultTooLarge;
        total = std.math.add(usize, total, output.len) catch return error.InferenceResultTooLarge;
        if (total > aggregate_limit) return error.InferenceResultTooLarge;
    }
}

fn validateProducedResultBytes(items: []const ProducedItem, per_item_limit: usize, aggregate_limit: usize) !void {
    var total: usize = 0;
    for (items) |item| switch (item.result) {
        .value => |output| {
            if (output.len > per_item_limit) return error.InferenceResultTooLarge;
            total = std.math.add(usize, total, output.len) catch return error.InferenceResultTooLarge;
            if (total > aggregate_limit) return error.InferenceResultTooLarge;
        },
        .item_error => {},
    };
}

test "asset producer parses default copy" {
    var cfg = try parseProducerConfig(std.testing.allocator, "");
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expectEqual(ProducerType.copy, cfg.type);
    try std.testing.expectEqual(@as(usize, 0), cfg.config_json.len);
}

test "asset producer parses typed config" {
    const alloc = std.testing.allocator;
    var cfg = try parseProducerConfig(alloc,
        \\{"type":"reader","config":{"provider":"vertex","model":"gemini-2.5-flash"}}
    );
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(ProducerType.reader, cfg.type);
    try std.testing.expect(std.mem.indexOf(u8, cfg.config_json, "\"provider\":\"vertex\"") != null);
}

test "asset producer parses document extraction config" {
    const alloc = std.testing.allocator;
    var cfg = try parseProducerConfig(alloc,
        \\{"type":"document_extraction","config":{"routes":[{"match":{"content_type":"text/plain"},"extractor":{"type":"text","unit":"document"}}]}}
    );
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(ProducerType.document_extraction, cfg.type);
    try std.testing.expect(std.mem.indexOf(u8, cfg.config_json, "\"routes\"") != null);
}

test "page repair rejects text-only generation callbacks before dispatch" {
    const Stub = struct {
        fn produce(_: *anyopaque, _: Allocator, _: Request) ![]u8 {
            unreachable;
        }
    };
    var context: u8 = 0;
    const producer = Producer{ .ptr = &context, .vtable = &.{ .produce = Stub.produce } };
    const req = Request{ .producer_type = .generator, .config_json = "{}", .source_text = "", .require_complete_generation = true };
    try std.testing.expectError(error.UnsupportedInferenceFeature, producer.produce(std.testing.allocator, req));
    try std.testing.expectError(error.UnsupportedInferenceFeature, producer.produceBatchReported(std.testing.allocator, &.{req}));
}

test "asset producer media invocation memory fails closed without route contract" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) ![]u8 {
            return try alloc.alloc(u8, 0);
        }
    };
    var context: u8 = 0;
    const producer = Producer{
        .ptr = &context,
        .vtable = &.{ .produce = Stub.produce },
    };
    const media = [_]EncodedMedia{.{ .bytes = &.{1}, .mime_type = "image/png" }};
    const request = Request{
        .producer_type = .reader,
        .config_json = "{}",
        .source_text = "",
        .inline_media_trusted = true,
        .media = &media,
    };
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        producer.invocationMemoryForRequests(std.testing.allocator, &.{request}),
    );
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        producer.produce(std.testing.allocator, request),
    );
}

test "asset producer enforces media allocator and result contracts at execution" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, request: Request) ![]u8 {
            return try alloc.alloc(u8, request.source_text.len);
        }

        fn memory(
            _: *anyopaque,
            _: Allocator,
            _: []const Request,
        ) !inference_work.InvocationMemoryPlan {
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 16,
                .allocator_limit_bytes = 16,
                .max_result_bytes_per_item = 4,
                .max_result_bytes = 4,
            };
        }
    };
    var context: u8 = 0;
    const producer = Producer{
        .ptr = &context,
        .vtable = &.{
            .produce = Stub.produce,
            .invocation_memory_for_requests = Stub.memory,
        },
    };
    const media = [_]EncodedMedia{.{ .bytes = &.{1}, .mime_type = "image/png" }};
    var request = Request{
        .producer_type = .reader,
        .config_json = "{}",
        .source_text = "12345",
        .inline_media_trusted = true,
        .media = &media,
    };
    try std.testing.expectError(
        error.InferenceResultTooLarge,
        producer.produce(std.testing.allocator, request),
    );
    request.source_text = "12345678901234567";
    try std.testing.expectError(
        error.InferenceInvocationMemoryExceeded,
        producer.produce(std.testing.allocator, request),
    );
}

test "asset producer enforces invocation contracts for non-media and source parts" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, request: Request) ![]u8 {
            return try alloc.dupe(u8, request.source_text);
        }

        fn memory(_: *anyopaque, _: Allocator, _: []const Request) !inference_work.InvocationMemoryPlan {
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 32,
                .allocator_limit_bytes = 32,
                .max_result_bytes_per_item = 4,
                .max_result_bytes = 4,
            };
        }
    };
    var context: u8 = 0;
    const bounded = Producer{
        .ptr = &context,
        .vtable = &.{
            .produce = Stub.produce,
            .invocation_memory_for_requests = Stub.memory,
        },
    };
    try std.testing.expectError(
        error.InferenceResultTooLarge,
        bounded.produce(std.testing.allocator, .{
            .producer_type = .copy,
            .config_json = "{}",
            .source_text = "12345",
        }),
    );

    const legacy = Producer{
        .ptr = &context,
        .vtable = &.{ .produce = Stub.produce },
    };
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        legacy.produce(std.testing.allocator, .{
            .producer_type = .generator,
            .config_json = "{}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"hello\"}]",
        }),
    );
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        legacy.produce(std.testing.allocator, .{
            .producer_type = .transcriber,
            .config_json = "{}",
            .source_text = "file:///tmp/audio.wav",
        }),
    );
    try std.testing.expectError(
        error.InferenceInvocationMemoryUnavailable,
        legacy.produce(std.testing.allocator, .{
            .producer_type = .reader,
            .config_json = "{}",
            .source_text = "https://example.invalid/page.png",
        }),
    );
}

test "asset producer enforces invocation contracts with per-item and aggregate result ceilings" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) ![]u8 {
            return try alloc.alloc(u8, 5);
        }

        fn memory(_: *anyopaque, _: Allocator, requests: []const Request) !inference_work.InvocationMemoryPlan {
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 128,
                .allocator_limit_bytes = 128,
                .max_result_bytes_per_item = 4,
                .max_result_bytes = 4 * requests.len,
            };
        }
    };
    var context: u8 = 0;
    const producer = Producer{
        .ptr = &context,
        .vtable = &.{
            .produce = Stub.produce,
            .invocation_memory_for_requests = Stub.memory,
        },
    };
    const requests = [_]Request{
        .{ .producer_type = .reader, .config_json = "{}", .source_text = "a" },
        .{ .producer_type = .reader, .config_json = "{}", .source_text = "b" },
    };
    try std.testing.expectError(
        error.InferenceResultTooLarge,
        producer.produceBatch(std.testing.allocator, &requests),
    );
}

test "asset producer still bounds boundary allocations with executor-owned model admission" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) ![]u8 {
            const scratch = try alloc.alloc(u8, 4096);
            defer alloc.free(scratch);
            return try alloc.alloc(u8, 1);
        }

        fn memory(_: *anyopaque, _: Allocator, _: []const Request) !inference_work.InvocationMemoryPlan {
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 64,
                .allocator_limit_bytes = 64,
                .allocator_owner = .executor,
                .max_result_bytes_per_item = 1,
                .max_result_bytes = 1,
            };
        }
    };
    var context: u8 = 0;
    const producer = Producer{
        .ptr = &context,
        .vtable = &.{
            .produce = Stub.produce,
            .invocation_memory_for_requests = Stub.memory,
        },
    };
    try std.testing.expectError(
        error.InferenceInvocationMemoryExceeded,
        producer.produce(std.testing.allocator, .{
            .producer_type = .reader,
            .config_json = "{}",
            .source_text = "https://example.invalid/page.png",
        }),
    );
}

test "asset producer bounds invocation contract resolution allocations" {
    const Stub = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) ![]u8 {
            return try alloc.alloc(u8, 0);
        }

        fn memory(_: *anyopaque, alloc: Allocator, _: []const Request) !inference_work.InvocationMemoryPlan {
            // Resolution is bounded by the fixed planning floor for a tiny
            // request, so an allocation just past it must be refused.
            _ = try alloc.alloc(u8, invocation_resolution_floor_bytes + 1);
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 1,
                .allocator_limit_bytes = 1,
                .max_result_bytes_per_item = 1,
                .max_result_bytes = 1,
            };
        }
    };
    var context: u8 = 0;
    const producer = Producer{
        .ptr = &context,
        .vtable = &.{
            .produce = Stub.produce,
            .invocation_memory_for_requests = Stub.memory,
        },
    };
    try std.testing.expectError(
        error.InferenceInvocationMemoryExceeded,
        producer.produce(std.testing.allocator, .{
            .producer_type = .copy,
            .config_json = "{}",
            .source_text = "small",
        }),
    );
}

test "asset producer parses extractor config" {
    const alloc = std.testing.allocator;
    var cfg = try parseProducerConfig(alloc,
        \\{"type":"extractor","config":{"provider":"antfly","model":"gliner","schema":{"entities":["person"]}}}
    );
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(ProducerType.extractor, cfg.type);
    try std.testing.expect(std.mem.indexOf(u8, cfg.config_json, "\"entities\"") != null);
}

test "asset producer destroys returned values when reported metadata is invalid" {
    const Fake = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) anyerror![]u8 {
            return try alloc.dupe(u8, "unused");
        }

        fn produceBatchReported(_: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!ProducedBatch {
            const items = try alloc.alloc(ProducedItem, requests.len);
            errdefer alloc.free(items);
            for (items, requests) |*item, request| item.* = .{
                .identity = .{
                    .item_id = request.item_id,
                    .source_fingerprint = request.source_fingerprint,
                    .page_number = request.page_number,
                },
                .result = .{ .value = try alloc.dupe(u8, "owned-result") },
            };
            return .{
                .items = items,
                // Deliberately omits the completed serial items.
                .execution = .{ .requested_items = requests.len },
            };
        }

        fn memory(_: *anyopaque, _: Allocator, requests: []const Request) !inference_work.InvocationMemoryPlan {
            const limit = 1024 * requests.len;
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = limit,
                .allocator_limit_bytes = limit,
                .max_result_bytes_per_item = 256,
                .max_result_bytes = limit,
            };
        }
    };

    var context: u8 = 0;
    const producer: Producer = .{
        .ptr = &context,
        .vtable = &.{
            .produce = Fake.produce,
            .produce_batch_reported = Fake.produceBatchReported,
            .invocation_memory_for_requests = Fake.memory,
        },
    };
    const requests = [_]Request{.{
        .producer_type = .reader,
        .config_json = "{}",
        .source_text = "source",
        .item_id = "item-0",
    }};
    try std.testing.expectError(
        error.InvalidExecutionReport,
        producer.produceBatchReported(std.testing.allocator, &requests),
    );
}

test "asset producer destroys returned values when reported cardinality is invalid" {
    const Fake = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) anyerror![]u8 {
            return try alloc.dupe(u8, "unused");
        }

        fn produceBatchReported(_: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!ProducedBatch {
            const items = try alloc.alloc(ProducedItem, 1);
            errdefer alloc.free(items);
            items[0] = .{
                .identity = .{ .item_id = requests[0].item_id },
                .result = .{ .value = try alloc.dupe(u8, "owned-result") },
            };
            return .{
                .items = items,
                .execution = inference_work.ExecutionReport.serial(requests.len),
            };
        }

        fn memory(_: *anyopaque, _: Allocator, requests: []const Request) !inference_work.InvocationMemoryPlan {
            const limit = 1024 * requests.len;
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = limit,
                .allocator_limit_bytes = limit,
                .max_result_bytes_per_item = 256,
                .max_result_bytes = limit,
            };
        }
    };

    var context: u8 = 0;
    const producer: Producer = .{
        .ptr = &context,
        .vtable = &.{
            .produce = Fake.produce,
            .produce_batch_reported = Fake.produceBatchReported,
            .invocation_memory_for_requests = Fake.memory,
        },
    };
    const requests = [_]Request{
        .{ .producer_type = .reader, .config_json = "{}", .source_text = "source-0", .item_id = "item-0" },
        .{ .producer_type = .reader, .config_json = "{}", .source_text = "source-1", .item_id = "item-1" },
    };
    try std.testing.expectError(
        error.InvalidProducedBatchCardinality,
        producer.produceBatchReported(std.testing.allocator, &requests),
    );
}

test "asset producer destroys returned values when execution telemetry describes different logical items" {
    const Fake = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) anyerror![]u8 {
            return try alloc.dupe(u8, "unused");
        }

        fn produceBatchReported(_: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!ProducedBatch {
            const items = try alloc.alloc(ProducedItem, requests.len);
            errdefer alloc.free(items);
            items[0] = .{
                .identity = .{ .item_id = requests[0].item_id },
                .result = .{ .value = try alloc.dupe(u8, "owned-result") },
            };
            // This is internally coherent executor telemetry, but it describes
            // two nested inputs rather than the one ProducedItem/request.
            return .{ .items = items, .execution = inference_work.ExecutionReport.serial(2) };
        }

        fn memory(_: *anyopaque, _: Allocator, requests: []const Request) !inference_work.InvocationMemoryPlan {
            const limit = 1024 * requests.len;
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = limit,
                .allocator_limit_bytes = limit,
                .max_result_bytes_per_item = 256,
                .max_result_bytes = limit,
            };
        }
    };

    var context: u8 = 0;
    const producer: Producer = .{
        .ptr = &context,
        .vtable = &.{
            .produce = Fake.produce,
            .produce_batch_reported = Fake.produceBatchReported,
            .invocation_memory_for_requests = Fake.memory,
        },
    };
    const requests = [_]Request{.{
        .producer_type = .reader,
        .config_json = "{}",
        .source_text = "source",
        .item_id = "item-0",
    }};
    try std.testing.expectError(
        error.InvalidProducedBatchExecutionCardinality,
        producer.produceBatchReported(std.testing.allocator, &requests),
    );
}

test "asset producer destroys returned values when result identity mismatches its request" {
    const Fake = struct {
        fn produce(_: *anyopaque, alloc: Allocator, _: Request) anyerror![]u8 {
            return try alloc.dupe(u8, "unused");
        }

        fn produceBatchReported(_: *anyopaque, alloc: Allocator, requests: []const Request) anyerror!ProducedBatch {
            const items = try alloc.alloc(ProducedItem, requests.len);
            errdefer alloc.free(items);
            items[0] = .{
                .identity = .{ .item_id = "different-item" },
                .result = .{ .value = try alloc.dupe(u8, "owned-result") },
            };
            return .{ .items = items, .execution = inference_work.ExecutionReport.serial(requests.len) };
        }

        fn memory(_: *anyopaque, _: Allocator, requests: []const Request) !inference_work.InvocationMemoryPlan {
            const limit = 1024 * requests.len;
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = limit,
                .allocator_limit_bytes = limit,
                .max_result_bytes_per_item = 256,
                .max_result_bytes = limit,
            };
        }
    };

    var context: u8 = 0;
    const producer: Producer = .{
        .ptr = &context,
        .vtable = &.{
            .produce = Fake.produce,
            .produce_batch_reported = Fake.produceBatchReported,
            .invocation_memory_for_requests = Fake.memory,
        },
    };
    const requests = [_]Request{.{
        .producer_type = .generator,
        .config_json = "{}",
        .source_text = "source",
        .source_fingerprint = "document",
        .item_id = "item-0",
        .page_number = 1,
    }};
    try std.testing.expectError(
        error.InvalidAssetProducerResponseIdentity,
        producer.produceBatchReported(std.testing.allocator, &requests),
    );
}

test "asset producer enforces invocation contracts with immutable planning and execution context" {
    const State = struct {
        planning_calls: usize = 0,
        execution_calls: usize = 0,

        fn legacyProduce(_: *anyopaque, _: Allocator, _: Request) anyerror![]u8 {
            return error.LegacyCallbackInvoked;
        }

        fn produceWithContext(
            ptr: *anyopaque,
            alloc: Allocator,
            _: Request,
            context: InvocationContext,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.execution_calls += 1;
            try std.testing.expectEqual(@as(?u64, 1234), context.deadline_ns);
            try std.testing.expectEqual(@as(?usize, 2048), context.max_response_bytes);
            try context.cancellation.check();
            try std.testing.expect(context.io != null);
            return try alloc.dupe(u8, "contextual");
        }

        fn memoryWithContext(
            ptr: *anyopaque,
            _: Allocator,
            _: []const Request,
            context: InvocationContext,
        ) anyerror!inference_work.InvocationMemoryPlan {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.planning_calls += 1;
            try std.testing.expectEqual(@as(?u64, 1234), context.deadline_ns);
            try std.testing.expectEqual(@as(?usize, 2048), context.max_response_bytes);
            return .{
                .attachment_transport = .borrowed_binary,
                .fixed_bytes = 4096,
                .allocator_limit_bytes = 4096,
                .max_result_bytes_per_item = 1024,
                .max_result_bytes = 1024,
            };
        }
    };

    var state = State{};
    const producer = Producer{
        .ptr = &state,
        .vtable = &.{
            .produce = State.legacyProduce,
            .produce_with_context = State.produceWithContext,
            .invocation_memory_for_requests_with_context = State.memoryWithContext,
        },
    };
    var canceled = std.atomic.Value(bool).init(false);
    const scoped = producer.withInvocationContext(.{
        .io = std.Io.Threaded.global_single_threaded.io(),
        .deadline_ns = 1234,
        .cancellation = CancellationToken.fromAtomic(&canceled),
        .max_response_bytes = 2048,
    });
    const result = try scoped.produce(std.testing.allocator, .{
        .producer_type = .generator,
        .config_json = "{}",
        .source_text = "source",
    });
    defer std.testing.allocator.free(result);

    try std.testing.expectEqualStrings("contextual", result);
    try std.testing.expectEqual(@as(usize, 1), state.planning_calls);
    try std.testing.expectEqual(@as(usize, 1), state.execution_calls);
    try std.testing.expectEqual(@as(?u64, null), producer.invocation_context.deadline_ns);
    try std.testing.expectEqual(@as(?usize, null), producer.invocation_context.max_response_bytes);
}

test "asset producer forwards request context to cancellable implementations" {
    const Probe = struct {
        context_calls: usize = 0,

        fn legacy(_: *anyopaque, _: Allocator, _: Request) anyerror![]u8 {
            return error.LegacyCallbackInvoked;
        }

        fn controlled(raw: *anyopaque, alloc: Allocator, _: Request, context: InvocationContext) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.check();
            self.context_calls += 1;
            return try alloc.dupe(u8, "controlled");
        }
    };

    var probe = Probe{};
    const producer = Producer{
        .ptr = &probe,
        .vtable = &.{ .produce = Probe.legacy, .produce_with_context = Probe.controlled },
    };
    const output = try producer.produceWithContext(std.testing.allocator, .{
        .producer_type = .copy,
        .config_json = "",
        .source_text = "input",
    }, .{ .io = std.testing.io, .deadline_ns = null });
    defer std.testing.allocator.free(output);
    try std.testing.expectEqualStrings("controlled", output);
    try std.testing.expectEqual(@as(usize, 1), probe.context_calls);
}

test "asset producer preserves legacy native batch under request context" {
    const Probe = struct {
        batch_calls: usize = 0,
        cancel_after_batch: ?*std.atomic.Value(bool) = null,

        fn single(_: *anyopaque, _: Allocator, _: Request) anyerror![]u8 {
            return error.SingleCallbackInvoked;
        }

        fn batch(raw: *anyopaque, alloc: Allocator, requests: []const Request) anyerror![][]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.batch_calls += 1;
            const out = try alloc.alloc([]u8, requests.len);
            for (out) |*item| item.* = "";
            errdefer {
                for (out) |item| if (item.len > 0) alloc.free(item);
                alloc.free(out);
            }
            for (out, requests) |*item, request| item.* = try alloc.dupe(u8, request.source_text);
            if (self.cancel_after_batch) |cancelled| cancelled.store(true, .release);
            return out;
        }
    };

    const requests = [_]Request{
        .{ .producer_type = .copy, .config_json = "", .source_text = "one" },
        .{ .producer_type = .copy, .config_json = "", .source_text = "two" },
    };
    var probe = Probe{};
    const producer = Producer{
        .ptr = &probe,
        .vtable = &.{ .produce = Probe.single, .produce_batch = Probe.batch },
    };
    try std.testing.expect(try producer.canProduceBatch(std.testing.allocator, &requests));
    const output = try producer.produceBatchWithContext(
        std.testing.allocator,
        &requests,
        .{ .io = std.testing.io, .deadline_ns = null },
    );
    defer {
        for (output) |item| std.testing.allocator.free(item);
        std.testing.allocator.free(output);
    }
    try std.testing.expectEqual(@as(usize, 1), probe.batch_calls);
    try std.testing.expectEqualStrings("one", output[0]);
    try std.testing.expectEqualStrings("two", output[1]);

    var cancelled = std.atomic.Value(bool).init(false);
    probe.cancel_after_batch = &cancelled;
    try std.testing.expectError(error.Cancelled, producer.produceBatchWithContext(
        std.testing.allocator,
        &requests,
        .{
            .io = std.testing.io,
            .deadline_ns = null,
            .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&cancelled),
        },
    ));
    try std.testing.expectEqual(@as(usize, 2), probe.batch_calls);
}

test "content aware OCR rotation follows reader and transcriber dispatch defaults" {
    const a = std.testing.allocator;
    const policy =
        \\{"invocation_model":"next"}
    ;
    inline for (.{
        .{ "reader", "openai", "gpt-4.1-mini" },
        .{ "reader", "vertex", "gemini-2.5-flash" },
        .{ "transcriber", "openai", "whisper-1" },
        .{ "transcriber", "vertex", "latest_long" },
    }) |case| {
        const prefix = "{\"type\":\"" ++ case[0] ++ "\",\"config\":{\"provider\":\"" ++ case[1] ++ "\"";
        const expected = "{\"provider\":\"" ++ case[1] ++ "\",\"model\":\"next\"}";
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(case[2], &digest, .{});
        for ([_][]const u8{ prefix ++ "}}", prefix ++ ",\"model\":null}}" }) |recipe| {
            var original = try parseProducerConfig(a, recipe);
            defer original.deinit(a);
            try std.testing.expectEqual(@as(?[32]u8, digest), original.invocation_digest);
            var rotated = try parseInvocation(a, recipe, policy);
            defer rotated.deinit(a);
            try std.testing.expectEqualStrings(expected, rotated.config_json);
        }
    }
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseInvocation(a,
        \\{"type":"reader","config":{"provider":"apple"}}
    , policy));
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseInvocation(a,
        \\{"type":"generator","config":{"provider":"openai"}}
    , policy));
}

test "content aware OCR model rotation preserves rolling names across non-vector adapters" {
    const a = std.testing.allocator;
    inline for (.{ "reader", "transcriber", "extractor", "generator", "decision" }) |kind| {
        const cfg = if (comptime std.mem.eql(u8, kind, "decision")) "{\"decider\":{\"model\":\"org/before\"}}" else "{\"provider\":\"antfly\",\"model\":\"org/before\"}";
        const raw = "{\"type\":\"" ++ kind ++ "\",\"config\":" ++ cfg ++ "}";
        var result = try parseInvocation(a, raw, "{\"invocation_model\":\"org/after:fp16\"}");
        defer result.deinit(a);
        try std.testing.expect(std.mem.indexOf(u8, result.config_json, "\"org/after:fp16\"") != null);
        try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseInvocation(a, raw, "{\"invocation_model\":\"org/after@bad\"}"));
    }
    try std.testing.expect(validAntflyModel("reader"));
    try std.testing.expect(!validAntflyModel("hf:"));
    for ([_][]const u8{ "hf:.", "hf:connections/alias", "owner/:variant", "owner/name::v" }) |bad|
        try std.testing.expect(!validAntflyModel(bad));
    try std.testing.expect(!validAntflyModel("reader@main"));
    try std.testing.expect(!validAntflyModel("../reader"));
}

test "content aware OCR model rotation attributes the adapter before and after replacement" {
    const a = std.testing.allocator;
    const pin = "@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    inline for (.{
        .{ .kind = "decision", .config = .{ .decider = .{ .model = "org/old" ++ pin } }, .next = "org/new" ++ pin },
        .{ .kind = "decision", .config = .{ .decider = .{ .provider = "cloudflare", .model = "@cf/cloudflare/clef" } }, .next = "@cf/cloudflare/clef-flash" },
        .{ .kind = "decision", .config = .{ .decider = .{ .decision_method = "generated", .generator = .{ .provider = "cloudflare", .model = "@cf/owner/old" } } }, .next = "@hf/owner/next" },
        .{ .kind = "reader", .config = .{ .provider = "antfly", .model = "connections/review/models/org/old" ++ pin }, .next = "connections/review/models/org/new" ++ pin },
    }) |case| {
        const raw = try std.json.Stringify.valueAlloc(a, .{ .type = case.kind, .config = case.config }, .{});
        defer a.free(raw);
        var recipe = try parseProducerConfig(a, raw);
        defer recipe.deinit(a);
        const original = recipe.invocation_digest.?;
        const policy = try std.json.Stringify.valueAlloc(a, .{ .invocation_model = case.next }, .{});
        defer a.free(policy);
        var updated = try parseInvocation(a, raw, policy);
        defer updated.deinit(a);
        var expected: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(case.next, &expected, .{});
        try std.testing.expect(!std.mem.eql(u8, &expected, &original));
        try std.testing.expectEqual(expected, updated.invocation_digest.?);
    }
}

test "content aware OCR reader budget targets the reader even with extra provider options" {
    const a = std.testing.allocator;
    const adapter =
        \\{"provider":"openai","model":"original","max_tokens":9,"max_completion_tokens":31,"generator":{"max_tokens":47}}
    ;
    const policy =
        \\{"invocation_model":"new","max_output_tokens_per_item":73}
    ;
    var resolved = try parseInvocation(a, "{\"type\":\"reader\",\"config\":" ++ adapter ++ "}", policy);
    defer resolved.deinit(a);
    const parsed = try std.json.parseFromSlice(@import("antfly_reader_config").Config, a, resolved.config_json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expectEqualStrings("new", parsed.value.model.?);
    try std.testing.expectEqual(@as(?i64, 73), parsed.value.max_tokens);
    try std.testing.expect(std.mem.indexOf(u8, resolved.config_json, "\"max_completion_tokens\":31") != null);
}

test "content aware OCR generator rotation preserves the OpenAI completion token field" {
    const a = std.testing.allocator;
    const adapter =
        \\{"provider":"openai","model":"old","max_completion_tokens":9}
    ;
    const policy =
        \\{"invocation_model":"new","max_output_tokens_per_item":73}
    ;
    inline for (.{ adapter, "{\"generator\":" ++ adapter ++ "}" }) |cfg| {
        var resolved = try parseInvocation(a, "{\"type\":\"generator\",\"config\":" ++ cfg ++ "}", policy);
        defer resolved.deinit(a);
        var parsed = try @import("../../../generating/producer_config.zig").parse(a, resolved.config_json);
        defer parsed.deinit(a);
        try std.testing.expectEqualStrings("new", parsed.generator.model);
        try std.testing.expectEqual(@as(?i64, 73), parsed.generator.max_completion_tokens);
    }
}

test "content aware OCR invocation batches resolve once and own the selected adapter across flush" {
    const Case = struct {
        const raw =
            \\{"type":"generator","config":{"generator":{"provider":"vertex","model":"old","max_tokens":9},"output_schema":{"model":"unchanged","minimum":1e-400,"maximum":1.0000000000000001}}}
        ;
        const policy =
            \\{"invocation_model":"new","max_output_tokens_per_item":73,"batch_items":7,"batch_bytes":8192,"max_encoded_bytes_per_attachment":128}
        ;
        const expected =
            \\{"generator":{"provider":"vertex","model":"new","max_tokens":73},"output_schema":{"model":"unchanged","minimum":1e-400,"maximum":1.0000000000000001}}
        ;

        fn run(a: Allocator) !void {
            const request = @import("enrichment_types.zig").GeneratedEnrichmentRequest{
                .kind = .asset,
                .index_name = "summary",
                .source_field = "body",
                .doc_key = "one",
                .producer_json = raw,
                .execution_json = policy,
            };
            var buf: [expected.len]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&buf);
            var second = blk: {
                var first = try parseInvocation(a, raw, policy);
                defer first.deinit(a);
                try std.testing.expectEqualStrings(expected, first.config_json);
                const prior = .{
                    .request = request,
                    .producer_type = first.type,
                    .config_json = first.config_json,
                    .invocation_digest = first.invocation_digest,
                    .limits = first.limits,
                };
                var next = request;
                next.doc_key = "two";
                next.execution_json = "{}";
                var other = try parseBatchProducer(a, next, &[_]@TypeOf(prior){prior});
                defer other.deinit(a);
                try std.testing.expectEqual(@as(?usize, null), other.limits.batch_items);
                try std.testing.expect(!std.meta.eql(first.invocation_digest, other.invocation_digest));
                next.execution_json = policy;
                // An exact hit only needs space for its own final bytes.
                break :blk try parseBatchProducer(fixed.allocator(), next, &[_]@TypeOf(prior){prior});
            };
            defer second.deinit(fixed.allocator());
            try std.testing.expectEqualStrings(expected, second.config_json);
            try std.testing.expectEqual(@as(?usize, 7), second.limits.batch_items);
            try std.testing.expectEqual(@as(?usize, 8192), second.limits.batch_bytes);
            try std.testing.expectEqual(@as(?usize, 128), second.limits.max_encoded_bytes_per_attachment);
            var hash: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash("new", &hash, .{});
            try std.testing.expectEqual(hash, second.invocation_digest.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "content aware OCR model receipts bind the invoked adapter and output" {
    const a = std.testing.allocator;
    const recipe =
        \\{"type":"generator","config":{"generator":{"provider":"vertex","model":"old","api_url":"https://example.test"},"output_schema":{"model":"unchanged"}}}
    ;
    var producer = try parseInvocation(a, recipe, "{\"invocation_model\":\"new\"}");
    defer producer.deinit(a);
    try std.testing.expectEqualStrings("{\"generator\":{\"provider\":\"vertex\",\"model\":\"new\",\"api_url\":\"https://example.test\"},\"output_schema\":{\"model\":\"unchanged\"}}", producer.config_json);
    var receipt = ModelReceipt{};
    const input: [32]u8 = @splat(44);
    const state = receipt.encode(&input, producer.invocation_digest, "result");
    try std.testing.expectEqualSlices(u8, &input, ModelReceipt.inputDigest(state));
    try std.testing.expectEqualSlices(u8, &input, ModelReceipt.inputDigest(&input));
    try std.testing.expect(ModelReceipt.sameInput(state, &input));
    try std.testing.expect(ModelReceipt.sameInput(&input, &input));
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("new", &digest, .{});
    try std.testing.expectEqual(digest, ModelReceipt.invocationForOutput(state, "result").?);
    try std.testing.expect(ModelReceipt.invocationForOutput(state, "replacement") == null);
    try std.testing.expectEqualSlices(u8, state[68..], &ModelReceipt.attributedOutput(state, &digest).?);
    try std.testing.expect(ModelReceipt.attributedOutput(&input, &digest) == null);
    try std.testing.expect(ModelReceipt.attributedOutput(state, &input) == null);
    receipt.buf[32] = 'X';
    try std.testing.expect(ModelReceipt.attributedOutput(state, &digest) == null);
    const token: [32]u8 = @splat(8);
    const completed = receipt.encodeReplay(&input, digest, "result", token);
    try std.testing.expect(ModelReceipt.sameInput(completed, &input));
    try std.testing.expectEqual(digest, ModelReceipt.invocationForOutput(completed, "result").?);
    const Probe = struct {
        state: []const u8,
        output: []const u8 = "result",

        pub fn get(self: *@This(), _: []const u8) ![]const u8 {
            return self.state;
        }

        pub fn getManySorted(self: *@This(), _: []const []const u8, out: []?[]const u8) !void {
            out[0] = self.output;
            out[1] = self.state;
        }
    };
    var probe = Probe{ .state = completed };
    const kept = (try ModelReceipt.match(&probe, "asset", "state", &input)).?;
    try std.testing.expectEqual(digest, kept.invocation.?);
    probe.output = "newer output";
    try std.testing.expect(try ModelReceipt.match(&probe, "asset", "state", &input) == null);
    probe.state = &input;
    const legacy = (try ModelReceipt.match(&probe, "asset", "state", &input)).?;
    try std.testing.expect(legacy.invocation == null);
    const output = ModelReceipt.attributedOutput(completed, &digest).?;
    try std.testing.expectEqual(output, ModelReceipt.completedOutput(completed, &token).?);
    try std.testing.expect(ModelReceipt.completedOutput(completed, &input) == null);
    try std.testing.expect(ModelReceipt.attributedOutput(completed[0..100], &digest) == null);
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseInvocation(a, recipe, "{\"invocation_model\":\"new@fake\"}"));
}
