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
const httpx = @import("httpx");
pub const cloudflare = @import("antfly_cloudflare");

const Allocator = std.mem.Allocator;
pub const text_processing = @import("text.zig");
pub const pioneer = @import("pioneer.zig");

pub const ModelAttribution = struct {
    alias: []const u8,
    provider: []const u8,
    model: []const u8,
    revision: ?[]const u8 = null,
    revision_source: ?enum { configured, verified_installation, user_declared } = null,
    identity: ?[]const u8 = null,
};

pub const Provenance = struct {
    version: u8 = 1,
    producer: ModelAttribution,
    verifiers: []const ModelAttribution = &.{},
};

pub const Provider = enum {
    antfly,
    pioneer,
    cloudflare,
    /// Hosted generators: configs with these providers are rewritten to
    /// generated extraction (antfly_structured) before any extractor runs.
    openai,
    gemini,
    vertex,
    anthropic,
    bedrock,
    mock,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try jw.write(switch (self) {
            .antfly => "antfly",
            .pioneer => "pioneer",
            .cloudflare => "cloudflare",
            .openai => "openai",
            .gemini => "gemini",
            .vertex => "vertex",
            .anthropic => "anthropic",
            .bedrock => "bedrock",
            .mock => "mock",
        });
    }

    pub fn jsonParse(_: Allocator, source: anytype, _: std.json.ParseOptions) !@This() {
        const raw = switch (try source.next()) {
            .string => |value| value,
            else => return error.UnexpectedToken,
        };
        if (std.mem.eql(u8, raw, "antfly")) return .antfly;
        if (std.mem.eql(u8, raw, "pioneer")) return .pioneer;
        if (std.mem.eql(u8, raw, "cloudflare")) return .cloudflare;
        inline for (.{ "openai", "gemini", "vertex", "anthropic", "bedrock" }) |name| if (std.mem.eql(u8, raw, name)) return @field(@This(), name);
        if (std.mem.eql(u8, raw, "mock")) return .mock;
        return error.UnexpectedToken;
    }
};

pub const Config = struct {
    provider: Provider,
    model: []const u8 = "",
    url: []const u8 = "",
    api_key: ?[]const u8 = null,
    bearer_token: ?[]const u8 = null,
    account_id: ?[]const u8 = null,
    gateway_id: ?[]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
    /// Runtime-resolved Antfly transport capability. This is deliberately not
    /// parsed from user configuration: only a successful capability lease may
    /// enable the task-neutral binary attachment envelope.
    framed_attachments: bool = false,
    /// Canonical extraction schema protocol; omitted configurations retain v1.
    schema_version: u32 = 1,
    /// True only when the configuration JSON carried an explicit
    /// `schema_version` field. A boundary-architecture model (see
    /// GLINER25.md) auto-upgrades a plain, schema-version-less wire request
    /// to v2 on the provider side; a caller that never asked for a specific
    /// version has no basis to reject that upgraded response as a mismatch.
    /// Response-side validators should key strict schema_version equality
    /// off this flag, not off `schema_version` alone, since the latter
    /// cannot distinguish "the caller pinned v1" from "the caller never
    /// said" -- both read 1.
    schema_version_explicit: bool = false,
    schema_json: []const u8 = "",
    options_json: []const u8 = "",

    pub fn deinit(self: *Config, alloc: Allocator) void {
        if (self.model.len > 0) alloc.free(@constCast(self.model));
        if (self.url.len > 0) alloc.free(@constCast(self.url));
        if (self.account_id) |v| alloc.free(@constCast(v));
        if (self.gateway_id) |v| alloc.free(@constCast(v));
        if (self.api_key) |api_key| alloc.free(@constCast(api_key));
        if (self.bearer_token) |bearer_token| alloc.free(@constCast(bearer_token));
        if (self.capability_token) |capability_token| alloc.free(@constCast(capability_token));
        if (self.capability_revision) |revision| alloc.free(@constCast(revision));
        if (self.schema_json.len > 0) alloc.free(@constCast(self.schema_json));
        if (self.options_json.len > 0) alloc.free(@constCast(self.options_json));
        self.* = undefined;
    }

    pub fn validate(self: Config) !void {
        if (self.provider == .cloudflare) {
            var buffer: [1024]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&buffer);
            _ = try cloudflare.endpoint(fixed.allocator(), self.account_id orelse return error.InvalidExtractionConfig, self.model);
            if (!std.mem.eql(u8, self.model, "@cf/cloudflare/clairic")) return error.InvalidExtractionConfig;
        } else if (self.account_id != null or self.gateway_id != null) return error.InvalidExtractionConfig;
        _ = try validateSchemaVersion(self.schema_version);
        if (self.provider != .mock and self.model.len == 0) return error.InvalidExtractionConfig;
    }

    pub fn resolvedUrl(self: Config) ?[]const u8 {
        if (self.url.len == 0) return null;
        return self.url;
    }
};

pub const Input = struct {
    id: ?[]const u8 = null,
    content_json: []const u8,
    tokens_json: ?[]const u8 = null,
    metadata_json: ?[]const u8 = null,
    /// V2 whole replacements. Null inherits; "{}" is an explicit replacement.
    schema_json: ?[]const u8 = null,
    options_json: ?[]const u8 = null,
};

pub const Request = struct {
    inputs: []const Input,
    /// Null inherits the provider config; direct Node callers inherit v1.
    schema_version: ?u32 = null,
    schema_json: []const u8 = "",
    options_json: []const u8 = "",
    /// Borrowed binary media associated with one logical input. Embedded
    /// providers preserve these bytes across the native boundary; HTTP
    /// providers encode them only while constructing the final wire request.
    attachments: []const Attachment = &.{},
    /// Route-owned hard response ceiling for bounded orchestration.
    max_response_bytes: ?usize = null,
};

pub const Attachment = struct {
    input_index: usize,
    bytes: []const u8,
    mime_type: []const u8,
};

pub const Response = struct {
    allocator: Allocator,
    json: []u8,

    pub fn deinit(self: *Response) void {
        self.allocator.free(self.json);
        self.* = undefined;
    }
};

pub const Extractor = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        extract: *const fn (ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn extract(self: Extractor, alloc: Allocator, req: Request) !Response {
        return try self.vtable.extract(self.ptr, alloc, req);
    }

    pub fn deinit(self: Extractor) void {
        self.vtable.deinit(self.ptr);
    }
};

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
            entry.value_ptr.deinit(self.allocator);
        }
        self.configs.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn registerConfig(self: *Registry, name: []const u8, cfg: Config) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const owned = try cloneConfig(self.allocator, cfg);
        errdefer {
            var tmp = owned;
            tmp.deinit(self.allocator);
        }
        const gop = try self.configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            return error.DuplicateExtractionProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn getConfig(self: *const Registry, name: ?[]const u8) !Config {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultExtractionProvider;
        return self.configs.get(resolved) orelse return error.UnknownExtractionProvider;
    }
};

pub const Runtime = struct {
    allocator: Allocator,
    extractors: std.StringArrayHashMapUnmanaged(Extractor) = .{},
    default_provider: ?[]const u8 = null,

    pub fn init(alloc: Allocator) Runtime {
        return .{ .allocator = alloc };
    }

    pub fn deinit(self: *Runtime) void {
        var it = self.extractors.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
        }
        self.extractors.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn loadFromRegistry(self: *Runtime, http: *httpx.Client, registry: *const Registry) !void {
        var it = registry.configs.iterator();
        while (it.next()) |entry| {
            const extractor = try initExtractor(self.allocator, http, entry.value_ptr.*);
            errdefer extractor.deinit();
            try self.registerOwnedExtractor(entry.key_ptr.*, extractor);
        }
        if (registry.default_provider) |name| {
            const idx = self.extractors.getIndex(name) orelse return error.UnknownExtractionProvider;
            self.default_provider = self.extractors.keys()[idx];
        }
    }

    pub fn registerOwnedExtractor(self: *Runtime, name: []const u8, extractor: Extractor) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const gop = try self.extractors.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            extractor.deinit();
            return error.DuplicateExtractionProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = extractor;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn get(self: *const Runtime, name: ?[]const u8) !Extractor {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultExtractionProvider;
        return self.extractors.get(resolved) orelse return error.UnknownExtractionProvider;
    }
};

pub fn parseConfigFromSlice(alloc: Allocator, raw: []const u8) !Config {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    return parseConfigFromValue(alloc, parsed.value);
}

pub fn parseConfigFromValue(alloc: Allocator, value: std.json.Value) !Config {
    if (value != .object) return error.InvalidExtractionConfig;

    const provider_raw = stringField(value, "provider") orelse return error.InvalidExtractionConfig;
    const provider = try parseProvider(provider_raw);
    const schema_version_field = value.object.get("schema_version");
    const schema_version: u32 = if (schema_version_field) |version| blk: {
        if (version != .integer or (version.integer != 1 and version.integer != 2)) return error.UnsupportedExtractionSchemaVersion;
        break :blk @intCast(version.integer);
    } else 1;
    const schema_version_explicit = schema_version_field != null;
    const model = if (stringField(value, "model")) |field| try alloc.dupe(u8, field) else "";
    errdefer if (model.len > 0) alloc.free(model);

    const url_raw = stringField(value, "url") orelse stringField(value, "api_url");
    const url = if (url_raw) |field| try alloc.dupe(u8, field) else "";
    errdefer if (url.len > 0) alloc.free(url);

    const api_key = if (stringField(value, "api_key")) |field| try alloc.dupe(u8, field) else null;
    errdefer if (api_key) |field| alloc.free(field);

    const account_id = if (stringField(value, "account_id")) |v| try alloc.dupe(u8, v) else null;
    errdefer if (account_id) |v| alloc.free(v);
    const gateway_id = if (stringField(value, "gateway_id")) |v| try alloc.dupe(u8, v) else null;
    errdefer if (gateway_id) |v| alloc.free(v);
    const bearer_token = if (stringField(value, "bearer_token")) |field| try alloc.dupe(u8, field) else null;
    errdefer if (bearer_token) |field| alloc.free(field);

    const schema_json = if (value.object.get("schema")) |schema|
        try std.json.Stringify.valueAlloc(alloc, schema, .{})
    else
        try alloc.dupe(u8, "{}");
    errdefer alloc.free(schema_json);

    const options_json = if (value.object.get("options")) |options|
        try std.json.Stringify.valueAlloc(alloc, options, .{})
    else
        try alloc.dupe(u8, "{}");
    errdefer alloc.free(options_json);

    var cfg = Config{
        .provider = provider,
        .model = model,
        .url = url,
        .api_key = api_key,
        .bearer_token = bearer_token,
        .account_id = account_id,
        .gateway_id = gateway_id,
        .capability_token = null,
        .capability_revision = null,
        .framed_attachments = false,
        .schema_version = schema_version,
        .schema_version_explicit = schema_version_explicit,
        .schema_json = schema_json,
        .options_json = options_json,
    };
    try cfg.validate();
    return cfg;
}

pub fn cloneConfig(alloc: Allocator, cfg: Config) !Config {
    var owned = Config{
        .provider = cfg.provider,
        .schema_version = cfg.schema_version,
        .schema_version_explicit = cfg.schema_version_explicit,
        .framed_attachments = cfg.framed_attachments,
    };
    errdefer owned.deinit(alloc);
    if (cfg.model.len > 0) owned.model = try alloc.dupe(u8, cfg.model);
    if (cfg.url.len > 0) owned.url = try alloc.dupe(u8, cfg.url);
    if (cfg.account_id) |value| owned.account_id = try alloc.dupe(u8, value);
    if (cfg.gateway_id) |value| owned.gateway_id = try alloc.dupe(u8, value);
    if (cfg.api_key) |value| owned.api_key = try alloc.dupe(u8, value);
    if (cfg.bearer_token) |value| owned.bearer_token = try alloc.dupe(u8, value);
    if (cfg.capability_token) |value| owned.capability_token = try alloc.dupe(u8, value);
    if (cfg.capability_revision) |value| owned.capability_revision = try alloc.dupe(u8, value);
    if (cfg.schema_json.len > 0) owned.schema_json = try alloc.dupe(u8, cfg.schema_json);
    if (cfg.options_json.len > 0) owned.options_json = try alloc.dupe(u8, cfg.options_json);
    return owned;
}

pub const RemoteOptions = struct {
    source_table: []const u8 = "",
    timeout_ms: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,
};

fn validateSchemaVersion(version: u32) !u32 {
    return if (version == 1 or version == 2) version else error.UnsupportedExtractionSchemaVersion;
}

/// A logical extraction owns one deadline, including preflight and every
/// serial upstream call. Use the transport's clock and inherited defaults.
const ExtractionControl = struct {
    io: std.Io,
    deadline_ns: ?i96,
    cancellation: ?httpx.CancellationToken,

    fn init(client: *httpx.Client, options: RemoteOptions) ExtractionControl {
        const timeout = options.timeout_ms orelse client.config.timeouts.request_ms;
        return .{
            .io = client.io,
            .deadline_ns = if (timeout == 0) null else std.Io.Clock.awake.now(client.io).nanoseconds +| @as(i96, timeout) * std.time.ns_per_ms,
            .cancellation = options.cancellation orelse client.config.request_cancellation,
        };
    }
    fn remainingAt(self: ExtractionControl, now_ns: i96) !?u64 {
        if (self.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        const deadline = self.deadline_ns orelse return 0;
        if (now_ns >= deadline) return error.Timeout;
        return @intCast(@divFloor(deadline - now_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms));
    }
    fn remaining(self: ExtractionControl) !?u64 {
        return self.remainingAt(std.Io.Clock.awake.now(self.io).nanoseconds);
    }
};

pub fn initExtractor(alloc: Allocator, http: *httpx.Client, cfg: Config) !Extractor {
    return initExtractorWithOptions(alloc, http, cfg, .{});
}

fn initExtractorWithOptions(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Extractor {
    return switch (cfg.provider) {
        .antfly => try HttpExtractorState.init(alloc, http, cfg, options),
        .pioneer => try PioneerExtractor.init(alloc, http, cfg, options),
        .cloudflare => try CloudflareExtractor.init(alloc, http, cfg, options),
        // Hosted generator providers run as generated extraction.
        .openai, .gemini, .vertex, .anthropic, .bedrock, .mock => error.UnsupportedExtractionProvider,
    };
}

pub fn extractWithConfig(alloc: Allocator, http: *httpx.Client, cfg: Config, req: Request) !Response {
    const extractor = try initExtractor(alloc, http, cfg);
    defer extractor.deinit();
    return try extractor.extract(alloc, req);
}

pub fn extractWithConfigAndOptions(
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    req: Request,
    options: RemoteOptions,
) !Response {
    const extractor = try initExtractorWithOptions(alloc, http, cfg, options);
    defer extractor.deinit();
    return try extractor.extract(alloc, req);
}

pub const ResponseExpectation = struct {
    model: ?[]const u8 = null,
    item_count: usize,
    /// V1 may omit its version; a v2 request must receive an explicit v2.
    schema_version: ?u32 = null,
    max_response_bytes: ?usize = null,
};

/// Own the raw canonical envelope so callers can validate typed fields without
/// losing extensions through a DTO roundtrip. Numeric lexemes remain exact.
/// Depth is checked before parsing or recursive serialization can allocate.
pub fn parseResponse(alloc: Allocator, payload: []const u8, expected: ResponseExpectation) !std.json.Parsed(std.json.Value) {
    if (expected.max_response_bytes) |limit| if (payload.len > limit) return error.InvalidExtractionResponse;
    try validateResponseDepth(payload);
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, payload, .{
        .allocate = .alloc_always,
        .parse_numbers = false,
        .duplicate_field_behavior = .@"error",
    }) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidExtractionResponse,
    };
    errdefer parsed.deinit();
    if (parsed.value != .object) return error.InvalidExtractionResponse;
    const fields = parsed.value.object;
    const object = fields.get("object") orelse return error.InvalidExtractionResponse;
    const model = fields.get("model") orelse return error.InvalidExtractionResponse;
    const data = fields.get("data") orelse return error.InvalidExtractionResponse;
    if (object != .string or !std.mem.eql(u8, object.string, "extraction") or model != .string or data != .array or data.array.items.len != expected.item_count)
        return error.InvalidExtractionResponse;
    if (expected.model) |name| if (!std.mem.eql(u8, model.string, name)) return error.InvalidExtractionResponse;
    const version: u32 = if (fields.get("schema_version")) |value| blk: {
        const number = switch (value) {
            .integer => |integer| std.math.cast(u32, integer) orelse return error.InvalidExtractionResponse,
            .number_string => |lexeme| std.fmt.parseUnsigned(u32, lexeme, 10) catch return error.InvalidExtractionResponse,
            else => return error.InvalidExtractionResponse,
        };
        if (number != 1 and number != 2) return error.InvalidExtractionResponse;
        break :blk number;
    } else 1;
    if (expected.schema_version) |requested| if (version != requested) return error.InvalidExtractionResponse;
    for (data.array.items) |item| {
        if (item != .object) return error.InvalidExtractionResponse;
        if (item.object.get("id")) |id| if (id != .null and id != .string) return error.InvalidExtractionResponse;
    }
    return parsed;
}

fn validateResponseDepth(payload: []const u8) !void {
    var stack: [64]u8 = undefined;
    var depth: usize = 0;
    var quoted = false;
    var escaped = false;
    for (payload) |byte| {
        if (quoted) {
            if (escaped) escaped = false else if (byte == '\\') escaped = true else if (byte == '"') quoted = false;
        } else switch (byte) {
            '"' => quoted = true,
            '[', '{' => {
                if (depth == stack.len) return error.InvalidExtractionResponse;
                stack[depth] = byte;
                depth += 1;
            },
            ']', '}' => {
                if (depth == 0) return error.InvalidExtractionResponse;
                depth -= 1;
                if (stack[depth] != (if (byte == ']') @as(u8, '[') else '{')) return error.InvalidExtractionResponse;
            },
            else => {},
        }
    }
    if (quoted or depth != 0) return error.InvalidExtractionResponse;
}

pub fn firstResultJsonAlloc(alloc: Allocator, response_json: []const u8) ![]u8 {
    var parsed = try parseResponse(alloc, response_json, .{ .item_count = 1 });
    defer parsed.deinit();
    return try std.json.Stringify.valueAlloc(alloc, parsed.value.object.get("data").?.array.items[0], .{});
}

const CloudflareExtractor = struct {
    allocator: Allocator,
    http: *httpx.Client,
    config: Config,
    options: RemoteOptions,

    fn init(a: Allocator, http: *httpx.Client, config: Config, options: RemoteOptions) !Extractor {
        try config.validate();
        const self = try a.create(CloudflareExtractor);
        errdefer a.destroy(self);
        self.* = .{ .allocator = a, .http = http, .config = try cloneConfig(a, config), .options = options };
        return .{ .ptr = self, .vtable = &.{ .extract = extract, .deinit = deinit } };
    }
    fn deinit(raw: *anyopaque) void {
        const self: *CloudflareExtractor = @ptrCast(@alignCast(raw));
        const a = self.allocator;
        self.config.deinit(a);
        a.destroy(self);
    }
    fn extract(raw: *anyopaque, backing: Allocator, req: Request) !Response {
        const self: *CloudflareExtractor = @ptrCast(@alignCast(raw));
        const control = ExtractionControl.init(self.http, self.options);
        _ = try control.remaining();
        const version = try validateSchemaVersion(req.schema_version orelse self.config.schema_version);
        var arena = std.heap.ArenaAllocator.init(backing);
        defer arena.deinit();
        const a = arena.allocator();
        const cfg = self.config;
        if (req.inputs.len == 0 or req.inputs.len > 128 or req.attachments.len > 512) return error.UnsupportedCloudflareSchema;
        const schema_json = if (req.schema_json.len > 0) req.schema_json else cfg.schema_json;
        const schema = try std.json.parseFromSliceLeaky(std.json.Value, a, schema_json, .{ .duplicate_field_behavior = .@"error" });
        const plan = try cloudflare.extractionSchema(a, schema);
        const states = try a.alloc(cloudflare.Evidence, req.inputs.len);
        const Inspect = struct {
            fn image(bytes: []const u8) !void {
                const info = try @import("antfly_image").inspectEncoded(bytes);
                if (try info.pixels() > 16_000_000) return error.CloudflareInputLimitExceeded;
            }
        };
        for (req.attachments) |attachment| if (attachment.input_index >= req.inputs.len) return error.InvalidExtractionAttachment;
        // Atomic preflight: unsupported schema/input/options in the last row
        // must fail before the first upstream invocation.
        for (req.inputs, states, 0..) |input, *state, i| {
            _ = try control.remaining();
            if (input.schema_json != null or input.options_json != null or input.tokens_json != null) return error.UnsupportedCloudflareSchema;
            const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, input.content_json, .{});
            state.* = try cloudflare.evidence(a, parsed, req.attachments, i, Inspect.image);
            _ = try cloudflare.evidenceRequest(a, cfg.model, state.*, plan.fields);
        }
        const options_json = if (req.options_json.len > 0) req.options_json else if (cfg.options_json.len > 0) cfg.options_json else "{}";
        const options = try std.json.parseFromSliceLeaky(std.json.Value, a, options_json, .{});
        if (options != .object or options.object.count() != 0) return error.UnsupportedCloudflareSchema;
        var rows: std.array_list.Managed(std.json.Value) = .init(a);
        var input_tokens: i64 = 0;
        var output_tokens: i64 = 0;
        for (req.inputs, states) |input, state| {
            const result = try cloudflare.invoke(self.http, a, cloudflare.Config{
                .account_id = cfg.account_id.?,
                .model = cfg.model,
                .api_key = cfg.bearer_token orelse cfg.api_key orelse return error.CloudflareCredentialMissing,
                .gateway_id = cfg.gateway_id,
                .url = cfg.resolvedUrl(),
            }, try cloudflare.evidenceRequest(a, cfg.model, state, plan.fields), .{
                .timeout_ms = try control.remaining(),
                .cancellation = control.cancellation,
                .max_response_bytes = req.max_response_bytes orelse 16 * 1024 * 1024,
            });
            _ = try control.remaining();
            var row = try cloudflare.extractionResult(a, plan, result, state.state);
            if (input.id) |id| try cloudflare.put(a, &row, "id", cloudflare.string(id));
            try rows.append(row);
            const usage = try cloudflare.nativeUsage(result);
            input_tokens = std.math.add(i64, input_tokens, std.math.cast(i64, usage.input_tokens) orelse return error.InvalidCloudflareResponse) catch return error.InvalidCloudflareResponse;
            output_tokens = std.math.add(i64, output_tokens, std.math.cast(i64, usage.output_tokens) orelse return error.InvalidCloudflareResponse) catch return error.InvalidCloudflareResponse;
        }
        const json = try std.json.Stringify.valueAlloc(backing, .{
            .object = "extraction",
            .model = cfg.model,
            .model_attribution = ModelAttribution{ .alias = cfg.model, .provider = @tagName(cfg.provider), .model = cfg.model },
            .schema_version = version,
            .data = rows.items,
            .usage = .{ .input_tokens = input_tokens, .output_tokens = output_tokens },
        }, .{ .emit_null_optional_fields = false });
        errdefer backing.free(json);
        _ = try control.remaining();
        if (json.len > (req.max_response_bytes orelse 16 * 1024 * 1024)) return error.ResponseTooLarge;
        return .{ .allocator = backing, .json = json };
    }
};

/// Fastino's hosted GLiNER API. One chat completion per input carries the
/// selected model and the unified GLiNER schema; see pioneer.zig.
const PioneerExtractor = struct {
    allocator: Allocator,
    http: *httpx.Client,
    config: Config,
    options: RemoteOptions,

    fn init(a: Allocator, http: *httpx.Client, config: Config, options: RemoteOptions) !Extractor {
        try config.validate();
        const self = try a.create(PioneerExtractor);
        errdefer a.destroy(self);
        self.* = .{ .allocator = a, .http = http, .config = try cloneConfig(a, config), .options = options };
        return .{ .ptr = self, .vtable = &.{ .extract = extract, .deinit = deinit } };
    }
    fn deinit(raw: *anyopaque) void {
        const self: *PioneerExtractor = @ptrCast(@alignCast(raw));
        const a = self.allocator;
        self.config.deinit(a);
        a.destroy(self);
    }
    fn extract(raw: *anyopaque, backing: Allocator, req: Request) !Response {
        const self: *PioneerExtractor = @ptrCast(@alignCast(raw));
        const control = ExtractionControl.init(self.http, self.options);
        _ = try control.remaining();
        const cfg = self.config;
        if (try validateSchemaVersion(req.schema_version orelse cfg.schema_version) != 1) return error.UnsupportedPioneerSchema;
        if (req.inputs.len == 0 or req.inputs.len > 128) return error.UnsupportedPioneerInput;
        if (req.attachments.len != 0) return error.UnsupportedPioneerInput;
        var arena = std.heap.ArenaAllocator.init(backing);
        defer arena.deinit();
        const a = arena.allocator();
        const schema_json = if (req.schema_json.len > 0) req.schema_json else cfg.schema_json;
        if (schema_json.len == 0) return error.UnsupportedPioneerSchema;
        const schema = try std.json.parseFromSliceLeaky(std.json.Value, a, schema_json, .{ .duplicate_field_behavior = .@"error" });
        const options_json = if (req.options_json.len > 0) req.options_json else cfg.options_json;
        const options: ?std.json.Value = if (options_json.len > 0)
            try std.json.parseFromSliceLeaky(std.json.Value, a, options_json, .{ .duplicate_field_behavior = .@"error" })
        else
            null;
        const plan = try pioneer.compile(a, schema, options);
        // Atomic preflight: an unsupported input fails before the first call.
        const sources = try a.alloc([]const u8, req.inputs.len);
        for (req.inputs, sources) |input, *source| {
            if (input.schema_json != null or input.options_json != null or input.tokens_json != null) return error.UnsupportedPioneerSchema;
            source.* = try pioneer.contentText(a, try std.json.parseFromSliceLeaky(std.json.Value, a, input.content_json, .{}));
        }
        const key = cfg.bearer_token orelse cfg.api_key orelse return error.PioneerCredentialMissing;
        const authorization = try std.fmt.allocPrint(a, "Bearer {s}", .{key});
        const base = std.mem.trimEnd(u8, cfg.resolvedUrl() orelse pioneer.default_url, "/");
        const url = try std.fmt.allocPrint(a, "{s}{s}", .{ base, pioneer.completions_path });
        const max_response_bytes = req.max_response_bytes orelse 16 * 1024 * 1024;

        var rows = std.json.Array.init(a);
        var usage = pioneer.Usage{};
        for (req.inputs, sources) |input, source| {
            var response = try self.http.post(url, .{
                .json = try pioneer.requestBody(a, cfg.model, plan, source),
                .headers = &.{.{ "Authorization", authorization }},
                .max_retries = 0,
                .cookies_enabled = false,
                .follow_redirects = false,
                .max_response_size = max_response_bytes,
                .timeout_ms = try control.remaining(),
                .cancellation = control.cancellation,
            });
            defer response.deinit();
            if (!response.ok()) {
                logHttpFailure(a, cfg, response);
                return extractionHttpStatusError(response.status.code, false);
            }
            const decoded = try pioneer.decode(a, response.body orelse return error.EmptyExtractionResponse, plan, source, input.id);
            try rows.append(decoded.row);
            usage.input_tokens = std.math.add(i64, usage.input_tokens, decoded.usage.input_tokens) catch return error.InvalidExtractionResponse;
            usage.output_tokens = std.math.add(i64, usage.output_tokens, decoded.usage.output_tokens) catch return error.InvalidExtractionResponse;
            _ = try control.remaining();
        }
        const json = try std.json.Stringify.valueAlloc(backing, .{
            .object = "extraction",
            .model = cfg.model,
            .model_attribution = ModelAttribution{ .alias = cfg.model, .provider = @tagName(cfg.provider), .model = cfg.model },
            .schema_version = @as(u32, 1),
            .data = rows.items,
            .usage = .{ .input_tokens = usage.input_tokens, .output_tokens = usage.output_tokens },
        }, .{ .emit_null_optional_fields = false });
        errdefer backing.free(json);
        if (json.len > max_response_bytes) return error.ResponseTooLarge;
        return .{ .allocator = backing, .json = json };
    }
};

const HttpExtractorState = struct {
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    source_table: ?[]u8 = null,
    timeout_ms: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Extractor {
        const state = try alloc.create(HttpExtractorState);
        errdefer alloc.destroy(state);
        // Source routing is an Antfly-internal protocol. Never forward it to
        // third-party extractor endpoints that happen to share this adapter.
        const source_table = if (cfg.provider == .antfly and options.source_table.len > 0)
            try alloc.dupe(u8, options.source_table)
        else
            null;
        errdefer if (source_table) |value| alloc.free(value);
        state.* = .{
            .alloc = alloc,
            .http = http,
            .cfg = try cloneConfig(alloc, cfg),
            .source_table = source_table,
            .timeout_ms = options.timeout_ms,
            .cancellation = options.cancellation,
        };
        return .{ .ptr = state, .vtable = &.{ .extract = extract, .deinit = deinit } };
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *HttpExtractorState = @ptrCast(@alignCast(ptr));
        self.cfg.deinit(self.alloc);
        if (self.source_table) |source_table| self.alloc.free(source_table);
        self.alloc.destroy(self);
    }

    pub fn extract(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response {
        const self: *HttpExtractorState = @ptrCast(@alignCast(ptr));
        const metadata = try requestJsonAlloc(alloc, self.cfg, req);
        defer alloc.free(metadata);
        const use_framed_transport = self.cfg.provider == .antfly and
            self.cfg.framed_attachments and req.attachments.len > 0;
        var framed_body: ?httpx.attachment_envelope.EncodedSegments = null;
        defer if (framed_body) |*body| body.deinit();
        if (use_framed_transport) {
            const attachments = try alloc.alloc(httpx.attachment_envelope.Attachment, req.attachments.len);
            defer alloc.free(attachments);
            var attachment_index: usize = 0;
            for (req.inputs, 0..) |_, input_index| {
                for (req.attachments) |attachment| {
                    if (attachment.input_index != input_index) continue;
                    attachments[attachment_index] = .{
                        .mime_type = attachment.mime_type,
                        .data = attachment.bytes,
                    };
                    attachment_index += 1;
                }
            }
            std.debug.assert(attachment_index == attachments.len);
            framed_body = try httpx.attachment_envelope.encodeSegmentsAlloc(alloc, metadata, attachments);
        }

        const base_raw = self.cfg.resolvedUrl() orelse switch (self.cfg.provider) {
            .antfly => "http://127.0.0.1:8080",
            else => return error.InvalidExtractionConfig,
        };
        const path = "/extract";
        // A configured antfly extractor `url`/`api_url` is commonly a bare
        // `scheme://host:port` (the same value a caller reuses for the
        // embedder and chunker on the same inference service), which must
        // resolve under the joined public API's `/ai/v1` prefix rather than
        // the process root. Other providers' URLs are used exactly as given.
        const base = if (self.cfg.provider == .antfly)
            try normalizedAntflyExtractionBaseAlloc(alloc, base_raw)
        else
            try alloc.dupe(u8, base_raw);
        defer alloc.free(base);
        const url = try std.fmt.allocPrint(alloc, "{s}{s}", .{ base, path });
        defer alloc.free(url);

        var headers = std.ArrayList([2][]const u8).empty;
        defer headers.deinit(alloc);
        var auth_header: ?[]u8 = null;
        defer if (auth_header) |value| alloc.free(value);
        if (self.cfg.bearer_token orelse self.cfg.api_key) |token| {
            auth_header = try std.fmt.allocPrint(alloc, "Bearer {s}", .{token});
            try headers.append(alloc, .{ "Authorization", auth_header.? });
        }
        if (self.source_table) |source_table|
            try headers.append(alloc, .{ "X-Antfly-Source-Table", source_table });
        if (self.cfg.capability_token) |token|
            try headers.append(alloc, .{ "X-Antfly-Capability-Token", token });
        if (self.cfg.capability_revision) |revision|
            try headers.append(alloc, .{ "X-Antfly-Capability-Revision", revision });

        if (use_framed_transport)
            try headers.append(alloc, .{ "Content-Type", httpx.attachment_envelope.content_type });
        var resp = try self.http.post(url, .{
            .json = if (use_framed_transport) null else metadata,
            .borrowed_body_segments = if (framed_body) |body| body.segments else null,
            .headers = headers.items,
            .timeout_ms = self.timeout_ms,
            .max_response_size = req.max_response_bytes,
            .cancellation = self.cancellation,
        });
        defer resp.deinit();
        if (!resp.ok()) {
            logHttpFailure(alloc, self.cfg, resp);
            return extractionHttpStatusError(resp.status.code, responseCapabilityStale(resp));
        }
        const payload = resp.body orelse return error.EmptyExtractionResponse;
        // Only pin the response to a specific schema_version when the
        // caller actually asked for one -- either this request explicitly
        // (`req.schema_version`) or the provider config explicitly
        // (`cfg.schema_version_explicit`). A boundary-architecture model
        // (fastino/gliner2.5-base-v1) auto-upgrades a plain,
        // schema-version-less wire request to v2 on the provider side (see
        // zig/pkg/inference's extractWithAdmission); a caller that left
        // schema_version unset everywhere -- as
        // examples/antfly-docs-knowledge-base/index_config.go's knowledgeGraphIndexJSON and
        // GRAPH.md's shorthand extractor config both do -- has no basis to
        // reject that upgrade as a mismatch. Before this, `req.schema_version
        // orelse self.cfg.schema_version` always produced a concrete value
        // (`Config.schema_version` defaults to 1, never null), so every such
        // response failed this exact check with InvalidExtractionResponse --
        // surfacing to Lite's enrichment runtime as "InvalidExtractorResponse"
        // and silently producing zero relations/entities per call.
        const expected_schema_version = req.schema_version orelse
            (if (self.cfg.schema_version_explicit) self.cfg.schema_version else null);
        const canonical = try canonicalResponseJsonAlloc(alloc, payload, .{
            .model = self.cfg.model,
            .item_count = req.inputs.len,
            .schema_version = expected_schema_version,
            .max_response_bytes = req.max_response_bytes,
        }, req.inputs);
        return .{ .allocator = alloc, .json = canonical };
    }
};

/// Keep HTTP rejection identities actionable in durable enrichment failures.
/// Only temporary HTTP failures retry; a stale capability lease has its own
/// refresh/retry protocol and must not become a permanent source failure.
fn extractionHttpStatusError(status: u16, capability_stale: bool) anyerror {
    if (status == 409 and capability_stale) return error.InferenceCapabilitiesStale;
    return switch (status) {
        400, 422 => error.ExtractionInvalidRequest,
        401 => error.ExtractionUnauthorized,
        403 => error.ExtractionForbidden,
        404 => error.ExtractionNotFound,
        413 => error.ExtractionRequestTooLarge,
        429 => error.ExtractionRateLimited,
        408, 409, 425, 500...599 => error.ExtractionTransientFailure,
        else => error.ExtractionRequestRejected,
    };
}

const HttpFailureDetails = struct {
    code: []const u8 = "",
    message: []const u8 = "",
    hint: []const u8 = "",

    fn fromJson(value: std.json.Value) HttpFailureDetails {
        if (value != .object) return .{};
        const fields = if (value.object.get("error")) |err|
            if (err == .object) err else value
        else
            value;
        return .{
            .code = boundedDiagnostic(stringField(fields, "code") orelse stringField(fields, "error") orelse ""),
            .message = boundedDiagnostic(stringField(fields, "message") orelse stringField(fields, "detail") orelse ""),
            .hint = boundedDiagnostic(stringField(fields, "hint") orelse ""),
        };
    }
};

fn boundedDiagnostic(value: []const u8) []const u8 {
    return value[0..@min(value.len, 512)];
}

fn logHttpFailure(alloc: Allocator, cfg: Config, response: httpx.Response) void {
    var details: HttpFailureDetails = .{};
    var parsed: ?std.json.Parsed(std.json.Value) = null;
    defer if (parsed) |*value| value.deinit();
    // Never dump an arbitrary response body: it can contain input documents,
    // credentials, HTML, or excessive provider output. Keep only known error
    // envelope fields, with bounded parsing and JSON-escaped log values.
    if (response.body) |body| {
        if (body.len <= 16 * 1024) {
            parsed = std.json.parseFromSlice(std.json.Value, alloc, body, .{}) catch null;
            if (parsed) |value| details = HttpFailureDetails.fromJson(value.value);
        }
    }
    std.log.warn("extraction HTTP failure provider={s} model={f} status={d} code={f} message={f} hint={f}", .{
        @tagName(cfg.provider),          std.json.fmt(boundedDiagnostic(cfg.model), .{}), response.status.code,
        std.json.fmt(details.code, .{}), std.json.fmt(details.message, .{}),              std.json.fmt(details.hint, .{}),
    });
}

test "extracting distinguishes permanent HTTP rejections from temporary failures" {
    const cases = .{
        .{ @as(u16, 400), error.ExtractionInvalidRequest },
        .{ @as(u16, 401), error.ExtractionUnauthorized },
        .{ @as(u16, 403), error.ExtractionForbidden },
        .{ @as(u16, 404), error.ExtractionNotFound },
        .{ @as(u16, 413), error.ExtractionRequestTooLarge },
        .{ @as(u16, 422), error.ExtractionInvalidRequest },
        .{ @as(u16, 408), error.ExtractionTransientFailure },
        .{ @as(u16, 409), error.ExtractionTransientFailure },
        .{ @as(u16, 425), error.ExtractionTransientFailure },
        .{ @as(u16, 429), error.ExtractionRateLimited },
        .{ @as(u16, 500), error.ExtractionTransientFailure },
        .{ @as(u16, 503), error.ExtractionTransientFailure },
        .{ @as(u16, 405), error.ExtractionRequestRejected },
    };
    inline for (cases) |case| try std.testing.expectEqual(case[1], extractionHttpStatusError(case[0], false));
    try std.testing.expectEqual(error.InferenceCapabilitiesStale, extractionHttpStatusError(409, true));
    try std.testing.expectEqual(error.ExtractionNotFound, extractionHttpStatusError(404, true));
}

test "extracting retains bounded error details from provider envelopes" {
    const alloc = std.testing.allocator;
    var antfly = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"error":"MODEL_NOT_FOUND","message":"model not found","hint":"pull the registered model"}
    , .{});
    defer antfly.deinit();
    const details = HttpFailureDetails.fromJson(antfly.value);
    try std.testing.expectEqualStrings("MODEL_NOT_FOUND", details.code);
    try std.testing.expectEqualStrings("model not found", details.message);
    try std.testing.expectEqualStrings("pull the registered model", details.hint);
    var nested = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"error":{"code":"invalid_api_key","message":"invalid credentials"},"inputs":"do not log this"}
    , .{});
    defer nested.deinit();
    try std.testing.expectEqualStrings("invalid_api_key", HttpFailureDetails.fromJson(nested.value).code);
    try std.testing.expectEqualStrings("invalid credentials", HttpFailureDetails.fromJson(nested.value).message);
    try std.testing.expectEqualStrings("", HttpFailureDetails.fromJson(.null).message);
    var large: [1024]u8 = undefined;
    @memset(&large, 'a');
    try std.testing.expectEqual(@as(usize, 512), boundedDiagnostic(&large).len);
}

fn responseCapabilityStale(response: httpx.Response) bool {
    if (response.status.code != 409) return false;
    const value = response.headers.get("X-Antfly-Capability-Stale") orelse return false;
    return std.ascii.eqlIgnoreCase(std.mem.trim(u8, value, " \t"), "true");
}

pub fn requestJsonAlloc(alloc: Allocator, cfg: Config, req: Request) ![]u8 {
    return requestJsonAllocCapacity(alloc, cfg, req, null);
}

/// The v2 direct bridge has text JSON and no borrowed media. Count its exact
/// escaped envelope size before allocating, then reserve precisely once.
/// Legacy HTTP attachment serialization retains its existing entrypoint.
pub fn requestJsonAllocBounded(alloc: Allocator, cfg: Config, req: Request, max_bytes: usize) ![]u8 {
    if (req.attachments.len != 0) return error.UnsupportedExtractionInput;
    var count = RequestByteCount{ .limit = max_bytes };
    try count.add("{\"model\":".len);
    try count.quoted(cfg.model);
    if ((req.schema_version orelse cfg.schema_version) == 2) try count.add(",\"schema_version\":2".len);
    try count.add(",\"inputs\":[".len);
    for (req.inputs, 0..) |input, i| {
        if (i > 0) try count.add(1);
        try count.add(1);
        if (input.id) |id| {
            try count.add("\"id\":".len);
            try count.quoted(id);
            try count.add(1);
        }
        try count.add("\"content\":".len);
        try count.add(input.content_json.len);
        inline for (.{ .{ "tokens", "tokens_json" }, .{ "metadata", "metadata_json" }, .{ "schema", "schema_json" }, .{ "options", "options_json" } }) |field| {
            if (@field(input, field[1])) |raw| {
                try count.add((",\"" ++ field[0] ++ "\":").len);
                try count.add(raw.len);
            }
        }
        try count.add(1);
    }
    const schema_json = if (req.schema_json.len > 0) req.schema_json else cfg.schema_json;
    const options_json = if (req.options_json.len > 0) req.options_json else cfg.options_json;
    try count.add("],\"schema\":".len);
    try count.add(if (schema_json.len > 0) schema_json.len else 2);
    if (options_json.len > 0 and !std.mem.eql(u8, options_json, "{}")) {
        try count.add(",\"options\":".len);
        try count.add(options_json.len);
    }
    try count.add(1);
    return requestJsonAllocCapacity(alloc, cfg, req, count.bytes);
}
const RequestByteCount = struct {
    limit: usize,
    bytes: usize = 0,
    fn add(self: *RequestByteCount, count: usize) !void {
        self.bytes = std.math.add(usize, self.bytes, count) catch return error.ExtractionRequestLimitExceeded;
        if (self.bytes > self.limit) return error.ExtractionRequestLimitExceeded;
    }
    fn quoted(self: *RequestByteCount, text: []const u8) !void {
        if (!std.unicode.utf8ValidateSlice(text)) return error.InvalidExtractionRequest;
        // Every input byte contributes at least one output byte, plus quotes.
        if (text.len > self.limit - self.bytes) return error.ExtractionRequestLimitExceeded;
        var counter = std.Io.Writer.Discarding.init(&.{});
        try std.json.Stringify.value(text, .{}, &counter.writer);
        try self.add(std.math.cast(usize, counter.fullCount()) orelse return error.ExtractionRequestLimitExceeded);
    }
};

fn requestJsonAllocCapacity(alloc: Allocator, cfg: Config, req: Request, capacity: ?usize) ![]u8 {
    const schema_version = try validateSchemaVersion(req.schema_version orelse cfg.schema_version);
    for (req.inputs) |input| if (schema_version == 1 and (input.schema_json != null or input.options_json != null))
        return error.AdvancedExtractionSchemaRequiresVersion2;
    try validateAttachments(req);
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    if (capacity) |bytes| try out.ensureTotalCapacityPrecise(alloc, bytes);
    try out.appendSlice(alloc, "{\"model\":");
    try appendJsonString(alloc, &out, cfg.model);
    // Preserve the exact legacy omission. An explicit v1 override also needs
    // no wire field once config inheritance has been resolved locally.
    if (schema_version == 2) try out.appendSlice(alloc, ",\"schema_version\":2");
    try out.appendSlice(alloc, ",\"inputs\":[");
    var attachment_cursor: usize = 0;
    for (req.inputs, 0..) |input, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        var first = true;
        if (input.id) |id| {
            try out.appendSlice(alloc, "\"id\":");
            try appendJsonString(alloc, &out, id);
            first = false;
        }
        if (!first) try out.append(alloc, ',');
        try out.appendSlice(alloc, "\"content\":");
        const content_json = try inputContentJsonAlloc(
            alloc,
            req,
            i,
            input.content_json,
            cfg.provider == .antfly and cfg.framed_attachments,
            &attachment_cursor,
        );
        defer alloc.free(content_json);
        try out.appendSlice(alloc, content_json);
        if (input.tokens_json) |tokens_json| {
            try out.appendSlice(alloc, ",\"tokens\":");
            try out.appendSlice(alloc, tokens_json);
        }
        if (input.metadata_json) |metadata_json| {
            try out.appendSlice(alloc, ",\"metadata\":");
            try out.appendSlice(alloc, metadata_json);
        }
        if (input.schema_json) |schema_json| {
            try out.appendSlice(alloc, ",\"schema\":");
            try out.appendSlice(alloc, schema_json);
        }
        if (input.options_json) |options_json| {
            try out.appendSlice(alloc, ",\"options\":");
            try out.appendSlice(alloc, options_json);
        }
        try out.append(alloc, '}');
    }
    const schema_json = if (req.schema_json.len > 0) req.schema_json else cfg.schema_json;
    const options_json = if (req.options_json.len > 0) req.options_json else cfg.options_json;
    try out.appendSlice(alloc, "],\"schema\":");
    try out.appendSlice(alloc, if (schema_json.len > 0) schema_json else "{}");
    if (options_json.len > 0 and !std.mem.eql(u8, options_json, "{}")) {
        try out.appendSlice(alloc, ",\"options\":");
        try out.appendSlice(alloc, options_json);
    }
    try out.append(alloc, '}');
    if (capacity) |bytes| std.debug.assert(out.items.len == bytes);
    return try out.toOwnedSlice(alloc);
}

fn inputContentJsonAlloc(
    alloc: Allocator,
    req: Request,
    input_index: usize,
    original: []const u8,
    framed_attachments: bool,
    attachment_cursor: *usize,
) ![]u8 {
    var attachment_count: usize = 0;
    for (req.attachments) |attachment| {
        if (attachment.input_index == input_index) attachment_count += 1;
    }
    if (attachment_count == 0) return try alloc.dupe(u8, original);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, original, .{});
    defer parsed.deinit();
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '[');
    var emitted = false;
    if (parsed.value == .array) {
        for (parsed.value.array.items) |part| {
            if (emitted) try out.append(alloc, ',');
            const encoded = try std.json.Stringify.valueAlloc(alloc, part, .{});
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
            emitted = true;
        }
    } else if (parsed.value == .string and parsed.value.string.len > 0) {
        try out.appendSlice(alloc, "{\"type\":\"text\",\"text\":");
        try appendJsonString(alloc, &out, parsed.value.string);
        try out.append(alloc, '}');
        emitted = true;
    } else if (parsed.value != .string) return error.InvalidExtractionContent;
    for (req.attachments) |attachment| {
        if (attachment.input_index != input_index) continue;
        if (emitted) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"type\":\"media\",\"mime_type\":");
        try appendJsonString(alloc, &out, attachment.mime_type);
        try out.appendSlice(alloc, ",\"data\":");
        if (framed_attachments) {
            const reference = try std.fmt.allocPrint(alloc, "attachment:{d}", .{attachment_cursor.*});
            defer alloc.free(reference);
            try appendJsonString(alloc, &out, reference);
            attachment_cursor.* += 1;
        } else {
            const encoded_len = std.base64.standard.Encoder.calcSize(attachment.bytes.len);
            const encoded = try alloc.alloc(u8, encoded_len);
            defer alloc.free(encoded);
            _ = std.base64.standard.Encoder.encode(encoded, attachment.bytes);
            try appendJsonString(alloc, &out, encoded);
        }
        try out.append(alloc, '}');
        emitted = true;
    }
    try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

fn validateAttachments(req: Request) !void {
    for (req.attachments) |attachment| {
        if (attachment.input_index >= req.inputs.len or attachment.mime_type.len == 0 or attachment.bytes.len == 0)
            return error.InvalidExtractionAttachment;
    }
}

fn canonicalResponseJsonAlloc(alloc: Allocator, payload: []const u8, expected: ResponseExpectation, inputs: []const Input) ![]u8 {
    var parsed = try parseResponse(alloc, payload, expected);
    defer parsed.deinit();
    const data = parsed.value.object.get("data").?.array.items;
    if (data.len != inputs.len) return error.InvalidExtractionResponse;
    var by_id = std.StringHashMapUnmanaged(usize).empty;
    defer by_id.deinit(alloc);
    for (inputs, 0..) |input, index| if (input.id) |id| {
        const entry = try by_id.getOrPut(alloc, id);
        if (entry.found_existing) return error.InvalidExtractionResponse;
        entry.value_ptr.* = index;
    };
    const seen = try alloc.alloc(bool, inputs.len);
    defer alloc.free(seen);
    @memset(seen, false);
    for (data, 0..) |item, position| {
        const id = item.object.get("id") orelse .null;
        const index = if (id == .string)
            by_id.get(id.string) orelse return error.InvalidExtractionResponse
        else if (inputs[position].id == null)
            position
        else
            return error.InvalidExtractionResponse;
        if (seen[index]) return error.InvalidExtractionResponse;
        seen[index] = true;
    }
    return try alloc.dupe(u8, payload);
}

fn appendJsonString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

/// A bare `scheme://host:port` antfly extractor base gets `/ai/v1` appended
/// so it lands on the joined public API instead of the process root; a base
/// that already carries a path (including one already ending in `/ai/v1`) is
/// left exactly as configured. Mirrors
/// `managed_embedder.zig`'s `normalizeAntflyInferenceBaseUrl` for the
/// embedder/chunker paths.
fn normalizedAntflyExtractionBaseAlloc(alloc: Allocator, raw: []const u8) ![]u8 {
    const trimmed = std.mem.trimEnd(u8, raw, "/");
    if (std.mem.endsWith(u8, trimmed, "/ai/v1")) return try alloc.dupe(u8, trimmed);
    const scheme_pos = std.mem.indexOf(u8, trimmed, "://");
    const host_start = if (scheme_pos) |pos| pos + 3 else 0;
    const path_pos = std.mem.indexOfPos(u8, trimmed, host_start, "/");
    if (path_pos == null) return try std.fmt.allocPrint(alloc, "{s}/ai/v1", .{trimmed});
    return try alloc.dupe(u8, trimmed);
}

fn parseProvider(raw: []const u8) !Provider {
    if (std.mem.eql(u8, raw, "antfly")) return .antfly;
    if (std.mem.eql(u8, raw, "pioneer")) return .pioneer;
    if (std.mem.eql(u8, raw, "cloudflare")) return .cloudflare;
    inline for (.{ "openai", "gemini", "vertex", "anthropic", "bedrock" }) |name| if (std.mem.eql(u8, raw, name)) return @field(Provider, name);
    if (std.mem.eql(u8, raw, "mock")) return .mock;
    return error.InvalidExtractionConfig;
}

fn stringField(value: std.json.Value, name: []const u8) ?[]const u8 {
    if (value != .object) return null;
    const field = value.object.get(name) orelse return null;
    if (field != .string) return null;
    return field.string;
}

test "extracting config parses schema and options" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc,
        \\{"provider":"antfly","model":"gliner","schema":{"entities":["person"]},"options":{"threshold":0.5}}
    );
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(Provider.antfly, cfg.provider);
    try std.testing.expect(std.mem.indexOf(u8, cfg.schema_json, "\"entities\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, cfg.options_json, "\"threshold\"") != null);
}

test "extracting request json uses content parts" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc,
        \\{"provider":"antfly","model":"gliner","schema":{"entities":["person"]}}
    );
    defer cfg.deinit(alloc);
    const req = Request{ .inputs = &.{.{ .content_json = "[{\"type\":\"text\",\"text\":\"hello\"}]" }} };
    const body = try requestJsonAlloc(alloc, cfg, req);
    defer alloc.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"inputs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"type\":\"text\"") != null);
}

test "extracting v2 config inheritance and per-input replacements survive transport" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc,
        \\{"provider":"antfly","model":"gliner2.5","schema_version":2,"schema":{"entities":["person"]},"options":{"include_spans":true}}
    );
    defer cfg.deinit(alloc);
    var cloned = try cloneConfig(alloc, cfg);
    defer cloned.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 2), cloned.schema_version);
    const req = Request{ .inputs = &.{ .{ .content_json = "\"Ada\"" }, .{ .content_json = "\"Bob\"", .schema_json = "{\"classifications\":[{\"name\":\"t\",\"labels\":[\"a\",\"b\"],\"max_labels\":null}]}", .options_json = "{}" } } };
    const body = try requestJsonAlloc(alloc, cloned, req);
    defer alloc.free(body);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("schema_version").?.integer);
    const items = parsed.value.object.get("inputs").?.array.items;
    try std.testing.expect(!items[0].object.contains("options"));
    try std.testing.expectEqual(@as(usize, 0), items[1].object.get("options").?.object.count());
    try std.testing.expectEqual(std.json.Value.null, items[1].object.get("schema").?.object.get("classifications").?.array.items[0].object.get("max_labels").?);
    const legacy = try requestJsonAlloc(alloc, cloned, .{ .inputs = req.inputs[0..1], .schema_version = 1 });
    defer alloc.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "schema_version") == null);
    try std.testing.expectError(error.AdvancedExtractionSchemaRequiresVersion2, requestJsonAlloc(alloc, cloned, .{ .inputs = req.inputs, .schema_version = 1 }));
    try std.testing.expectError(error.UnsupportedExtractionSchemaVersion, parseConfigFromSlice(alloc, "{\"provider\":\"antfly\",\"model\":\"m\",\"schema_version\":3}"));
}

test "extracting bounded v2 envelope counts escaping before allocation" {
    const alloc = std.testing.allocator;
    const cfg = Config{ .provider = .antfly, .model = "quoted\"model\n😀", .schema_version = 2, .schema_json = "{\"entities\":[\"p\"]}", .options_json = "{\"threshold\":0.5}" };
    const req = Request{ .inputs = &.{ .{ .id = "\x01\t\\", .content_json = "[{\"type\":\"text\",\"text\":\"Ada\"}]", .metadata_json = "{}", .tokens_json = "[]" }, .{ .content_json = "\"Bob\"", .schema_json = "{\"entities\":[\"e\"]}", .options_json = "{}" } } };
    const ordinary = try requestJsonAlloc(alloc, cfg, req);
    defer alloc.free(ordinary);
    const bounded = try requestJsonAllocBounded(alloc, cfg, req, ordinary.len);
    defer alloc.free(bounded);
    try std.testing.expectEqualStrings(ordinary, bounded);
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectError(error.ExtractionRequestLimitExceeded, requestJsonAllocBounded(failing.allocator(), cfg, req, ordinary.len - 1));
    try std.testing.expect(!failing.has_induced_failure);
}

fn cloneVersionedConfigAllocationTest(alloc: Allocator) !void {
    var cloned = try cloneConfig(alloc, .{ .provider = .antfly, .model = "m", .url = "http://localhost", .api_key = "placeholder", .bearer_token = "token", .capability_token = "lease", .capability_revision = "revision", .schema_version = 2, .schema_json = "{\"entities\":[\"p\"]}", .options_json = "{}" });
    defer cloned.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 2), cloned.schema_version);
}
test "extracting v2 config clone releases partial allocations" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, cloneVersionedConfigAllocationTest, .{});
}

test "extracting rejects non-canonical extract response" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidExtractionResponse, canonicalResponseJsonAlloc(alloc,
        \\{"object":"list","model":"gliner","data":[{"results":{"person":[{"name":{"value":"Ada"}}]}}]}
    , .{ .model = "gliner", .item_count = 1 }, &.{.{ .content_json = "\"Ada\"" }}));
}

test "extracting accepts canonical extract response" {
    const alloc = std.testing.allocator;
    const canonical = try canonicalResponseJsonAlloc(alloc,
        \\{"object":"extraction","model":"gliner","data":[{"entities":[{"label":"person","text":"Ada"}]}]}
    , .{ .model = "gliner", .item_count = 1 }, &.{.{ .content_json = "\"Ada\"" }});
    defer alloc.free(canonical);
    try std.testing.expect(std.mem.indexOf(u8, canonical, "\"object\":\"extraction\"") != null);
}

test "extracting registry duplicate provider error does not double free config" {
    const alloc = std.testing.allocator;
    var registry = Registry.init(alloc);
    defer registry.deinit();

    try registry.registerConfig("ner", .{ .provider = .antfly, .model = "local-extractor" });
    try std.testing.expectError(error.DuplicateExtractionProviderName, registry.registerConfig("ner", .{
        .provider = .pioneer,
        .model = "gliner2",
        .url = "https://api.example.test",
        .api_key = "test-key",
        .schema_json = "{\"entities\":[\"person\"]}",
    }));
}

test "extracting first result returns asset value" {
    const alloc = std.testing.allocator;
    const value = try firstResultJsonAlloc(alloc,
        \\{"object":"extraction","model":"m","data":[{"entities":[{"text":"Ada","label":"person"}]}]}
    );
    defer alloc.free(value);
    try std.testing.expect(std.mem.indexOf(u8, value, "\"entities\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, value, "\"object\"") == null);
}

test "extracting response envelope rejects identity cardinality version and duplicate fields" {
    const a = std.testing.allocator;
    const expected = ResponseExpectation{ .model = "m", .item_count = 1, .schema_version = 1 };
    const invalid = [_][]const u8{
        "{}",
        "{\"object\":\"extraction\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"other\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"m\"}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{},{}]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[null]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":2,\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":\"1\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"id\":1}]}",
        "{\"object\":\"extraction\",\"model\":\"other\",\"model\":\"m\",\"data\":[{}]}",
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"future\":{\"x\":1,\"x\":2}}]}",
    };
    for (invalid) |payload| try std.testing.expectError(error.InvalidExtractionResponse, parseResponse(a, payload, expected));
    try std.testing.expectError(error.InvalidExtractionResponse, parseResponse(a, "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{}]}", .{ .model = "m", .item_count = 1, .schema_version = 2 }));
    try std.testing.expectError(error.InvalidExtractionResponse, firstResultJsonAlloc(a, "{}"));
    try std.testing.expectError(error.InvalidExtractionResponse, canonicalResponseJsonAlloc(
        a,
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"id\":\"invented\"}]}",
        expected,
        &.{.{ .content_json = "\"text\"" }},
    ));
    try std.testing.expectError(error.InvalidExtractionResponse, canonicalResponseJsonAlloc(
        a,
        "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{}]}",
        expected,
        &.{.{ .id = "expected", .content_json = "\"text\"" }},
    ));
}

fn exerciseCanonicalResponse(a: Allocator) !void {
    const payload = "{\"object\":\"extraction\",\"model\":\"m\",\"schema_version\":2,\"data\":[{\"id\":\"b\",\"extension\":1.2345678901234567890123456789},{\"id\":\"a\"}]}";
    const result = try canonicalResponseJsonAlloc(a, payload, .{ .model = "m", .item_count = 2, .schema_version = 2 }, &.{
        .{ .id = "a", .content_json = "\"first\"" },
        .{ .id = "b", .content_json = "\"second\"" },
    });
    defer a.free(result);
    try std.testing.expectEqualStrings(payload, result);
    const first = try firstResultJsonAlloc(a, "{\"object\":\"extraction\",\"model\":\"m\",\"data\":[{\"extension\":1.2345678901234567890123456789}]}");
    defer a.free(first);
    try std.testing.expectEqualStrings("{\"extension\":1.2345678901234567890123456789}", first);
}

test "extracting response envelope ownership and exact extension numbers survive allocation failure" {
    try exerciseCanonicalResponse(std.testing.allocator);
    // Arena resize success depends on heap placement. Disable best-effort
    // resizing so every injected run traverses the same allocation sequence,
    // while the normal run above still exercises the production allocator.
    var no_resize = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), exerciseCanonicalResponse, .{});
}

test "extracting response envelope bounds nesting before allocating" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const deeply_nested = z17RepeatString("[", 65) ++ "0" ++ z17RepeatString("]", 65);
    try std.testing.expectError(error.InvalidExtractionResponse, parseResponse(failing.allocator(), deeply_nested, .{ .item_count = 1 }));
    try std.testing.expectError(error.InvalidExtractionResponse, parseResponse(failing.allocator(), "{}", .{ .item_count = 1, .max_response_bytes = 1 }));
}

test "extracting HTTP boundary encodes borrowed media only in final content" {
    const bytes = [_]u8{ 1, 2, 3 };
    const inputs = [_]Input{.{ .content_json = "\"ocr prompt\"" }};
    const attachments = [_]Attachment{.{ .input_index = 0, .bytes = &bytes, .mime_type = "image/png" }};
    var attachment_cursor: usize = 0;
    const content = try inputContentJsonAlloc(std.testing.allocator, .{
        .inputs = &inputs,
        .attachments = &attachments,
    }, 0, inputs[0].content_json, false, &attachment_cursor);
    defer std.testing.allocator.free(content);
    try std.testing.expect(std.mem.indexOf(u8, content, "\"type\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, content, "\"mime_type\":\"image/png\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, content, "\"data\":\"AQID\"") != null);
}

test "extracting framed boundary uses canonical attachment references" {
    const bytes = [_]u8{ 1, 2, 3 };
    const inputs = [_]Input{.{ .content_json = "\"ocr prompt\"" }};
    const attachments = [_]Attachment{.{ .input_index = 0, .bytes = &bytes, .mime_type = "image/png" }};
    const body = try requestJsonAlloc(std.testing.allocator, .{
        .provider = .antfly,
        .model = "extractor",
        .framed_attachments = true,
    }, .{
        .inputs = &inputs,
        .attachments = &attachments,
    });
    defer std.testing.allocator.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"data\":\"attachment:0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "AQID") == null);
}

test "extracting HTTP boundary rejects attachments without a logical input" {
    const bytes = [_]u8{1};
    const attachments = [_]Attachment{.{ .input_index = 0, .bytes = &bytes, .mime_type = "image/png" }};
    try std.testing.expectError(error.InvalidExtractionAttachment, requestJsonAlloc(std.testing.allocator, .{
        .provider = .antfly,
        .model = "extractor",
    }, .{
        .inputs = &.{},
        .attachments = &attachments,
    }));
}

fn expectExtractRequest(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(.POST, req.method);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"gliner\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"inputs\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"entities\"") != null);
    try std.testing.expectEqualStrings("Bearer secret", req.header("Authorization") orelse return error.MissingHeader);
}

test "extracting antfly provider posts canonical extract request" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/ai/v1/extract", .assert_request = expectExtractRequest, .respond = .{
            .body = "{\"object\":\"extraction\",\"model\":\"gliner\",\"data\":[{\"entities\":[{\"label\":\"person\",\"text\":\"Ada\"}]}]}",
        } },
    });
    defer server.deinit();

    const raw_cfg = try std.fmt.allocPrint(
        alloc,
        "{{\"provider\":\"antfly\",\"model\":\"gliner\",\"url\":\"{s}\",\"api_key\":\"secret\",\"schema\":{{\"entities\":[\"person\"]}}}}",
        .{server.baseUrl()},
    );
    defer alloc.free(raw_cfg);
    var cfg = try parseConfigFromSlice(alloc, raw_cfg);
    defer cfg.deinit(alloc);

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    var result: ?Response = null;
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, http: *httpx.Client, config: Config, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            out.* = extractWithConfig(a, http, config, .{
                .inputs = &.{.{ .content_json = "\"Ada\"" }},
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    try group.concurrent(io, Fiber.run, .{ alloc, &client, cfg, &result, &run_err });
    try server.handleOne();
    try group.await(io);
    if (run_err) |err| return err;
    defer result.?.deinit();
    try std.testing.expect(std.mem.indexOf(u8, result.?.json, "\"object\":\"extraction\"") != null);
}

test "extracting HTTP provider preserves rejection and transient failure identities" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const cases = .{
        .{ @as(u16, 404), error.ExtractionNotFound },
        .{ @as(u16, 429), error.ExtractionRateLimited },
        .{ @as(u16, 503), error.ExtractionTransientFailure },
    };
    inline for (cases) |case| {
        var server = try httpx.TestServer.start(alloc, io, &.{
            .{ .method = .POST, .path = "/ai/v1/extract", .respond = .{
                .status = case[0],
                .body = "{\"error\":\"TEST_FAILURE\",\"message\":\"fixture failure\"}",
            } },
        });
        defer server.deinit();
        var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
        defer client.deinit();
        var result: ?Response = null;
        defer if (result) |*response| response.deinit();
        var run_err: ?anyerror = null;
        var group = std.Io.Group.init;
        const Fiber = struct {
            fn run(a: Allocator, http: *httpx.Client, url: []const u8, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
                out.* = extractWithConfig(a, http, .{ .provider = .antfly, .model = "missing", .url = url }, .{
                    .inputs = &.{.{ .content_json = "\"Ada\"" }},
                }) catch |err| {
                    err_out.* = err;
                    return;
                };
            }
        };
        try group.concurrent(io, Fiber.run, .{ alloc, &client, server.baseUrl(), &result, &run_err });
        try server.handleOne();
        try group.await(io);
        try std.testing.expect(result == null);
        try std.testing.expect(run_err.? == case[1]);
    }
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test {
    _ = text_processing.windows;
    _ = text_processing.alignment;
    _ = pioneer;
}

test "pioneer extraction posts one chat completion per input with bearer auth" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Fixture = struct {
        fn check(request: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer fixture-key", request.header("Authorization").?);
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const root = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), request.body, .{});
            try std.testing.expectEqualStrings("fastino/gliner2.5-multi-v1", root.object.get("model").?.string);
            try std.testing.expectEqualStrings("person", root.object.get("schema").?.object.get("entities").?.array.items[0].string);
            try std.testing.expectEqual(false, root.object.get("store").?.bool);
            try std.testing.expectEqual(@as(usize, 1), root.object.get("messages").?.array.items.len);
        }
        fn run(alloc: Allocator, client: *httpx.Client, config: Config, result: *?Response, failure: *?anyerror) std.Io.Cancelable!void {
            result.* = extractWithConfig(alloc, client, config, .{ .inputs = &.{
                .{ .id = "a", .content_json = "\"Ada wrote code.\"" },
                .{ .id = "b", .content_json = "[{\"type\":\"text\",\"text\":\"Bob\"}]" },
            } }) catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    const answer =
        \\{"id":"x","object":"chat.completion","model":"fastino/gliner2.5-multi-v1","choices":[{"index":0,"message":{"role":"assistant","content":"{\"entities\":{\"person\":[{\"text\":\"Ada\",\"confidence\":0.9,\"start\":0,\"end\":3}]}}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":0,"total_tokens":5}}
    ;
    var server = try httpx.TestServer.start(a, io, &.{
        .{ .method = .POST, .path = "/v1/chat/completions", .assert_request = Fixture.check, .respond = .{ .body = answer } },
    });
    defer server.deinit();
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    const cfg = Config{ .provider = .pioneer, .model = "fastino/gliner2.5-multi-v1", .api_key = "fixture-key", .url = server.baseUrl(), .schema_json = "{\"entities\":[\"person\"]}" };
    var result: ?Response = null;
    defer if (result) |*response| response.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    try group.concurrent(io, Fixture.run, .{ a, &client, cfg, &result, &failure });
    try server.handleOne();
    try server.handleOne();
    try group.await(io);
    if (failure) |err| return err;
    var parsed = try parseResponse(a, result.?.json, .{ .model = cfg.model, .item_count = 2, .schema_version = 1 });
    defer parsed.deinit();
    const data = parsed.value.object.get("data").?.array.items;
    try std.testing.expectEqualStrings("a", data[0].object.get("id").?.string);
    try std.testing.expectEqualStrings("Ada", data[0].object.get("entities").?.array.items[0].object.get("text").?.string);
    try std.testing.expectEqualStrings("b", data[1].object.get("id").?.string);
    // The fixture span does not match the second input, so only its text is kept.
    try std.testing.expect(!data[1].object.get("entities").?.array.items[0].object.contains("start"));
    try std.testing.expectEqualStrings("10", parsed.value.object.get("usage").?.object.get("input_tokens").?.number_string);
}

test "pioneer extraction maps HTTP failures and requires a credential" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const cases = .{
        .{ @as(u16, 401), error.ExtractionUnauthorized },
        .{ @as(u16, 422), error.ExtractionInvalidRequest },
        .{ @as(u16, 429), error.ExtractionRateLimited },
        .{ @as(u16, 503), error.ExtractionTransientFailure },
    };
    inline for (cases) |case| {
        var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/v1/chat/completions", .respond = .{
            .status = case[0],
            .body = "{\"detail\":\"fixture failure\"}",
        } }});
        defer server.deinit();
        var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
        defer client.deinit();
        var result: ?Response = null;
        defer if (result) |*response| response.deinit();
        var run_err: ?anyerror = null;
        var group = std.Io.Group.init;
        const Fiber = struct {
            fn run(alloc: Allocator, http: *httpx.Client, url: []const u8, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
                out.* = extractWithConfig(alloc, http, .{ .provider = .pioneer, .model = "fastino/gliner2-base-v1", .api_key = "k", .url = url, .schema_json = "{\"entities\":[\"person\"]}" }, .{
                    .inputs = &.{.{ .content_json = "\"Ada\"" }},
                }) catch |err| {
                    err_out.* = err;
                    return;
                };
            }
        };
        try group.concurrent(io, Fiber.run, .{ a, &client, server.baseUrl(), &result, &run_err });
        try server.handleOne();
        try group.await(io);
        try std.testing.expect(result == null);
        try std.testing.expect(run_err.? == case[1]);
    }
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    try std.testing.expectError(error.PioneerCredentialMissing, extractWithConfig(a, &client, .{ .provider = .pioneer, .model = "fastino/gliner2-base-v1", .schema_json = "{\"entities\":[\"person\"]}" }, .{
        .inputs = &.{.{ .content_json = "\"Ada\"" }},
    }));
    try std.testing.expectError(error.InvalidExtractionConfig, extractWithConfig(a, &client, .{ .provider = .pioneer, .api_key = "k" }, .{
        .inputs = &.{.{ .content_json = "\"Ada\"" }},
    }));
}

test "cloudflare extraction validates request versions before transport" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    var client = httpx.Client.init(a, threaded.io());
    defer client.deinit();
    const cfg = Config{ .provider = .cloudflare, .account_id = "account", .model = "@cf/cloudflare/clairic", .api_key = "fixture", .url = "http://127.0.0.1:1" };
    for ([_]u32{ 0, 3, std.math.maxInt(u32) }) |version| {
        // No valid schema or live endpoint: version admission must happen first.
        try std.testing.expectError(error.UnsupportedExtractionSchemaVersion, extractWithConfig(a, &client, cfg, .{ .schema_version = version, .inputs = &.{.{ .content_json = "\"receipt\"" }} }));
    }
}

test "cloudflare extraction shares deadline and cancellation across serial calls" {
    const control = ExtractionControl{ .io = undefined, .deadline_ns = 500 * std.time.ns_per_ms, .cancellation = null };
    try std.testing.expectEqual(@as(?u64, 500), try control.remainingAt(0));
    try std.testing.expectEqual(@as(?u64, 200), try control.remainingAt(300 * std.time.ns_per_ms));
    try std.testing.expectEqual(@as(?u64, 1), try control.remainingAt(500 * std.time.ns_per_ms - 1));
    try std.testing.expectError(error.Timeout, control.remainingAt(500 * std.time.ns_per_ms));
    const cancelled = ExtractionControl{ .io = undefined, .deadline_ns = null, .cancellation = .{ .ptr = &control, .is_cancelled_fn = struct {
        fn check(_: *const anyopaque) bool {
            return true;
        }
    }.check } };
    try std.testing.expectError(error.Cancelled, cancelled.remainingAt(0));

    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const body =
        \\{"success":true,"result":{"answers":{"total":{"value":12.5}},"usage":{"input_tokens":1,"output_tokens":1}}}
    ;
    var server = try httpx.TestServer.start(a, io, &.{
        .{ .method = .POST, .path = "/run", .respond = .{ .body = body, .delay_ns = 300 * std.time.ns_per_ms } },
        .{ .method = .POST, .path = "/run", .respond = .{ .body = body, .delay_ns = 300 * std.time.ns_per_ms } },
    });
    defer server.deinit();
    const Serve = struct {
        fn run(srv: *httpx.TestServer) void {
            srv.handleOne() catch return;
            srv.handleOne() catch return;
        }
    };
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Serve.run, .{&server});
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    const url = try std.fmt.allocPrint(a, "{s}/run", .{server.baseUrl()});
    defer a.free(url);
    if (extractWithConfigAndOptions(a, &client, .{
        .provider = .cloudflare,
        .account_id = "account",
        .model = "@cf/cloudflare/clairic",
        .api_key = "fixture",
        .url = url,
        .schema_json = "{\"structures\":{\"receipt\":{\"fields\":{\"total\":\"number\"}}}}",
    }, .{ .inputs = &.{ .{ .content_json = "\"12.50\"" }, .{ .content_json = "\"12.50\"" } } }, .{ .timeout_ms = 500 })) |response| {
        var unexpected = response;
        unexpected.deinit();
        return error.TestExpectedError;
    } else |err| try std.testing.expectEqual(error.Timeout, err);
}

test "cloudflare extraction provider uses native typed protocol with optional gateway routing" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Fixture = struct {
        fn check(request: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer fixture-token", request.header("Authorization").?);
            if (request.header("cf-aig-gateway-id")) |id| try std.testing.expectEqualStrings("documents", id);
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const root = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), request.body, .{});
            try std.testing.expectEqualStrings("clairic", root.object.get("model").?.string);
            try std.testing.expect(root.object.contains("fields"));
            try std.testing.expect(!root.object.contains("messages"));
        }
        fn run(alloc: Allocator, client: *httpx.Client, config: Config, result: *?Response, failure: *?anyerror) std.Io.Cancelable!void {
            result.* = extractWithConfig(alloc, client, config, .{ .schema_version = 2, .inputs = &.{.{ .id = "receipt", .content_json = "\"Total 12.50 USD\"" }} }) catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    for ([_]?[]const u8{ null, "documents" }) |gateway| {
        var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/client/v4/accounts/account/ai/run/@cf/cloudflare/clairic", .assert_request = Fixture.check, .respond = .{
            .body = "{\"success\":true,\"result\":{\"answers\":{\"total\":{\"type\":\"number\",\"value\":12.5,\"confidence\":0.95}},\"truncated\":false,\"usage\":{\"input_tokens\":20,\"output_tokens\":0}}}",
        } }});
        defer server.deinit();
        var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
        defer client.deinit();
        const url = try std.fmt.allocPrint(a, "{s}/client/v4/accounts/account/ai/run/@cf/cloudflare/clairic", .{server.baseUrl()});
        defer a.free(url);
        const cfg = Config{ .provider = .cloudflare, .account_id = "account", .model = "@cf/cloudflare/clairic", .api_key = "fixture-token", .gateway_id = gateway, .url = url, .schema_json = "{\"structures\":{\"receipt\":{\"fields\":{\"total\":{\"type\":\"number\",\"decimals\":2,\"unit\":\"USD\"}}}}}" };
        var result: ?Response = null;
        defer if (result) |*response| response.deinit();
        var failure: ?anyerror = null;
        var group = std.Io.Group.init;
        try group.concurrent(io, Fixture.run, .{ a, &client, cfg, &result, &failure });
        try server.handleOne();
        try group.await(io);
        if (failure) |err| return err;
        var parsed = try parseResponse(a, result.?.json, .{ .model = cfg.model, .item_count = 1, .schema_version = 2 });
        defer parsed.deinit();
        const entry = parsed.value.object.get("data").?.array.items[0].object.get("structures").?.object.get("receipt").?.array.items[0].object.get("total").?;
        try std.testing.expectEqualStrings("12.5", entry.object.get("value").?.number_string);
        try std.testing.expectEqualStrings("derived", entry.object.get("origin").?.string);
        try std.testing.expect(!entry.object.contains("start"));
    }
}

pub fn testCloudflareExtraction() !void {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/", .respond = .{ .body =
        \\{"success":true,"result":{"model":"clairic","truncated":false,"answers":{"total":{"value":9007199254740993.1}},"usage":{"input_tokens":7,"output_tokens":2}}}
    } }});
    defer server.deinit();
    var client = httpx.Client.init(a, io);
    defer client.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(alloc: Allocator, http: *httpx.Client, url: []const u8, out: *?anyerror) std.Io.Cancelable!void {
            var response = extractWithConfig(alloc, http, .{ .provider = .cloudflare, .account_id = "account", .model = "@cf/cloudflare/clairic", .api_key = "fixture", .url = url }, .{
                .schema_version = 2,
                .schema_json = "{\"structures\":{\"invoice\":{\"fields\":{\"total\":\"number\"}}}}",
                .inputs = &.{.{ .content_json = "\"9007199254740993.1\"" }},
            }) catch |err| {
                out.* = err;
                return;
            };
            defer response.deinit();
            const parsed = std.json.parseFromSlice(std.json.Value, alloc, response.json, .{ .parse_numbers = false }) catch |err| {
                out.* = err;
                return;
            };
            defer parsed.deinit();
            const root = parsed.value.object;
            std.testing.expectEqualStrings("7", root.get("usage").?.object.get("input_tokens").?.number_string) catch |err| {
                out.* = err;
            };
            std.testing.expectEqualStrings("2", root.get("usage").?.object.get("output_tokens").?.number_string) catch |err| {
                out.* = err;
            };
            const value = root.get("data").?.array.items[0].object.get("structures").?.object.get("invoice").?.array.items[0].object.get("total").?.object.get("value").?;
            std.testing.expectEqualStrings("9007199254740993.1", value.number_string) catch |err| {
                out.* = err;
            };
        }
    };
    group.concurrent(io, Fiber.run, .{ a, &client, server.baseUrl(), &failure }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (failure) |err| return err;
}
