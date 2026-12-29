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
pub const context_management = @import("context_management.zig");
pub const anthropic_api = @import("anthropic_api");
pub const cloudflare = @import("antfly_cloudflare_config");
pub const localGenerationStatusError = @import("local_failure.zig").localGenerationStatusError;
const json = @import("antfly-json");
const openapi = @import("antfly_generating_openapi");
pub const apple_native = @import("antfly_apple_native");

const chat_wire = @import("chat_wire.zig");
pub const ChatWireFlavor = chat_wire.ChatWireFlavor;
pub const ChatRequestOptions = chat_wire.ChatRequestOptions;
pub const chatRequestJsonAlloc = chat_wire.chatRequestJsonAlloc;
pub const chatRequestJsonWithOptionsAlloc = chat_wire.chatRequestJsonWithOptionsAlloc;
pub const chatToolsFromValue = chat_wire.chatToolsFromValue;

pub const Role = enum {
    system,
    user,
    assistant,
    tool,

    pub fn toSlice(self: Role) []const u8 {
        return switch (self) {
            .system => "system",
            .user => "user",
            .assistant => "assistant",
            .tool => "tool",
        };
    }
};

pub const ImageURL = struct {
    url: []const u8,
    detail: ?[]const u8 = null,
};

pub const MediaContent = struct {
    data: []const u8 = "",
    mime_type: []const u8 = "",
    url: ?[]const u8 = null,
};

pub const ContentPart = union(enum) {
    text: []const u8,
    image_url: ImageURL,
    media: MediaContent,
};

pub const ChatMessageContent = union(enum) {
    text: []const u8,
    parts: []const ContentPart,
};

pub const ToolCall = struct {
    id: []const u8,
    name: []const u8,
    arguments: []const u8,

    pub fn deinit(self: *ToolCall, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.name);
        allocator.free(self.arguments);
        self.* = undefined;
    }
};

pub const ChatMessage = struct {
    role: Role,
    content: ?ChatMessageContent = null,
    tool_calls: ?[]const ToolCall = null,
    tool_call_id: ?[]const u8 = null,
    /// Opaque Google response parts, replayed only by Google adapters.
    google_parts_json: ?[]const u8 = null,
    /// Native Anthropic content retains signed thinking blocks during replay.
    anthropic_content_json: ?[]const u8 = null,
    /// Original Bedrock blocks preserve signed reasoning across tool turns.
    bedrock_content_json: ?[]const u8 = null,
    /// Opaque Responses output items, replayed only by Responses adapters.
    responses_output_json: ?[]const u8 = null,
};

/// A text-only view over string or multipart content. Replay validators compare
/// arbitrary native block boundaries without allocating a flattened copy. All
/// parts are checked up front so trailing media cannot bypass admission.
pub const TextContentCursor = struct {
    content: ?ChatMessageContent,
    part_index: usize = 0,
    offset: usize = 0,

    pub fn init(content: ?ChatMessageContent) !TextContentCursor {
        if (content) |value| if (value == .parts) {
            for (value.parts) |part| if (part != .text) return error.InvalidInferenceRequest;
        };
        return .{ .content = content };
    }

    fn remaining(self: *TextContentCursor) []const u8 {
        const content = self.content orelse return "";
        return switch (content) {
            .text => |value| value[self.offset..],
            .parts => |parts| blk: {
                while (self.part_index < parts.len) {
                    const value = parts[self.part_index].text;
                    if (self.offset < value.len) break :blk value[self.offset..];
                    self.part_index += 1;
                    self.offset = 0;
                }
                break :blk "";
            },
        };
    }

    pub fn consume(self: *TextContentCursor, text: []const u8) bool {
        var pending = text;
        while (pending.len > 0) {
            const available = self.remaining();
            if (available.len == 0) return false;
            const count = @min(pending.len, available.len);
            if (!std.mem.eql(u8, pending[0..count], available[0..count])) return false;
            self.offset += count;
            pending = pending[count..];
        }
        return true;
    }

    pub fn done(self: *TextContentCursor) bool {
        return self.remaining().len == 0;
    }
};

/// Provider-reported token counts. Absence is distinct from a measured zero.
pub const GenerationUsage = struct {
    input_tokens: u64,
    output_tokens: u64,
    total_tokens: ?u64 = null,

    pub fn fromValue(value: std.json.Value, input: []const u8, output: []const u8, total: []const u8) ?GenerationUsage {
        if (value != .object) return null;
        return .{ .input_tokens = count(value, input) orelse return null, .output_tokens = count(value, output) orelse return null, .total_tokens = count(value, total) };
    }
    pub fn count(value: std.json.Value, name: []const u8) ?u64 {
        if (value != .object) return null;
        const number = value.object.get(name) orelse return null;
        return switch (number) {
            .integer => |n| if (n >= 0) @intCast(n) else null,
            // Lossless tool/schema parsing retains numeric JSON lexemes.
            // Decode token counts without converting them through floating point.
            .number_string => |n| std.fmt.parseInt(u64, n, 10) catch null,
            else => null,
        };
    }
};

test "provider registry gateway usage parses exact integer lexemes without inventing counts" {
    const a = std.testing.allocator;
    const body = "{\"input\":2,\"output\":1,\"total\":5}";
    for ([_]bool{ true, false }) |parse_numbers| {
        const parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{ .parse_numbers = parse_numbers });
        defer parsed.deinit();
        const usage = GenerationUsage.fromValue(parsed.value, "input", "output", "total").?;
        try std.testing.expectEqual(@as(u64, 2), usage.input_tokens);
        try std.testing.expectEqual(@as(u64, 1), usage.output_tokens);
        try std.testing.expectEqual(@as(?u64, 5), usage.total_tokens);
    }
    for ([_][]const u8{ "null", "-1", "1.5", "1e2", "18446744073709551616", "\"2\"" }) |invalid| {
        const body_json = try std.fmt.allocPrint(a, "{{\"input\":{s},\"output\":1}}", .{invalid});
        defer a.free(body_json);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, body_json, .{ .parse_numbers = false });
        defer parsed.deinit();
        try std.testing.expectEqual(@as(?GenerationUsage, null), GenerationUsage.fromValue(parsed.value, "input", "output", "total"));
    }
}

/// An omitted OpenAI function parameter schema means a parameterless tool.
pub fn emptyToolParameters(a: std.mem.Allocator) !std.json.Value {
    var schema: std.json.Value = .{ .object = .empty };
    try schema.object.put(a, "type", .{ .string = "object" });
    try schema.object.put(a, "properties", .{ .object = .empty });
    try schema.object.put(a, "additionalProperties", .{ .bool = false });
    return schema;
}

/// Compare parsed tool inputs without serializing each node or depending on
/// object key order. Replay validation never retains a second serialized tree.
pub fn jsonValuesEqual(left: std.json.Value, right: std.json.Value) bool {
    if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;
    return switch (left) {
        .null => true,
        .bool => |value| value == right.bool,
        .integer => |value| value == right.integer,
        .float => |value| value == right.float,
        .number_string => |value| std.mem.eql(u8, value, right.number_string),
        .string => |value| std.mem.eql(u8, value, right.string),
        .array => |value| blk: {
            if (value.items.len != right.array.items.len) break :blk false;
            for (value.items, right.array.items) |l, r| if (!jsonValuesEqual(l, r)) break :blk false;
            break :blk true;
        },
        .object => |value| blk: {
            if (value.count() != right.object.count()) break :blk false;
            var it = value.iterator();
            while (it.next()) |entry| if (!jsonValuesEqual(entry.value_ptr.*, right.object.get(entry.key_ptr.*) orelse break :blk false)) break :blk false;
            break :blk true;
        },
    };
}

pub const GenerationFinishReason = enum { stop, length, tool_calls, content_filter };

pub const GenerateResult = struct {
    /// Null retains inference for legacy adapters; providers should report it.
    finish_reason: ?GenerationFinishReason = null,
    content: []const u8,
    tool_calls: []ToolCall = &.{},
    tool_calls_synthesized: bool = false,
    token_logprobs_json: ?[]const u8 = null,
    google_parts_json: ?[]const u8 = null,
    /// Native Anthropic content retains signed thinking blocks during replay.
    anthropic_content_json: ?[]const u8 = null,
    /// Original Bedrock blocks preserve signed reasoning across tool turns.
    bedrock_content_json: ?[]const u8 = null,
    /// Opaque Responses output items, replayed only by Responses adapters.
    responses_output_json: ?[]const u8 = null,
    usage: ?GenerationUsage = null,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *GenerateResult) void {
        self.allocator.free(self.content);
        if (self.token_logprobs_json) |evidence| self.allocator.free(evidence);
        if (self.responses_output_json) |items| self.allocator.free(items);
        if (self.google_parts_json) |parts| self.allocator.free(parts);
        if (self.anthropic_content_json) |parts| self.allocator.free(parts);
        if (self.bedrock_content_json) |parts| self.allocator.free(parts);
        for (self.tool_calls) |*tool_call| tool_call.deinit(self.allocator);
        if (self.tool_calls.len > 0) self.allocator.free(self.tool_calls);
        self.* = undefined;
    }
};

pub fn appleGenerationRequestAlloc(alloc: std.mem.Allocator, cfg: GeneratorConfig, messages: []const ChatMessage) ![]u8 {
    try cfg.validate();
    if (cfg.provider != .apple) return error.InvalidGeneratorConfig;
    if (messages.len == 0 or messages.len > 128) return error.UnsupportedAppleGenerationOptions;
    const Message = struct { role: []const u8, text: []const u8 };
    var owned: std.ArrayList([]u8) = .empty;
    defer {
        for (owned.items) |value| alloc.free(value);
        owned.deinit(alloc);
    }
    const normalized = try alloc.alloc(Message, messages.len);
    defer alloc.free(normalized);
    var expected: Role = .user;
    var history_started = false;
    for (messages, normalized) |message, *target| {
        if (message.role == .tool or message.tool_calls != null or message.tool_call_id != null or message.google_parts_json != null)
            return error.UnsupportedAppleGenerationOptions;
        if (message.role == .system) {
            if (history_started) return error.UnsupportedAppleGenerationOptions;
        } else {
            if (message.role != expected) return error.UnsupportedAppleGenerationOptions;
            history_started = true;
            expected = if (expected == .user) .assistant else .user;
        }
        const content = message.content orelse return error.UnsupportedAppleGenerationOptions;
        const text = switch (content) {
            .text => |value| value,
            .parts => |parts| blk: {
                var values: std.ArrayList([]const u8) = .empty;
                defer values.deinit(alloc);
                for (parts) |part| switch (part) {
                    .text => |value| try values.append(alloc, value),
                    else => return error.UnsupportedAppleGenerationOptions,
                };
                const value = try std.mem.join(alloc, "\n", values.items);
                errdefer alloc.free(value);
                try owned.append(alloc, value);
                break :blk value;
            },
        };
        target.* = .{ .role = message.role.toSlice(), .text = text };
    }
    if (!history_started or expected != .assistant) return error.UnsupportedAppleGenerationOptions;
    const request = try std.json.Stringify.valueAlloc(alloc, .{
        .messages = normalized,
        .max_tokens = cfg.max_tokens,
        .temperature = cfg.temperature,
        // Foundation Models cannot report a token-cap finish reason. Always
        // verify natural completion, including generic /generate callers.
        .require_completion = true,
    }, .{});
    return request;
}

pub fn generateApple(alloc: std.mem.Allocator, cfg: GeneratorConfig, messages: []const ChatMessage, limit: usize, control: apple_native.Control) !GenerateResult {
    const request = try appleGenerationRequestAlloc(alloc, cfg, messages);
    defer alloc.free(request);
    return .{ .content = try apple_native.invoke(alloc, .generate, request, &.{}, limit, control), .allocator = alloc, .finish_reason = .stop };
}

test "generic Apple generation always requests verified natural completion" {
    const a = std.testing.allocator;
    const request = try appleGenerationRequestAlloc(a, .{ .provider = .apple, .model = "", .url = "", .max_tokens = 32 }, &.{.{ .role = .user, .content = .{ .text = "Hello" } }});
    defer a.free(request);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, request, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("require_completion").?.bool);
    try std.testing.expectEqual(@as(i64, 32), parsed.value.object.get("max_tokens").?.integer);
}

test "Apple generation validates token budgets before serializing bridge requests" {
    const a = std.testing.allocator;
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "Hello" } }};
    var cfg = GeneratorConfig{ .provider = .apple, .model = "", .url = "" };
    for ([_]i64{ 0, -1, apple_max_tokens + 1, @as(i64, 1) << 60, std.math.maxInt(i64) }) |budget| {
        cfg.max_tokens = budget;
        try std.testing.expectError(error.InvalidGeneratorConfig, cfg.validate());
        try std.testing.expectError(error.InvalidGeneratorConfig, appleGenerationRequestAlloc(a, cfg, &messages));
        const config_json = try std.fmt.allocPrint(a, "{{\"provider\":\"apple\",\"max_tokens\":{d}}}", .{budget});
        defer a.free(config_json);
        try std.testing.expectError(error.InvalidGeneratorConfig, parseConfigFromSlice(a, config_json));
    }
    for ([_]i64{ 1, apple_max_tokens }) |budget| {
        cfg.max_tokens = budget;
        const request = try appleGenerationRequestAlloc(a, cfg, &messages);
        defer a.free(request);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, request, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(budget, parsed.value.object.get("max_tokens").?.integer);
    }
}

test "Apple generation configuration is local and rejects unsupported options" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc, "{\"provider\":\"apple\"}");
    defer cfg.deinit(alloc);
    try std.testing.expectEqualStrings("", cfg.model);
    try std.testing.expectEqualStrings("", cfg.url);
    try std.testing.expect(!cfg.provider.supportsTools());
    try std.testing.expectError(error.UnsupportedAppleGenerationOptions, parseConfigFromSlice(alloc, "{\"provider\":\"apple\",\"model\":\"system\"}"));
    try std.testing.expectError(error.UnsupportedAppleGenerationOptions, parseConfigFromSlice(alloc, "{\"provider\":\"apple\",\"model\":\"\"}"));
    const serialized = try stringifyConfigAlloc(alloc, cfg);
    defer alloc.free(serialized);
    try std.testing.expect(std.mem.indexOf(u8, serialized, "\"model\"") == null);
    cfg.top_p = 0.9;
    try std.testing.expectError(error.UnsupportedAppleGenerationOptions, cfg.validate());
    cfg.top_p = null;
    try std.testing.expectError(error.UnsupportedAppleGenerationOptions, generateApple(alloc, cfg, &.{.{ .role = .assistant, .content = .{ .text = "bad history" } }}, 1024, .{}));
}

test "Apple generation reports readiness or generates bounded text" {
    if (!apple_native.enabled) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const status_json = try apple_native.invoke(alloc, .availability, "{}", &.{}, 65536, .{ .timeout_ms = 10_000 });
    defer alloc.free(status_json);
    const status = try std.json.parseFromSlice(struct { generation_status: i32 }, alloc, status_json, .{ .ignore_unknown_fields = true });
    defer status.deinit();
    const cfg = GeneratorConfig{ .provider = .apple, .model = "", .url = "", .max_tokens = 32 };
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "Reply with the word ready." } }};
    if (status.value.generation_status == 4) {
        try std.testing.expectError(error.AppleModelNotReady, generateApple(alloc, cfg, &messages, 1024, .{}));
        return;
    }
    if (status.value.generation_status != 0) return error.SkipZigTest;
    var result = try generateApple(alloc, cfg, &messages, 1024, .{ .timeout_ms = 60_000 });
    defer result.deinit();
    try std.testing.expect(result.content.len > 0 and result.content.len <= 1024);
    try std.testing.expect(result.finish_reason == .stop);
    var history_result = try generateApple(alloc, cfg, &.{
        .{ .role = .system, .content = .{ .text = "Answer the user's question in one word." } },
        .{ .role = .user, .content = .{ .text = "Remember the word pear." } },
        .{ .role = .assistant, .content = .{ .text = "I'll remember pear." } },
        .{ .role = .user, .content = .{ .text = "Which word did I ask you to remember?" } },
    }, 1024, .{ .timeout_ms = 60_000 });
    defer history_result.deinit();
    try std.testing.expect(std.ascii.findIgnoreCase(history_result.content, "pear") != null);
    try std.testing.expectError(error.InferenceOutputIncomplete, generateApple(alloc, cfg, &messages, 1, .{ .timeout_ms = 60_000 }));
    var tiny = cfg;
    tiny.max_tokens = 1;
    try std.testing.expectError(error.InferenceOutputIncomplete, generateApple(alloc, tiny, &.{.{ .role = .user, .content = .{ .text = "Return exactly these five words: alpha beta gamma delta epsilon." } }}, 1024, .{ .timeout_ms = 60_000 }));
}

test "Apple generation cancellation and disabled provider" {
    const alloc = std.testing.allocator;
    const cfg = GeneratorConfig{ .provider = .apple, .model = "", .url = "" };
    const cancelled = std.atomic.Value(bool).init(true);
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "Hello" } }};
    try std.testing.expectError(if (apple_native.enabled) error.Cancelled else error.AppleIntelligenceProviderUnavailable, generateApple(alloc, cfg, &messages, 1024, .{ .cancellation = apple_native.CancellationToken.fromAtomic(&cancelled) }));
}

pub const Provider = enum {
    gemini,
    vertex,
    bedrock,
    anthropic,
    openai,
    chatgpt,
    openrouter,
    trustedrouter,
    cloudflare,
    ollama,
    antfly,
    apple,
    mock,

    /// Adapter capability; the selected model must also support function calling.
    pub fn supportsTools(self: Provider) bool {
        return switch (self) {
            .cloudflare, .antfly, .openai, .chatgpt, .openrouter, .trustedrouter, .ollama, .gemini, .vertex, .bedrock, .anthropic => true,
            .mock, .apple => false,
        };
    }

    /// Providers with an official Chat Completions surface. Preserve their
    /// complete wire responses, including streaming and opaque tool metadata.
    pub fn usesChatCompletionsProtocol(self: Provider) bool {
        return switch (self) {
            .cloudflare, .openai, .openrouter, .trustedrouter, .ollama, .antfly, .gemini, .vertex => true,
            .bedrock, .anthropic, .chatgpt, .apple, .mock => false,
        };
    }

    pub fn supportsStreamingChat(self: Provider) bool {
        return self.usesChatCompletionsProtocol() or self == .bedrock or self == .anthropic;
    }

    pub fn validate(self: Provider) !void {
        _ = self;
    }
};

/// Antfly safety cap for generation requests that omit an explicit limit.
/// This is intentionally not provider parity: OpenAI leaves the response cap
/// optional, and Ollama's native num_predict default is unbounded.
pub const default_max_tokens: i64 = 256;
// Match the public GenerateRequest integer range at the native provider boundary.
pub const apple_max_tokens: i64 = std.math.maxInt(i32);

pub const OpenAIReasoningEffort = openapi.OpenAIReasoningEffort;

pub const openai_default_url = "https://api.openai.com/v1";
pub const vertex_default_url = "https://aiplatform.googleapis.com/v1";
pub const anthropic_default_url = "https://api.anthropic.com/v1";
pub const gemini_default_url = "https://generativelanguage.googleapis.com/v1beta";
pub const ollama_default_url = "http://127.0.0.1:11434/v1";

pub const OpenAIConfig = struct {
    model: []const u8,
    url: []const u8 = openai_default_url,
    api_key: ?[]const u8 = null,
};

pub fn defaultUrl(provider: Provider) []const u8 {
    return switch (provider) {
        .cloudflare => "",
        .openai => openai_default_url,
        .openrouter => openrouter_default_url,
        .trustedrouter => trustedrouter_default_url,
        .ollama => ollama_default_url,
        .gemini => gemini_default_url,
        .anthropic => anthropic_default_url,
        .vertex => vertex_default_url,
        // Antfly's empty URL selects embedded inference when available.
        .antfly, .mock, .apple, .chatgpt, .bedrock => "",
    };
}

pub const openrouter_default_url = "https://openrouter.ai/api/v1";
pub const trustedrouter_default_url = "https://api.trustedrouter.com/v1";

pub const OllamaConfig = struct {
    model: []const u8,
    url: []const u8 = ollama_default_url,
};

pub const AntflyConfig = struct {
    model: []const u8,
    url: []const u8 = "",
};

pub const GeneratorConfig = struct {
    account_id: ?[]const u8 = null,
    gateway_id: ?[]const u8 = null,
    /// Conservative per-image token reservation from public generator
    /// configuration or supplied by the request-owned decision adapter.
    image_input_token_bound: ?u64 = null,
    rate_limit: ?openapi.RateLimitConfig = null,
    provider: Provider,
    model: []const u8,
    url: []const u8,
    connection_id: ?[]const u8 = null,
    api_key: ?[]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    location: ?[]const u8 = null,
    region: ?[]const u8 = null,
    workspace_id: ?[]const u8 = null,
    credentials_path: ?[]const u8 = null,
    tools_json: ?[]const u8 = null,
    tool_choice_json: ?[]const u8 = null,
    response_format_json: ?[]const u8 = null,
    logprobs: bool = false,
    max_tokens: i64 = default_max_tokens,
    max_completion_tokens: ?i64 = null,
    reasoning_effort: ?OpenAIReasoningEffort = null,
    temperature: ?f32 = null,
    top_p: ?f32 = null,
    top_k: ?i64 = null,
    frequency_penalty: ?f32 = null,
    presence_penalty: ?f32 = null,

    pub fn usesChatCompletionsProtocol(self: GeneratorConfig) bool {
        // Google's native top-k option has no documented Chat Completions
        // equivalent. Keep existing completed native configurations intact.
        return self.provider.usesChatCompletionsProtocol() and
            !((self.provider == .gemini or self.provider == .vertex) and self.top_k != null);
    }

    pub fn supportsStreamingChat(self: GeneratorConfig) bool {
        return self.usesChatCompletionsProtocol() or self.provider == .bedrock or self.provider == .anthropic;
    }

    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !GeneratorConfig {
        const value = try std.json.innerParse(std.json.Value, alloc, source, options);
        return parseConfigFromValue(alloc, value) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.UnexpectedToken;
    }

    pub fn jsonParseFromValue(alloc: std.mem.Allocator, value: std.json.Value, _: std.json.ParseOptions) !GeneratorConfig {
        return parseConfigFromValue(alloc, value) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.UnexpectedToken;
    }

    pub fn jsonStringify(self: GeneratorConfig, writer: anytype) !void {
        try writer.write(openApiFromConfig(self));
    }

    pub fn clone(self: GeneratorConfig, alloc: std.mem.Allocator) !GeneratorConfig {
        var result = self;
        inline for (@typeInfo(GeneratorConfig).@"struct".field_names, @typeInfo(GeneratorConfig).@"struct".field_types) |name, T| {
            if (T == []const u8) @field(result, name) = "";
            if (T == ?[]const u8) @field(result, name) = null;
        }
        errdefer result.deinit(alloc);
        inline for (@typeInfo(GeneratorConfig).@"struct".field_names, @typeInfo(GeneratorConfig).@"struct".field_types) |name, T| {
            if (T == []const u8) {
                if (@field(self, name).len > 0) @field(result, name) = try alloc.dupe(u8, @field(self, name));
            }
            if (T == ?[]const u8) if (@field(self, name)) |value| {
                @field(result, name) = try alloc.dupe(u8, value);
            };
        }
        return result;
    }

    pub fn deinit(self: *GeneratorConfig, alloc: std.mem.Allocator) void {
        if (self.account_id) |v| alloc.free(v);
        if (self.gateway_id) |v| alloc.free(v);
        if (self.model.len > 0) alloc.free(self.model);
        if (self.url.len > 0) alloc.free(self.url);
        if (self.connection_id) |id| alloc.free(id);
        if (self.api_key) |api_key| alloc.free(api_key);
        if (self.capability_token) |token| alloc.free(@constCast(token));
        if (self.capability_revision) |revision| alloc.free(@constCast(revision));
        if (self.project_id) |value| alloc.free(value);
        if (self.location) |value| alloc.free(value);
        if (self.region) |value| alloc.free(value);
        if (self.workspace_id) |value| alloc.free(value);
        if (self.credentials_path) |value| alloc.free(value);
        if (self.tools_json) |value| alloc.free(value);
        if (self.tool_choice_json) |value| alloc.free(value);
        if (self.response_format_json) |value| alloc.free(value);
        self.* = undefined;
    }

    pub fn fromOpenAI(cfg: OpenAIConfig) GeneratorConfig {
        return .{
            .provider = .openai,
            .model = cfg.model,
            .url = cfg.url,
            .api_key = cfg.api_key,
        };
    }

    pub fn fromOllama(cfg: OllamaConfig) GeneratorConfig {
        return .{
            .provider = .ollama,
            .model = cfg.model,
            .url = cfg.url,
        };
    }

    pub fn fromAntfly(cfg: AntflyConfig) GeneratorConfig {
        return .{
            .provider = .antfly,
            .model = cfg.model,
            .url = cfg.url,
        };
    }

    pub fn validate(self: GeneratorConfig) !void {
        if (self.provider == .cloudflare) {
            if (std.mem.startsWith(u8, self.model, "connections/")) {
                if (self.url.len != 0 or self.account_id != null or self.gateway_id != null or self.api_key != null) return error.InvalidCloudflareConfig;
            } else {
                try cloudflare.validateModelRoute(self.model, self.account_id, self.gateway_id);
            }
        } else if (self.account_id != null or self.gateway_id != null) return error.InvalidCloudflareConfig;
        try self.provider.validate();
        if (self.provider == .chatgpt) {
            if (self.rate_limit != null) return error.ChatGPTUnsupportedRateLimit;
            if ((self.connection_id orelse return error.InvalidGeneratorConfig).len == 0 or
                self.url.len != 0 or self.api_key != null or self.capability_token != null or
                self.project_id != null or self.credentials_path != null or self.location != null or
                self.max_tokens != default_max_tokens or self.max_completion_tokens != null or
                self.temperature != null or self.top_p != null or self.top_k != null or
                self.frequency_penalty != null or self.presence_penalty != null)
                return error.InvalidGeneratorConfig;
        } else if (self.connection_id != null) return error.InvalidGeneratorConfig;
        if (self.model.len == 0 and self.provider != .mock and self.provider != .apple) return error.InvalidGeneratorConfig;
        if (self.url.len == 0 and !std.mem.startsWith(u8, self.model, "connections/") and self.provider != .mock and self.provider != .antfly and self.provider != .apple and self.provider != .vertex and self.provider != .gemini and self.provider != .chatgpt and self.provider != .bedrock and self.provider != .anthropic) return error.InvalidGeneratorConfig;
        if (self.workspace_id != null and self.provider != .anthropic) return error.InvalidGeneratorConfig;
        if (self.provider == .anthropic) {
            if (self.frequency_penalty != null or self.presence_penalty != null or self.logprobs) return error.UnsupportedInferenceFeature;
            if (self.temperature) |value| if (value > 1) return error.InvalidGeneratorConfig;
        }
        if (self.provider == .bedrock) {
            if (self.top_k != null or self.frequency_penalty != null or self.presence_penalty != null or self.logprobs) return error.UnsupportedBedrockGenerationOptions;
            if (self.temperature) |value| if (value > 1) return error.InvalidGeneratorConfig;
            if (self.region) |value| if (value.len == 0) return error.InvalidGeneratorConfig;
        } else if (self.region != null) return error.InvalidGeneratorConfig;
        if (self.provider == .apple) {
            if (self.max_tokens <= 0 or self.max_tokens > apple_max_tokens) return error.InvalidGeneratorConfig;
            if (self.model.len > 0 or self.url.len > 0 or self.api_key != null or
                self.capability_token != null or self.capability_revision != null or self.project_id != null or
                self.location != null or self.credentials_path != null or self.tools_json != null or self.tool_choice_json != null or
                self.rate_limit != null or self.top_p != null or self.top_k != null or self.frequency_penalty != null or self.presence_penalty != null)
                return error.UnsupportedAppleGenerationOptions;
        }
        if (self.image_input_token_bound) |bound| if (bound == 0 or bound > std.math.maxInt(i64)) return error.InvalidGeneratorConfig;
        if (self.max_tokens <= 0) return error.InvalidGeneratorConfig;
        if (self.max_completion_tokens) |limit| if (limit <= 0) return error.InvalidGeneratorConfig;
        if (self.provider != .openai and self.provider != .chatgpt and self.max_completion_tokens != null) return error.InvalidGeneratorConfig;
        if (self.provider != .openai and self.provider != .chatgpt and self.provider != .ollama and self.reasoning_effort != null) return error.InvalidGeneratorConfig;
        if (self.temperature) |value| if (value < 0 or value > 2) return error.InvalidGeneratorConfig;
        if (self.top_p) |value| if (value < 0 or value > 1) return error.InvalidGeneratorConfig;
        if (self.top_k) |value| if (value <= 0) return error.InvalidGeneratorConfig;
        if (self.frequency_penalty) |value| if (value < -2 or value > 2) return error.InvalidGeneratorConfig;
        if (self.presence_penalty) |value| if (value < -2 or value > 2) return error.InvalidGeneratorConfig;
    }

    /// Budget charged to provider quotas, including reasoning when configured.
    pub fn outputTokenBudget(self: GeneratorConfig) i64 {
        return self.max_completion_tokens orelse self.max_tokens;
    }

    pub fn getModel(self: GeneratorConfig) []const u8 {
        return self.model;
    }
};

pub const RetryConfig = struct {
    max_attempts: u32 = 1,
    initial_backoff_ms: u32 = 1000,
    backoff_multiplier: f32 = 2.0,
    max_backoff_ms: u32 = 30_000,

    pub fn validate(self: RetryConfig) !void {
        if (self.max_attempts == 0) return error.InvalidRetryConfig;
        if (self.initial_backoff_ms == 0 and self.max_attempts > 1) return error.InvalidRetryConfig;
        if (!std.math.isFinite(self.backoff_multiplier) or self.backoff_multiplier < 1.0) return error.InvalidRetryConfig;
        if (self.max_backoff_ms < self.initial_backoff_ms) return error.InvalidRetryConfig;
    }
};

pub const ChainCondition = enum {
    always,
    on_error,
    on_timeout,
    on_rate_limit,
};

pub const ChainLink = struct {
    generator: GeneratorConfig,
    condition: ?ChainCondition = null,
    retry: ?RetryConfig = null,

    pub fn clone(self: ChainLink, alloc: std.mem.Allocator) !ChainLink {
        return .{
            .generator = try self.generator.clone(alloc),
            .condition = self.condition,
            .retry = self.retry,
        };
    }

    pub fn deinit(self: *ChainLink, alloc: std.mem.Allocator) void {
        self.generator.deinit(alloc);
        self.* = undefined;
    }

    pub fn validate(self: ChainLink) !void {
        try self.generator.validate();
        if (self.retry) |retry| try retry.validate();
    }
};

pub fn parseConfigFromSlice(alloc: std.mem.Allocator, raw: []const u8) !GeneratorConfig {
    const parsed = try json.parseFromSlice(openapi.GeneratorConfig, alloc, raw, .{});
    defer parsed.deinit();
    return try configFromOpenApi(alloc, parsed.value);
}

pub fn parseConfigFromValue(alloc: std.mem.Allocator, value: json.Value) !GeneratorConfig {
    const parsed = try json.parseFromValue(openapi.GeneratorConfig, alloc, value, .{});
    defer parsed.deinit();
    return try configFromOpenApi(alloc, parsed.value);
}

pub fn stringifyConfigAlloc(alloc: std.mem.Allocator, cfg: GeneratorConfig) ![]u8 {
    try cfg.validate();
    return try json.Stringify.valueAlloc(alloc, openApiFromConfig(cfg), .{});
}

pub fn parseChainLinkFromSlice(alloc: std.mem.Allocator, raw: []const u8) !ChainLink {
    const parsed = try json.parseFromSlice(openapi.ChainLink, alloc, raw, .{});
    defer parsed.deinit();
    return try chainLinkFromOpenApi(alloc, parsed.value);
}

pub fn parseRetryConfigFromValue(alloc: std.mem.Allocator, value: json.Value) !RetryConfig {
    const parsed = try json.parseFromValue(openapi.RetryConfig, alloc, value, .{});
    defer parsed.deinit();
    return (try retryConfigFromOpenApi(parsed.value)) orelse error.InvalidRetryConfig;
}

pub fn stringifyChainLinkAlloc(alloc: std.mem.Allocator, link: ChainLink) ![]u8 {
    try link.validate();
    return try json.Stringify.valueAlloc(alloc, openApiFromChainLink(link), .{});
}

pub fn configFromOpenApi(alloc: std.mem.Allocator, generated: openapi.GeneratorConfig) !GeneratorConfig {
    const provider = try providerFromOpenApi(generated.provider);
    const qualified = if (generated.model) |model| std.mem.startsWith(u8, model, "connections/") else false;
    if (provider == .cloudflare and !qualified) {
        try cloudflare.identifier(generated.account_id orelse return error.InvalidCloudflareConfig);
        try cloudflare.modelId(generated.model orelse return error.InvalidGeneratorConfig);
        if (generated.gateway_id) |id| try cloudflare.identifier(id);
    }
    if (provider == .chatgpt and (generated.max_tokens != null or generated.max_completion_tokens != null or generated.api_url != null)) return error.InvalidGeneratorConfig;
    if (provider == .apple and generated.model != null) return error.UnsupportedAppleGenerationOptions;
    if (generated.max_tokens != null and generated.max_completion_tokens != null) return error.InvalidGeneratorConfig;
    const cloudflare_url = if (provider == .cloudflare and !qualified) try cloudflare.baseUrl(alloc, generated.account_id, generated.url) else null;
    defer if (cloudflare_url) |url| alloc.free(url);
    const cfg = GeneratorConfig{
        .rate_limit = generated.rate_limit,
        .image_input_token_bound = if (generated.max_image_input_tokens) |bound| std.math.cast(u64, bound) orelse return error.InvalidGeneratorConfig else null,
        .provider = provider,
        .account_id = if (generated.account_id) |v| v else null,
        .gateway_id = if (generated.gateway_id) |v| v else null,
        .model = if (generated.model) |model| model else "",
        .url = if (cloudflare_url) |url|
            url
        else if (generated.url) |url|
            url
        else if (generated.api_url) |api_url|
            api_url
        else if (generated.model) |model|
            if (std.mem.startsWith(u8, model, "connections/")) "" else defaultUrl(provider)
        else
            defaultUrl(provider),
        .connection_id = if (generated.connection_id) |id| id else null,
        .api_key = if (generated.api_key) |api_key| api_key else null,
        .project_id = if (generated.project_id) |project_id| project_id else null,
        .location = if (generated.location) |location| location else null,
        .region = if (generated.region) |region| region else null,
        .workspace_id = if (generated.workspace_id) |workspace| workspace else null,
        .credentials_path = if (generated.credentials_path) |credentials_path| credentials_path else null,
        .max_tokens = generated.max_tokens orelse default_max_tokens,
        .max_completion_tokens = generated.max_completion_tokens,
        .reasoning_effort = generated.reasoning_effort,
        .temperature = generated.temperature,
        .top_p = generated.top_p,
        .top_k = generated.top_k,
        .frequency_penalty = generated.frequency_penalty,
        .presence_penalty = generated.presence_penalty,
    };
    try cfg.validate();
    return cfg.clone(alloc);
}

pub fn openApiFromConfig(cfg: GeneratorConfig) openapi.GeneratorConfig {
    return .{
        .rate_limit = cfg.rate_limit,
        .account_id = cfg.account_id,
        .gateway_id = cfg.gateway_id,
        .max_image_input_tokens = if (cfg.image_input_token_bound) |bound| std.math.cast(i64, bound) else null,
        .provider = providerToOpenApi(cfg.provider),
        .model = if (cfg.model.len > 0) cfg.model else null,
        .url = switch (cfg.provider) {
            .cloudflare, .openai, .openrouter, .trustedrouter, .ollama, .gemini, .vertex, .bedrock, .anthropic, .mock => if (cfg.url.len > 0) cfg.url else null,
            .antfly, .chatgpt, .apple => null,
        },
        .api_url = switch (cfg.provider) {
            .antfly => if (cfg.url.len > 0) cfg.url else null,
            else => null,
        },
        .connection_id = cfg.connection_id,
        .api_key = cfg.api_key,
        .project_id = cfg.project_id,
        .location = cfg.location,
        .region = cfg.region,
        .workspace_id = cfg.workspace_id,
        .credentials_path = cfg.credentials_path,
        .max_tokens = if (cfg.provider != .chatgpt and cfg.max_completion_tokens == null) cfg.max_tokens else null,
        .max_completion_tokens = cfg.max_completion_tokens,
        .reasoning_effort = cfg.reasoning_effort,
        .temperature = cfg.temperature,
        .top_p = cfg.top_p,
        .top_k = cfg.top_k,
        .frequency_penalty = cfg.frequency_penalty,
        .presence_penalty = cfg.presence_penalty,
    };
}

pub fn retryConfigFromOpenApi(generated: ?openapi.RetryConfig) !?RetryConfig {
    if (generated == null) return null;
    return .{
        .max_attempts = if (generated.?.max_attempts) |max_attempts|
            std.math.cast(u32, max_attempts) orelse return error.InvalidRetryConfig
        else
            3,
        .initial_backoff_ms = if (generated.?.initial_backoff_ms) |initial_backoff_ms|
            std.math.cast(u32, initial_backoff_ms) orelse return error.InvalidRetryConfig
        else
            1000,
        .backoff_multiplier = if (generated.?.backoff_multiplier) |backoff_multiplier| backoff_multiplier else 2.0,
        .max_backoff_ms = if (generated.?.max_backoff_ms) |max_backoff_ms|
            std.math.cast(u32, max_backoff_ms) orelse return error.InvalidRetryConfig
        else
            30_000,
    };
}

pub fn openApiFromRetryConfig(retry: ?RetryConfig) ?openapi.RetryConfig {
    if (retry == null) return null;
    return .{
        .max_attempts = retry.?.max_attempts,
        .initial_backoff_ms = retry.?.initial_backoff_ms,
        .backoff_multiplier = retry.?.backoff_multiplier,
        .max_backoff_ms = retry.?.max_backoff_ms,
    };
}

pub fn chainLinkFromOpenApi(alloc: std.mem.Allocator, generated: openapi.ChainLink) !ChainLink {
    var link = ChainLink{
        .generator = try configFromOpenApi(alloc, generated.generator),
        .condition = if (generated.condition) |condition| try chainConditionFromOpenApi(condition) else null,
        .retry = try retryConfigFromOpenApi(generated.retry),
    };
    errdefer link.deinit(alloc);
    try link.validate();
    return link;
}

pub fn openApiFromChainLink(link: ChainLink) openapi.ChainLink {
    return .{
        .generator = openApiFromConfig(link.generator),
        .retry = openApiFromRetryConfig(link.retry),
        .condition = if (link.condition) |condition| chainConditionToOpenApi(condition) else null,
    };
}

var default_chain: ?[]const ChainLink = null;

pub fn resolveGeneratorOrChain(
    alloc: std.mem.Allocator,
    generator: ?GeneratorConfig,
    chain: []const ChainLink,
) ![]ChainLink {
    if (chain.len > 0) {
        for (chain) |link| if (link.generator.provider == .chatgpt and (chain.len != 1 or link.retry != null)) return error.ChatGPTBillingFallbackForbidden;
        return try cloneChainAlloc(alloc, chain);
    }
    if (generator) |cfg| {
        var out = try alloc.alloc(ChainLink, 1);
        errdefer alloc.free(out);
        out[0] = .{ .generator = try cfg.clone(alloc) };
        return out;
    }
    return try alloc.alloc(ChainLink, 0);
}

pub fn setDefaultChain(alloc: std.mem.Allocator, chain: []const ChainLink) !void {
    if (default_chain) |existing| {
        deinitChainAlloc(alloc, existing);
    }
    default_chain = try cloneChainAlloc(alloc, chain);
}

pub fn getDefaultChain(alloc: std.mem.Allocator) ![]ChainLink {
    const chain = default_chain orelse return try alloc.alloc(ChainLink, 0);
    return try cloneChainAlloc(alloc, chain);
}

/// Rich generation retains the validated wire options and genuine stream
/// callbacks. Completed-only adapters leave this entrypoint absent explicitly.
pub const ChatRequest = struct {
    pub const Operation = enum { chat_completions, generate };
    messages: []const ChatMessage,
    body_json: []const u8,
    /// Preserve the public operation for Antfly hops; vendor adapters continue
    /// using their chat endpoint for the common subset.
    operation: Operation = .chat_completions,
    stream: ?ChatStream = null,
};
pub const ChatStream = struct {
    context: *anyopaque,
    start: *const fn (*anyopaque, u16, []const u8, ?[]const u8, ?[]const u8) anyerror!void,
    write: *const fn (*anyopaque, []const u8) anyerror!void,
    close: *const fn (*anyopaque) anyerror!void,
};
/// Emit one completion event without retaining earlier stream data. Decoders
/// validate their native lifecycle before closing the public stream.
pub fn writeChatStreamChunk(a: std.mem.Allocator, sink: ChatStream, started: *bool, request_id: ?[]const u8, value: anytype) !void {
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{ .emit_null_optional_fields = false });
    defer a.free(bytes);
    if (!started.*) {
        try sink.start(sink.context, 200, "text/event-stream", null, request_id);
        started.* = true;
    }
    try sink.write(sink.context, "data: ");
    try sink.write(sink.context, bytes);
    try sink.write(sink.context, "\n\n");
}

pub const ChatResponse = struct {
    allocator: std.mem.Allocator,
    status: u16,
    body: []u8,
    content_type: ?[]u8 = null,
    retry_after: ?[]u8 = null,
    request_id: ?[]u8 = null,
    pub fn deinit(self: *ChatResponse) void {
        self.allocator.free(self.body);
        if (self.content_type) |value| self.allocator.free(value);
        if (self.retry_after) |value| self.allocator.free(value);
        if (self.request_id) |value| self.allocator.free(value);
    }
};

pub const Generator = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        generate: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, messages: []const ChatMessage) anyerror!GenerateResult,
        deinit: ?*const fn (ptr: *anyopaque) void = null,
        chat: ?*const fn (*anyopaque, std.mem.Allocator, ChatRequest) anyerror!ChatResponse = null,
    };

    pub fn chat(self: Generator, alloc: std.mem.Allocator, request: ChatRequest) !ChatResponse {
        return (self.vtable.chat orelse return error.UnsupportedInferenceFeature)(self.ptr, alloc, request);
    }

    pub fn generate(self: Generator, alloc: std.mem.Allocator, model: []const u8, messages: []const ChatMessage) !GenerateResult {
        return try self.vtable.generate(self.ptr, alloc, model, messages);
    }

    pub fn deinit(self: Generator) void {
        if (self.vtable.deinit) |deinit_fn| deinit_fn(self.ptr);
    }
};

pub const GeneratorFactory = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        create: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, cfg: GeneratorConfig) anyerror!Generator,
    };

    pub fn create(self: GeneratorFactory, alloc: std.mem.Allocator, cfg: GeneratorConfig) !Generator {
        return try self.vtable.create(self.ptr, alloc, cfg);
    }
};

pub fn executeChain(
    alloc: std.mem.Allocator,
    chain: []const ChainLink,
    factory: GeneratorFactory,
    messages: []const ChatMessage,
) !GenerateResult {
    return executeChainInternal(alloc, null, chain, factory, messages, .{});
}

/// Executes retry backoff through a caller-owned runtime. Production and VOPR
/// callers should use this entry point so time, cancellation, and scheduling
/// remain part of the same `std.Io` history.
pub fn executeChainWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    chain: []const ChainLink,
    factory: GeneratorFactory,
    messages: []const ChatMessage,
) !GenerateResult {
    return executeChainInternal(alloc, io, chain, factory, messages, .{});
}

pub const ChainControl = struct {
    context: ?*const anyopaque = null,
    check_fn: ?*const fn (*const anyopaque) anyerror!void = null,
    pub fn check(self: ChainControl) !void {
        if (self.check_fn) |callback| try callback(self.context.?);
    }
};

pub fn executeChainWithControl(alloc: std.mem.Allocator, io: std.Io, chain: []const ChainLink, factory: GeneratorFactory, messages: []const ChatMessage, control: ChainControl) !GenerateResult {
    return executeChainInternal(alloc, io, chain, factory, messages, control);
}

fn executeChainInternal(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    chain: []const ChainLink,
    factory: GeneratorFactory,
    messages: []const ChatMessage,
    control: ChainControl,
) !GenerateResult {
    if (chain.len == 0 or chain.len > 8) return error.EmptyGeneratorChain;
    for (chain) |link| try link.validate();
    var remaining: u8 = 8;
    for (chain) |link| if (link.generator.provider == .chatgpt and (chain.len != 1 or link.retry != null)) return error.ChatGPTBillingFallbackForbidden;

    var last_err: anyerror = error.EmptyGeneratorChain;
    for (chain, 0..) |link, i| {
        try control.check();
        var generator = factory.create(alloc, link.generator) catch |err| {
            last_err = err;
            if (i + 1 < chain.len and fallbackAllowed(link.condition, err)) continue;
            return err;
        };
        defer generator.deinit();

        const result = executeWithRetry(alloc, io, generator, link.generator.model, messages, link.retry, link.condition, &remaining, control) catch |err| {
            last_err = err;
            if (i + 1 < chain.len and fallbackAllowed(link.condition, err)) continue;
            return err;
        };
        return result;
    }
    return last_err;
}

fn executeWithRetry(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    generator: Generator,
    model: []const u8,
    messages: []const ChatMessage,
    retry_cfg: ?RetryConfig,
    condition: ?ChainCondition,
    remaining: *u8,
    control: ChainControl,
) !GenerateResult {
    const retry = retry_cfg orelse RetryConfig{};
    try retry.validate();

    var attempt: u32 = 0;
    var backoff_ms = retry.initial_backoff_ms;
    while (true) : (attempt += 1) {
        try control.check();
        if (remaining.* == 0) return error.AttemptLimitExceeded;
        remaining.* -= 1;
        const result = generator.generate(alloc, model, messages) catch |err| {
            if (attempt + 1 >= retry.max_attempts or !(fallbackAllowed(.on_error, err) or (condition == .on_timeout and isTimeoutError(err)))) return err;
            if (backoff_ms > 0) {
                var wait_ms = backoff_ms;
                while (wait_ms > 0) {
                    try control.check();
                    const slice_ms = @min(@as(u32, 50), wait_ms);
                    if (io) |runtime_io| try runtime_io.sleep(.fromMilliseconds(slice_ms), .awake) else sleepMs(slice_ms);
                    wait_ms -= slice_ms;
                }
            }
            backoff_ms = if (backoff_ms == 0)
                retry.max_backoff_ms
            else
                @as(u32, @intFromFloat(@min(
                    @as(f32, @floatFromInt(retry.max_backoff_ms)),
                    @as(f32, @floatFromInt(backoff_ms)) * retry.backoff_multiplier,
                )));
            continue;
        };
        return result;
    }
}

fn sleepMs(ms: u32) void {
    var req = std.posix.timespec{
        .sec = @intCast(ms / std.time.ms_per_s),
        .nsec = @intCast((ms % std.time.ms_per_s) * std.time.ns_per_ms),
    };
    while (true) {
        const err = std.posix.errno(std.posix.system.nanosleep(&req, &req));
        switch (err) {
            .SUCCESS => return,
            .INTR => continue,
            else => return,
        }
    }
}

/// Preserve remote vendor HTTP failures for both typed generation and gateway
/// chains. Native Antfly responses use localGenerationStatusError instead:
/// their response bodies distinguish capacity from permanent model failures.
/// Call only for unsuccessful HTTP responses; successful response decoding
/// failures must remain terminal.
pub fn remoteGenerationStatusError(status: u16) anyerror {
    return switch (status) {
        429 => error.RateLimit,
        502, 503 => error.ServiceUnavailable,
        504 => error.Timeout,
        else => error.GenerateRequestFailed,
    };
}

pub fn fallbackAllowed(condition: ?ChainCondition, err: anyerror) bool {
    const policy = condition orelse return false;
    const rate_limited = isRateLimitError(err) or err == error.InferenceUpstreamRateLimited;
    const unavailable = err == error.ServiceUnavailable or err == error.InferenceUpstreamUnavailable;
    return switch (policy) {
        .always, .on_error => rate_limited or unavailable,
        .on_timeout => isTimeoutError(err),
        .on_rate_limit => rate_limited,
    };
}

fn isTimeoutError(err: anyerror) bool {
    return err == error.Timeout or err == error.DeadlineExceeded;
}

fn isRateLimitError(err: anyerror) bool {
    return err == error.RateLimit or err == error.TooManyRequests;
}

fn cloneChainAlloc(alloc: std.mem.Allocator, chain: []const ChainLink) ![]ChainLink {
    const owned = try alloc.alloc(ChainLink, chain.len);
    var cloned_len: usize = 0;
    errdefer {
        for (owned[0..cloned_len]) |*link| link.deinit(alloc);
        alloc.free(owned);
    }

    for (chain, 0..) |link, i| {
        owned[i] = try link.clone(alloc);
        cloned_len = i + 1;
    }
    return owned;
}

fn deinitChainAlloc(alloc: std.mem.Allocator, chain: []ChainLink) void {
    for (chain) |*link| link.deinit(alloc);
    alloc.free(chain);
}

fn providerFromOpenApi(provider: ?[]const u8) !Provider {
    const name = provider orelse return error.InvalidGeneratorConfig;
    if (std.mem.eql(u8, name, "gemini")) return .gemini;
    if (std.mem.eql(u8, name, "vertex")) return .vertex;
    if (std.mem.eql(u8, name, "bedrock")) return .bedrock;
    if (std.mem.eql(u8, name, "anthropic")) return .anthropic;
    if (std.mem.eql(u8, name, "cloudflare")) return .cloudflare;
    if (std.mem.eql(u8, name, "openai")) return .openai;
    if (std.mem.eql(u8, name, "chatgpt")) return .chatgpt;
    if (std.mem.eql(u8, name, "openrouter")) return .openrouter;
    if (std.mem.eql(u8, name, "trustedrouter")) return .trustedrouter;
    if (std.mem.eql(u8, name, "ollama")) return .ollama;
    if (std.mem.eql(u8, name, "antfly")) return .antfly;
    if (std.mem.eql(u8, name, "apple")) return .apple;
    return error.UnsupportedGeneratorProvider;
}

fn providerToOpenApi(provider: Provider) []const u8 {
    return @tagName(provider);
}

fn chainConditionFromOpenApi(condition: openapi.ChainCondition) !ChainCondition {
    return switch (condition) {
        .always => .always,
        .on_error => .on_error,
        .on_timeout => .on_timeout,
        .on_rate_limit => .on_rate_limit,
    };
}

fn chainConditionToOpenApi(condition: ChainCondition) openapi.ChainCondition {
    return switch (condition) {
        .always => .always,
        .on_error => .on_error,
        .on_timeout => .on_timeout,
        .on_rate_limit => .on_rate_limit,
    };
}

test "generator config round trips through generating openapi types" {
    const alloc = std.testing.allocator;
    const raw =
        \\{"provider":"antfly","model":"ggml-org/gemma-4-E4B-it-GGUF","api_url":"http://localhost:8082"}
    ;
    var cfg = try parseConfigFromSlice(alloc, raw);
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(.antfly, cfg.provider);
    try std.testing.expectEqualStrings("http://localhost:8082", cfg.url);
    try std.testing.expectEqual(default_max_tokens, cfg.max_tokens);

    const encoded = try stringifyConfigAlloc(alloc, cfg);
    defer alloc.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"max_tokens\":256") != null);
    var reparsed = try parseConfigFromSlice(alloc, encoded);
    defer reparsed.deinit(alloc);
    try std.testing.expectEqual(.antfly, reparsed.provider);
    try std.testing.expectEqual(default_max_tokens, reparsed.max_tokens);
}

test "generator config preserves explicit max_tokens" {
    const alloc = std.testing.allocator;
    const raw =
        \\{"provider":"openai","model":"gpt-4.1","url":"https://api.openai.com/v1","max_tokens":128}
    ;
    var cfg = try parseConfigFromSlice(alloc, raw);
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(@as(i64, 128), cfg.max_tokens);

    const invalid =
        \\{"provider":"openai","model":"gpt-4.1","url":"https://api.openai.com/v1","max_tokens":0}
    ;
    try std.testing.expectError(error.InvalidGeneratorConfig, parseConfigFromSlice(alloc, invalid));
}

test "openrouter generator config defaults to its OpenAI-compatible endpoint" {
    const alloc = std.testing.allocator;
    const raw =
        \\{"provider":"openrouter","model":"openai/gpt-4o-mini","api_key":"${secret:openrouter.api_key}"}
    ;
    var cfg = try parseConfigFromSlice(alloc, raw);
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(.openrouter, cfg.provider);
    try std.testing.expectEqualStrings(openrouter_default_url, cfg.url);
    try std.testing.expectEqualStrings("${secret:openrouter.api_key}", cfg.api_key orelse return error.TestUnexpectedResult);

    const encoded = try stringifyConfigAlloc(alloc, cfg);
    defer alloc.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"provider\":\"openrouter\"") != null);
}

test "generator config preserves sampling controls" {
    const alloc = std.testing.allocator;
    const raw =
        \\{"provider":"openai","model":"gpt-4.1","url":"https://api.openai.com/v1","max_tokens":128,"temperature":0.25,"top_p":0.9,"top_k":40,"frequency_penalty":0.1,"presence_penalty":0.2}
    ;
    var cfg = try parseConfigFromSlice(alloc, raw);
    defer cfg.deinit(alloc);
    try std.testing.expectEqual(@as(?f32, 0.25), cfg.temperature);
    try std.testing.expectEqual(@as(?f32, 0.9), cfg.top_p);
    try std.testing.expectEqual(@as(?i64, 40), cfg.top_k);
    try std.testing.expectEqual(@as(?f32, 0.1), cfg.frequency_penalty);
    try std.testing.expectEqual(@as(?f32, 0.2), cfg.presence_penalty);

    const encoded = try stringifyConfigAlloc(alloc, cfg);
    defer alloc.free(encoded);
    var reparsed = try parseConfigFromSlice(alloc, encoded);
    defer reparsed.deinit(alloc);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), reparsed.temperature orelse return error.TestUnexpectedResult, 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.9), reparsed.top_p orelse return error.TestUnexpectedResult, 0.0001);
    try std.testing.expectEqual(@as(?i64, 40), reparsed.top_k);
    try std.testing.expectApproxEqAbs(@as(f32, 0.1), reparsed.frequency_penalty orelse return error.TestUnexpectedResult, 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.2), reparsed.presence_penalty orelse return error.TestUnexpectedResult, 0.0001);
}

test "chain link round trips through generating openapi types" {
    const alloc = std.testing.allocator;
    const raw =
        \\{"generator":{"provider":"openai","model":"gpt-4.1","url":"https://api.openai.com/v1"},"retry":{"max_attempts":4,"initial_backoff_ms":250,"backoff_multiplier":3.0,"max_backoff_ms":4000},"condition":"on_rate_limit"}
    ;
    var link = try parseChainLinkFromSlice(alloc, raw);
    defer link.deinit(alloc);
    try std.testing.expectEqual(.openai, link.generator.provider);
    try std.testing.expectEqual(.on_rate_limit, link.condition.?);
    try std.testing.expectEqual(@as(u32, 4), link.retry.?.max_attempts);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), link.retry.?.backoff_multiplier, 0.0001);

    const encoded = try stringifyChainLinkAlloc(alloc, link);
    defer alloc.free(encoded);
    var reparsed = try parseChainLinkFromSlice(alloc, encoded);
    defer reparsed.deinit(alloc);
    try std.testing.expectEqual(.openai, reparsed.generator.provider);
    try std.testing.expectEqual(.on_rate_limit, reparsed.condition.?);
}

test "generator config normalization and validation work" {
    const openai_cfg = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1" });
    try std.testing.expectEqual(Provider.openai, openai_cfg.provider);
    try std.testing.expectEqualStrings("gpt-4.1", openai_cfg.getModel());
    try openai_cfg.validate();

    const ollama_cfg = GeneratorConfig.fromOllama(.{ .model = "llama3.1" });
    try std.testing.expectEqual(Provider.ollama, ollama_cfg.provider);
    try std.testing.expectEqualStrings("llama3.1", ollama_cfg.getModel());
    try ollama_cfg.validate();

    const invalid_cfg = GeneratorConfig{
        .provider = .openai,
        .model = "",
        .url = "",
    };
    try std.testing.expectError(error.InvalidGeneratorConfig, invalid_cfg.validate());
}

test "resolveGeneratorOrChain wraps a single generator" {
    const alloc = std.testing.allocator;
    const chain = try resolveGeneratorOrChain(alloc, GeneratorConfig.fromAntfly(.{ .model = "m1" }), &.{});
    defer deinitChainAlloc(alloc, chain);

    try std.testing.expectEqual(@as(usize, 1), chain.len);
    try std.testing.expectEqual(Provider.antfly, chain[0].generator.provider);
}

test "executeChain falls back on timeout and retries within a link" {
    const alloc = std.testing.allocator;

    const Fake = struct {
        first_attempts: usize = 0,

        const State = struct {
            first_attempts: *usize,
            cfg: GeneratorConfig,
        };

        fn create(ptr: *anyopaque, alloc_inner: std.mem.Allocator, cfg: GeneratorConfig) !Generator {
            _ = alloc_inner;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const state = try std.testing.allocator.create(State);
            state.* = .{ .first_attempts = &self.first_attempts, .cfg = cfg };
            return .{
                .ptr = state,
                .vtable = &.{
                    .generate = generate,
                    .deinit = destroy,
                },
            };
        }

        fn generate(ptr: *anyopaque, alloc_inner: std.mem.Allocator, _: []const u8, _: []const ChatMessage) !GenerateResult {
            const state: *State = @ptrCast(@alignCast(ptr));
            switch (state.cfg.provider) {
                .openai => {
                    state.first_attempts.* += 1;
                    if (state.first_attempts.* == 1) return error.Timeout;
                    return .{
                        .content = try alloc_inner.dupe(u8, "retry-success"),
                        .allocator = alloc_inner,
                    };
                },
                .antfly => {
                    return .{
                        .content = try alloc_inner.dupe(u8, "fallback-success"),
                        .allocator = alloc_inner,
                    };
                },
                else => return error.TestUnexpectedResult,
            }
        }

        fn destroy(ptr: *anyopaque) void {
            const state: *State = @ptrCast(@alignCast(ptr));
            std.testing.allocator.destroy(state);
        }
    };

    var fake = Fake{};
    const factory = GeneratorFactory{
        .ptr = &fake,
        .vtable = &.{ .create = Fake.create },
    };

    const retry_chain = [_]ChainLink{
        .{
            .generator = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1" }),
            .condition = .on_timeout,
            .retry = .{ .max_attempts = 2, .initial_backoff_ms = 1, .max_backoff_ms = 1 },
        },
    };

    var retried = try executeChain(alloc, &retry_chain, factory, &.{.{ .role = .user, .content = .{ .text = "hello" } }});
    defer retried.deinit();
    try std.testing.expectEqualStrings("retry-success", retried.content);

    fake.first_attempts = 0;
    const fallback_chain = [_]ChainLink{
        .{
            .generator = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1" }),
            .condition = .on_timeout,
            .retry = .{ .max_attempts = 1, .initial_backoff_ms = 1, .max_backoff_ms = 1 },
        },
        .{
            .generator = GeneratorConfig.fromAntfly(.{ .model = "local" }),
        },
    };

    var fallback = try executeChain(alloc, &fallback_chain, factory, &.{.{ .role = .user, .content = .{ .text = "hello" } }});
    defer fallback.deinit();
    try std.testing.expectEqualStrings("fallback-success", fallback.content);
}

test "executeChain on_error retries only failures that are safe to repeat" {
    // A timed-out generation may have run upstream, so an `on_error` link
    // retries rate limits and unavailable upstreams but not timeouts; a link
    // opts into retrying timeouts with `on_timeout`.
    const alloc = std.testing.allocator;

    const Fake = struct {
        attempts: usize = 0,
        first_error: anyerror,

        fn create(ptr: *anyopaque, _: std.mem.Allocator, _: GeneratorConfig) !Generator {
            return .{ .ptr = ptr, .vtable = &.{ .generate = generate } };
        }

        fn generate(ptr: *anyopaque, alloc_inner: std.mem.Allocator, _: []const u8, _: []const ChatMessage) !GenerateResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.attempts += 1;
            if (self.attempts == 1) return self.first_error;
            return .{ .content = try alloc_inner.dupe(u8, "retry-success"), .allocator = alloc_inner };
        }
    };

    const chain = [_]ChainLink{.{
        .generator = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1" }),
        .condition = .on_error,
        .retry = .{ .max_attempts = 2, .initial_backoff_ms = 1, .max_backoff_ms = 1 },
    }};
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};

    var unavailable = Fake{ .first_error = error.ServiceUnavailable };
    var retried = try executeChain(alloc, &chain, .{ .ptr = &unavailable, .vtable = &.{ .create = Fake.create } }, &messages);
    defer retried.deinit();
    try std.testing.expectEqualStrings("retry-success", retried.content);
    try std.testing.expectEqual(@as(usize, 2), unavailable.attempts);

    var timed_out = Fake{ .first_error = error.Timeout };
    try std.testing.expectError(error.Timeout, executeChain(alloc, &chain, .{ .ptr = &timed_out, .vtable = &.{ .create = Fake.create } }, &messages));
    try std.testing.expectEqual(@as(usize, 1), timed_out.attempts);
}

test "executeChain falls back on rate limit" {
    const alloc = std.testing.allocator;

    const Fake = struct {
        const State = struct {
            cfg: GeneratorConfig,
        };

        fn create(_: *anyopaque, _: std.mem.Allocator, cfg: GeneratorConfig) !Generator {
            const state = try std.testing.allocator.create(State);
            state.* = .{ .cfg = cfg };
            return .{
                .ptr = state,
                .vtable = &.{
                    .generate = generate,
                    .deinit = destroy,
                },
            };
        }

        fn generate(ptr: *anyopaque, alloc_inner: std.mem.Allocator, _: []const u8, _: []const ChatMessage) !GenerateResult {
            const state: *State = @ptrCast(@alignCast(ptr));
            return switch (state.cfg.provider) {
                .openai => error.RateLimit,
                .antfly => .{
                    .content = try alloc_inner.dupe(u8, "rate-limit-fallback"),
                    .allocator = alloc_inner,
                },
                else => error.TestUnexpectedResult,
            };
        }

        fn destroy(ptr: *anyopaque) void {
            const state: *State = @ptrCast(@alignCast(ptr));
            std.testing.allocator.destroy(state);
        }
    };

    const factory = GeneratorFactory{
        .ptr = undefined,
        .vtable = &.{ .create = Fake.create },
    };

    const chain = [_]ChainLink{
        .{
            .generator = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1" }),
            .condition = .on_rate_limit,
        },
        .{
            .generator = GeneratorConfig.fromAntfly(.{ .model = "local" }),
        },
    };

    var result = try executeChain(alloc, &chain, factory, &.{.{ .role = .user, .content = .{ .text = "hello" } }});
    defer result.deinit();
    try std.testing.expectEqualStrings("rate-limit-fallback", result.content);
}

test "generating config preserves shared rate limits through cloning and JSON" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc, "{\"provider\":\"antfly\",\"model\":\"test\",\"rate_limit\":{\"requests_per_minute\":120,\"burst\":2,\"tokens_per_minute\":1000,\"max_concurrency\":4}}");
    defer cfg.deinit(alloc);
    cfg.rate_limit.?.pacing = .completion;
    cfg.rate_limit.?.burst = 1;
    var cloned = try cfg.clone(alloc);
    defer cloned.deinit(alloc);
    const encoded = try stringifyConfigAlloc(alloc, cloned);
    defer alloc.free(encoded);
    var reparsed = try parseConfigFromSlice(alloc, encoded);
    defer reparsed.deinit(alloc);
    try std.testing.expectEqualDeep(cfg.rate_limit, reparsed.rate_limit);
    try std.testing.expectEqual(.completion, reparsed.rate_limit.?.pacing.?);
    try std.testing.expectEqual(@as(?i64, 4), reparsed.rate_limit.?.max_concurrency);
}

test "generator config preserves OpenAI completion options through clone and round trip" {
    const alloc = std.testing.allocator;
    var cfg = try parseConfigFromSlice(alloc,
        \\{"provider":"openai","model":"gpt-5.6-luna","url":"https://api.openai.com/v1","max_completion_tokens":1024,"reasoning_effort":"none"}
    );
    defer cfg.deinit(alloc);
    var cloned = try cfg.clone(alloc);
    defer cloned.deinit(alloc);
    try std.testing.expectEqual(@as(i64, 1024), cloned.outputTokenBudget());
    try std.testing.expectEqual(OpenAIReasoningEffort.none, cloned.reasoning_effort.?);
    const encoded = try stringifyConfigAlloc(alloc, cloned);
    defer alloc.free(encoded);
    const raw = try json.parseFromSlice(json.Value, alloc, encoded, .{});
    defer raw.deinit();
    try std.testing.expect(raw.value.object.get("max_tokens") == null or raw.value.object.get("max_tokens").? == .null);
    var reparsed = try parseConfigFromSlice(alloc, encoded);
    defer reparsed.deinit(alloc);
    try std.testing.expectEqual(cfg.max_completion_tokens, reparsed.max_completion_tokens);
    try std.testing.expectEqual(cfg.reasoning_effort, reparsed.reasoning_effort);
}

test "generator config preserves Ollama reasoning through clone and round trip" {
    const a = std.testing.allocator;
    var cfg = try parseConfigFromSlice(a,
        \\{"provider":"ollama","model":"thinking-model","reasoning_effort":"none","max_tokens":4096}
    );
    defer cfg.deinit(a);
    var cloned = try cfg.clone(a);
    defer cloned.deinit(a);
    const encoded = try stringifyConfigAlloc(a, cloned);
    defer a.free(encoded);
    var reparsed = try parseConfigFromSlice(a, encoded);
    defer reparsed.deinit(a);
    try std.testing.expectEqual(OpenAIReasoningEffort.none, reparsed.reasoning_effort.?);
    try std.testing.expectEqual(@as(i64, 4096), reparsed.outputTokenBudget());
    try std.testing.expectEqual(@as(?i64, null), reparsed.max_completion_tokens);
}

test "generator config rejects ambiguous and invalid OpenAI completion options" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{
        \\{"provider":"openai","model":"m","url":"http://localhost","max_tokens":10,"max_completion_tokens":20}
        ,
        \\{"provider":"openai","model":"m","url":"http://localhost","max_completion_tokens":0}
        ,
        \\{"provider":"openai","model":"m","url":"http://localhost","max_completion_tokens":-1}
        ,
        \\{"provider":"ollama","model":"m","url":"http://localhost","max_completion_tokens":20}
        ,
        \\{"provider":"antfly","model":"m","reasoning_effort":"none"}
        ,
    }) |raw| try std.testing.expectError(error.InvalidGeneratorConfig, parseConfigFromSlice(alloc, raw));
    try std.testing.expectError(error.UnexpectedToken, parseConfigFromSlice(alloc,
        \\{"provider":"openai","model":"m","url":"http://localhost","reasoning_effort":"bogus"}
    ));
}

test "chatgpt generation rejects credentials unsupported settings and billing fallback" {
    const a = std.testing.allocator;
    var config = try parseConfigFromSlice(a, "{\"provider\":\"chatgpt\",\"model\":\"model\",\"connection_id\":\"personal\"}");
    defer config.deinit(a);
    const public = openApiFromConfig(config);
    try std.testing.expect(public.max_tokens == null and public.api_key == null and public.url == null);
    try std.testing.expectEqualStrings("personal", public.connection_id.?);
    for ([_][]const u8{ "\"api_key\":\"secret\"", "\"url\":\"https://example.com\"", "\"max_tokens\":256", "\"temperature\":0.7" }) |field| {
        const raw = try std.fmt.allocPrint(a, "{{\"provider\":\"chatgpt\",\"model\":\"model\",\"connection_id\":\"personal\",{s}}}", .{field});
        defer a.free(raw);
        try std.testing.expectError(error.InvalidGeneratorConfig, parseConfigFromSlice(a, raw));
    }
    try std.testing.expectError(error.ChatGPTBillingFallbackForbidden, resolveGeneratorOrChain(a, null, &.{ .{ .generator = config }, .{ .generator = GeneratorConfig.fromOpenAI(.{ .model = "paid" }) } }));
}

test "generator provider URL defaults survive parsing and round trip" {
    const alloc = std.testing.allocator;
    const cases = [_]struct { provider: Provider, url: []const u8 }{
        .{ .provider = .openai, .url = "https://api.openai.com/v1" },
        .{ .provider = .openrouter, .url = "https://openrouter.ai/api/v1" },
        .{ .provider = .trustedrouter, .url = "https://api.trustedrouter.com/v1" },
        .{ .provider = .ollama, .url = "http://127.0.0.1:11434/v1" },
        .{ .provider = .antfly, .url = "" },
        .{ .provider = .gemini, .url = "https://generativelanguage.googleapis.com/v1beta" },
        .{ .provider = .vertex, .url = "https://aiplatform.googleapis.com/v1" },
        .{ .provider = .bedrock, .url = "" },
    };
    for (cases) |case| {
        const raw = try std.fmt.allocPrint(alloc, "{{\"provider\":\"{s}\",\"model\":\"test-model\"}}", .{@tagName(case.provider)});
        defer alloc.free(raw);
        var cfg = try parseConfigFromSlice(alloc, raw);
        defer cfg.deinit(alloc);
        try std.testing.expectEqualStrings(case.url, cfg.url);
        const encoded = try stringifyConfigAlloc(alloc, cfg);
        defer alloc.free(encoded);
        var round_trip = try parseConfigFromSlice(alloc, encoded);
        defer round_trip.deinit(alloc);
        try std.testing.expectEqualStrings(cfg.url, round_trip.url);
    }
}

test "Bedrock generator region and endpoint survive cloning and serialization" {
    const a = std.testing.allocator;
    var cfg = try parseConfigFromSlice(a, "{\"provider\":\"bedrock\",\"model\":\"new-converse-model\",\"region\":\"eu-west-1\",\"url\":\"https://fixture\"}");
    defer cfg.deinit(a);
    var cloned = try cfg.clone(a);
    defer cloned.deinit(a);
    const encoded = try stringifyConfigAlloc(a, cloned);
    defer a.free(encoded);
    var decoded = try parseConfigFromSlice(a, encoded);
    defer decoded.deinit(a);
    try std.testing.expectEqualStrings("eu-west-1", decoded.region.?);
    try std.testing.expectEqualStrings("https://fixture", decoded.url);
}

test "generator explicit URL and api_url take precedence over defaults" {
    const alloc = std.testing.allocator;
    inline for (.{ "url", "api_url" }) |field| {
        const raw = try std.fmt.allocPrint(alloc, "{{\"provider\":\"openai\",\"model\":\"test\",\"{s}\":\"http://custom/v1\"}}", .{field});
        defer alloc.free(raw);
        var cfg = try parseConfigFromSlice(alloc, raw);
        defer cfg.deinit(alloc);
        try std.testing.expectEqualStrings("http://custom/v1", cfg.url);
    }
}

test "generator config clone releases every owned field on allocation failure" {
    const Exercise = struct {
        fn run(a: std.mem.Allocator) !void {
            const config = GeneratorConfig{ .provider = .openai, .model = "model", .url = "https://endpoint", .api_key = "key", .connection_id = "connection", .capability_token = "lease", .capability_revision = "revision", .project_id = "project", .location = "region", .credentials_path = "credentials", .tools_json = "[]", .tool_choice_json = "auto", .response_format_json = "{}" };
            var copy = try config.clone(a);
            defer copy.deinit(a);
            try std.testing.expectEqualStrings(config.response_format_json.?, copy.response_format_json.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Exercise.run, .{});
}

pub const dictation = @import("dictation.zig");

test {
    _ = dictation;
    _ = context_management;
}
