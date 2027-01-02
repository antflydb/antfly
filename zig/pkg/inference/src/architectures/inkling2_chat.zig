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

//! Inkling 2 chat formatting and output publication shared by execution providers.
const std = @import("std");
const images = @import("../pipelines/image.zig");
const vision = @import("inkling2_vision.zig");
const generation = @import("../pipelines/generation.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const jsonschema = @import("antfly_jsonschema");

const tooling = @import("../pipelines/tool_parser.zig");

/// The final generated token is published without appending it to the cache.
pub fn contextCapacity(prompt_tokens: usize, max_new_tokens: i32, limit: u32) !u32 {
    if (prompt_tokens == 0 or max_new_tokens <= 0) return error.InvalidInkling2Context;
    const suffix: usize = @intCast(max_new_tokens - 1);
    if (prompt_tokens > limit or suffix > limit - prompt_tokens) return error.InvalidInkling2Context;
    return @intCast(prompt_tokens + suffix);
}

test "Inkling context capacity includes only cache-resident tokens" {
    try built_architectures.skipUnless(.inkling2);
    const full = 1_048_576;
    try std.testing.expectEqual(@as(u32, full), try contextCapacity(full, 1, full));
    try std.testing.expectEqual(@as(u32, full), try contextCapacity(full - 7, 8, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(full, 2, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(full + 1, 1, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(std.math.maxInt(usize), 2, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(0, 1, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(1, 0, full));
    try std.testing.expectError(error.InvalidInkling2Context, contextCapacity(1, -1, full));
}

pub fn usesUnpenalizedGreedy(config: generation.GenerationConfig) bool {
    return config.temperature == 0 and config.repetition_penalty == 1 and
        config.frequency_penalty == 0 and config.presence_penalty == 0;
}

pub const ChatOptions = struct {
    effort: ?f64 = null,
    tools: []const tooling.ToolDefinition = &.{},
    choice: tooling.ParsedToolChoice = .auto,

    pub const named_efforts = std.StaticStringMap(f64).initComptime(.{
        .{ "none", 0.0 }, .{ "minimal", 0.1 }, .{ "low", 0.2 },  .{ "medium", 0.7 },
        .{ "high", 0.9 }, .{ "xhigh", 0.99 },  .{ "max", 0.99 },
    });

    pub fn withRequestEffort(self: ChatOptions, raw: ?std.json.Value) !ChatOptions {
        var options = self;
        if (raw) |value| options.effort = try parseEffort(value) orelse self.effort;
        return options;
    }

    pub fn parseEffort(value: std.json.Value) !?f64 {
        const amount: f64 = switch (value) {
            .null => return null,
            .integer => |n| @floatFromInt(n),
            .float => |n| n,
            .number_string => |n| std.fmt.parseFloat(f64, n) catch return error.InvalidInkling2Effort,
            .string => |name| named_efforts.get(std.mem.trim(u8, name, " \t\r\n")) orelse return error.InvalidInkling2Effort,
            else => return error.InvalidInkling2Effort,
        };
        if (!std.math.isFinite(amount) or amount < 0 or amount > 0.99) return error.InvalidInkling2Effort;
        return amount;
    }
};

fn toolNameValid(name: []const u8) bool {
    if (name.len == 0 or name.len > 64) return false;
    for (name) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_' and ch != '-') return false;
    return true;
}

const model_marker = "<|message_model|>";
const text_marker = "<|content_text|>";
const reasoning_marker = "<|content_thinking|>";
const tool_marker = "<|content_invoke_tool_json|>";
const end_marker = "<|end_message|>";
const sampling_end_marker = "<|content_model_end_sampling|>";

pub const Prompt = struct {
    pub const Image = struct {
        bytes: []const u8,
        width: u32,
        height: u32,

        pub fn rows(self: Image) usize {
            return vision.Geometry.fromDimensions(self.width, self.height).mergedRows();
        }
    };

    pub const Media = struct {
        prefix: []i32,
        image: Image,
    };

    const Marker = struct { offset: usize, image: Image };

    media: []Media,
    suffix: []i32,
    initial_channel: ?Channel,

    pub fn init(allocator: std.mem.Allocator, tok: Tokenizer, messages: []const generation.Message, options: ChatOptions, enable_thinking: ?bool) !Prompt {
        const level = if (enable_thinking == false) 0 else options.effort orelse (if (enable_thinking == true) @as(f64, 0.9) else 0);
        const effort = try std.fmt.allocPrint(allocator, "<|message_system|>" ++ text_marker ++ "Thinking effort level: {d}" ++ end_marker, .{level});
        defer allocator.free(effort);
        var text: std.ArrayList(u8) = .empty;
        defer text.deinit(allocator);
        if (options.tools.len != 0) try appendTools(&text, allocator, options);
        var effort_written = false;
        var markers: std.ArrayList(Marker) = .empty;
        defer markers.deinit(allocator);
        for (messages, 0..) |message, message_index| {
            var tool_role: ?[]u8 = null;
            defer if (tool_role) |role| allocator.free(role);
            const role = if (std.mem.eql(u8, message.role, "system"))
                "<|message_system|>"
            else if (std.mem.eql(u8, message.role, "user"))
                "<|message_user|>"
            else if (std.mem.eql(u8, message.role, "assistant"))
                model_marker
            else if (std.mem.eql(u8, message.role, "tool")) blk: {
                const name = toolResultName(messages[0..message_index], message.tool_call_id orelse return error.InvalidInkling2ToolHistory) orelse
                    return error.InvalidInkling2ToolHistory;
                tool_role = try std.fmt.allocPrint(allocator, "<|message_tool|>{s}", .{name});
                break :blk tool_role.?;
            } else return error.UnsupportedInkling2Request;
            if (message.audio_bytes != null or message.video_bytes != null)
                return error.UnsupportedInkling2Request;
            if (!effort_written and !std.mem.eql(u8, message.role, "system")) {
                try text.appendSlice(allocator, effort);
                effort_written = true;
            }
            const reasoning = if (std.mem.eql(u8, message.role, "assistant")) message.reasoning_content orelse "" else "";
            if (reasoning.len > 0) {
                for ([_][]const u8{ model_marker, reasoning_marker, reasoning, end_marker }) |part| try text.appendSlice(allocator, part);
            }
            if (message.content_parts) |parts| {
                for (parts) |part| switch (part) {
                    .text => |content| try appendText(&text, allocator, role, content),
                    .image => |index| {
                        const attached = message.image_bytes orelse return error.InvalidInkling2Image;
                        if (index >= attached.len or !imageRole(message.role))
                            return error.InvalidInkling2Image;
                        try appendImage(&text, allocator, role, attached[index], &markers);
                    },
                    .audio => return error.UnsupportedInkling2Request,
                };
            } else {
                for (message.image_bytes orelse &.{}) |data| {
                    if (!imageRole(message.role)) return error.InvalidInkling2Image;
                    try appendImage(&text, allocator, role, data, &markers);
                }
                if (!message.content_is_null and (message.content.len > 0 or reasoning.len == 0))
                    try appendText(&text, allocator, role, message.content);
            }
            if (message.tool_calls) |calls| {
                if (!std.mem.eql(u8, message.role, "assistant")) return error.InvalidInkling2ToolHistory;
                for (calls) |call| try appendToolHistory(&text, allocator, call);
            }
            if (std.mem.eql(u8, message.role, "assistant"))
                try text.appendSlice(allocator, sampling_end_marker);
        }
        if (!effort_written) try text.appendSlice(allocator, effort);
        const initial_channel: ?Channel = if (level > 0) .reasoning else if (options.tools.len > 0) .header else null;
        if (initial_channel != .header) {
            try text.appendSlice(allocator, model_marker);
            try text.appendSlice(allocator, if (initial_channel == .reasoning) reasoning_marker else text_marker);
        }
        const media = try allocator.alloc(Media, markers.items.len);
        errdefer allocator.free(media);
        var initialized: usize = 0;
        errdefer for (media[0..initialized]) |item| allocator.free(item.prefix);
        var offset: usize = 0;
        for (markers.items, media) |marker, *item| {
            item.* = .{
                .prefix = try tok.encode(allocator, text.items[offset..marker.offset]),
                .image = marker.image,
            };
            initialized += 1;
            offset = marker.offset;
        }
        const suffix = try tok.encode(allocator, text.items[offset..]);
        errdefer allocator.free(suffix);
        if (suffix.len == 0) return error.InvalidInkling2Tokenizer;
        return .{ .media = media, .suffix = suffix, .initial_channel = initial_channel };
    }

    fn appendTools(text: *std.ArrayList(u8), allocator: std.mem.Allocator, options: ChatOptions) !void {
        const Spec = struct { description: []const u8, name: []const u8, parameters: std.json.Value, type: []const u8 };
        const specs = try allocator.alloc(Spec, options.tools.len);
        defer allocator.free(specs);
        for (options.tools, specs) |tool, *spec| {
            if (!toolNameValid(tool.function.name)) return error.InvalidInkling2ToolHistory;
            spec.* = .{
                .description = tool.function.description,
                .name = tool.function.name,
                .parameters = if (tool.function.parameters) |schema| .{ .object = schema.map } else .{ .object = .{} },
                .type = tool.type,
            };
        }
        const encoded = try std.json.Stringify.valueAlloc(allocator, specs, .{});
        defer allocator.free(encoded);
        try text.appendSlice(allocator, "<|message_system|>tool_declare<|content_xml|>");
        try text.appendSlice(allocator, encoded);
        try text.appendSlice(allocator, end_marker);
        switch (options.choice) {
            .required => try appendText(text, allocator, "<|message_system|>", "Call one of the declared tools in your next response."),
            .function => |name| {
                const instruction = try std.fmt.allocPrint(allocator, "Call the {s} tool in your next response.", .{name});
                defer allocator.free(instruction);
                try appendText(text, allocator, "<|message_system|>", instruction);
            },
            else => {},
        }
    }

    fn appendToolHistory(text: *std.ArrayList(u8), allocator: std.mem.Allocator, call: generation.Message.ToolCall) !void {
        if (!toolNameValid(call.name) or !std.mem.eql(u8, call.type, "function")) return error.InvalidInkling2ToolHistory;
        const parsed = std.json.parseFromSlice(std.json.Value, allocator, call.arguments, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidInkling2ToolHistory,
        };
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidInkling2ToolHistory;
        const call_json = try std.json.Stringify.valueAlloc(allocator, .{ .name = call.name, .args = parsed.value }, .{});
        defer allocator.free(call_json);
        for ([_][]const u8{ model_marker, call.name, tool_marker, call_json, end_marker }) |part| try text.appendSlice(allocator, part);
    }

    fn toolResultName(messages: []const generation.Message, id: []const u8) ?[]const u8 {
        for (messages) |message| {
            for (message.tool_calls orelse &.{}) |call| {
                if (std.mem.eql(u8, call.id, id) and toolNameValid(call.name)) return call.name;
            }
        }
        return null;
    }

    fn appendText(text: *std.ArrayList(u8), allocator: std.mem.Allocator, role: []const u8, content: []const u8) !void {
        try text.appendSlice(allocator, role);
        try text.appendSlice(allocator, "<|content_text|>");
        try text.appendSlice(allocator, content);
        try text.appendSlice(allocator, "<|end_message|>");
    }

    fn imageRole(role: []const u8) bool {
        return std.mem.eql(u8, role, "user") or std.mem.eql(u8, role, "tool");
    }

    fn appendImage(text: *std.ArrayList(u8), allocator: std.mem.Allocator, role: []const u8, data: []const u8, markers: *std.ArrayList(Marker)) !void {
        const info = images.inspectEncodedForInference(data, vision.max_image_side) catch return error.InvalidInkling2Image;
        try text.appendSlice(allocator, role);
        try text.appendSlice(allocator, "<|content_image|>");
        try markers.append(allocator, .{
            .offset = text.items.len,
            .image = .{ .bytes = data, .width = info.width, .height = info.height },
        });
        try text.appendSlice(allocator, "<|end_message|>");
    }

    pub fn deinit(self: Prompt, allocator: std.mem.Allocator) void {
        for (self.media) |item| allocator.free(item.prefix);
        allocator.free(self.media);
        allocator.free(self.suffix);
    }

    pub fn count(self: Prompt) usize {
        var rows = self.suffix.len;
        for (self.media) |item| rows += item.prefix.len + item.image.rows();
        return rows;
    }
};

pub const Channel = enum { header, text, reasoning, tool };

pub fn turnEndToken(allocator: std.mem.Allocator, tokenizer: Tokenizer) !u32 {
    return specialToken(allocator, tokenizer, end_marker);
}

fn specialToken(allocator: std.mem.Allocator, tokenizer: Tokenizer, marker: []const u8) !u32 {
    const ids = try tokenizer.encode(allocator, marker);
    defer allocator.free(ids);
    if (ids.len != 1 or ids[0] < 0) return error.InvalidInkling2Tokenizer;
    return @intCast(ids[0]);
}

pub const ChannelTokens = struct {
    header: u32,
    end: u32,
    text: u32,
    reasoning: u32,
    tool: u32,

    pub fn init(allocator: std.mem.Allocator, tokenizer: Tokenizer, turn_end: u32) !ChannelTokens {
        return .{
            .header = try specialToken(allocator, tokenizer, model_marker),
            .end = turn_end,
            .text = try specialToken(allocator, tokenizer, text_marker),
            .reasoning = try specialToken(allocator, tokenizer, reasoning_marker),
            .tool = try specialToken(allocator, tokenizer, tool_marker),
        };
    }
};

pub const Output = struct {
    allocator: std.mem.Allocator,
    tokenizer: Tokenizer,
    tokens: std.ArrayList(i32) = .empty,
    text: Utf8Text = .{},
    reasoning: Utf8Text = .{},
    tool_tokens: std.ArrayList(i32) = .empty,
    calls: std.ArrayList(tooling.ToolCall) = .empty,
    ctx: ?*anyopaque,
    callback: ?generation.TokenCallback,
    reasoning_ctx: ?*anyopaque,
    reasoning_callback: ?generation.TokenCallback,
    channels: ?ChannelTokens,
    channel: Channel,
    tools: []const tooling.ToolDefinition,

    pub fn deinit(self: *Output) void {
        self.tokens.deinit(self.allocator);
        self.text.bytes.deinit(self.allocator);
        self.reasoning.bytes.deinit(self.allocator);
        self.tool_tokens.deinit(self.allocator);
        for (self.calls.items) |*call| call.deinit(self.allocator);
        self.calls.deinit(self.allocator);
    }

    pub fn append(self: *Output, token: u32) !void {
        const at_start = self.tokens.items.len == 0;
        try self.tokens.append(self.allocator, @intCast(token));
        if (self.channels) |channels| {
            const channel: ?Channel = if (token == channels.header or token == channels.end)
                .header
            else if (token == channels.text)
                .text
            else if (token == channels.reasoning)
                .reasoning
            else if (token == channels.tool)
                .tool
            else
                null;
            if (channel) |next| {
                if (self.channel == .tool) try self.finishTool();
                self.text.pending_len = 0;
                self.reasoning.pending_len = 0;
                self.channel = next;
                return;
            }
        } else if (self.callback == null) return;

        switch (self.channel) {
            .header => {},
            .tool => try self.tool_tokens.append(self.allocator, @intCast(token)),
            .text => try self.appendText(&self.text, self.ctx, self.callback, token, at_start),
            .reasoning => try self.appendText(&self.reasoning, self.reasoning_ctx, self.reasoning_callback, token, at_start),
        }
    }

    /// Transfer the accumulated token, text and tool results to the caller.
    pub fn finalize(self: *Output, options: ChatOptions, prompt_tokens: usize, limit: usize) !generation.GenerationResult {
        if (self.channel == .tool and self.tokens.items.len < limit) try self.finishTool();
        if ((options.choice == .required or options.choice == .function) and self.calls.items.len == 0 and self.tokens.items.len < limit)
            return error.InvalidInkling2ToolOutput;
        const result = if (self.callback != null or self.channels != null)
            try self.text.bytes.toOwnedSlice(self.allocator)
        else
            try self.tokenizer.decodeText(self.allocator, self.tokens.items);
        errdefer self.allocator.free(result);
        const reasoning = if (self.reasoning.bytes.items.len != 0) try self.reasoning.bytes.toOwnedSlice(self.allocator) else null;
        errdefer if (reasoning) |reasoning_text| self.allocator.free(reasoning_text);
        const ids = try self.tokens.toOwnedSlice(self.allocator);
        errdefer self.allocator.free(ids);
        const calls = if (self.calls.items.len != 0) try self.calls.toOwnedSlice(self.allocator) else null;
        return .{
            .allocator = self.allocator,
            .text = result,
            .reasoning_text = reasoning,
            .native_tool_calls = calls,
            .token_ids = ids,
            .prompt_tokens = prompt_tokens,
            .tokens_used = ids.len,
            .finish_reason = if (ids.len == limit) "length" else if (calls != null) "tool_calls" else "stop",
        };
    }

    fn appendText(self: *Output, output: *Utf8Text, ctx: ?*anyopaque, callback: ?generation.TokenCallback, token: u32, at_start: bool) !void {
        const bytes = try self.tokenizer.decodeToken(self.allocator, @intCast(token), at_start);
        defer self.allocator.free(bytes);
        const start = output.bytes.items.len;
        for (bytes) |byte| try output.appendByte(self.allocator, byte);
        if (callback) |emit| {
            if (output.bytes.items.len > start and !emit(ctx.?, output.bytes.items[start..]))
                return error.Cancelled;
        }
    }

    pub fn finishTool(self: *Output) !void {
        const data = try self.tokenizer.decodeText(self.allocator, self.tool_tokens.items);
        defer self.allocator.free(data);
        const parsed = std.json.parseFromSlice(struct { name: []const u8, args: std.json.Value }, self.allocator, data, .{ .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidInkling2ToolOutput,
        };
        defer parsed.deinit();
        if (parsed.value.args != .object) return error.InvalidInkling2ToolOutput;
        for (self.tools) |tool| {
            if (!std.mem.eql(u8, tool.function.name, parsed.value.name)) continue;
            if (tool.function.strict) {
                if (tool.function.parameters) |schema| {
                    jsonschema.validateJsonSchemaValue(self.allocator, .{ .object = schema.map }, parsed.value.args) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => return error.InvalidInkling2ToolOutput,
                    };
                }
            }
            const name = try self.allocator.dupe(u8, parsed.value.name);
            errdefer self.allocator.free(name);
            const arguments = try std.json.Stringify.valueAlloc(self.allocator, parsed.value.args, .{});
            errdefer self.allocator.free(arguments);
            const id = try tooling.generateCallId(self.allocator);
            errdefer self.allocator.free(id);
            try self.calls.append(self.allocator, .{ .id = id, .type = "function", .function = .{ .name = name, .arguments = arguments } });
            self.tool_tokens.clearRetainingCapacity();
            return;
        }
        return error.InvalidInkling2ToolOutput;
    }
};

const Utf8Text = @import("../pipelines/utf8_text.zig").Utf8Text;

test "Inkling chat frontend builds prompts and publishes tokens without a device provider" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const hf_tokenizer = @import("inference_hf_tokenizer");
    var hf = try hf_tokenizer.HfTokenizer.loadFromBytes(allocator,
        \\{"version":"1.0","added_tokens":[{"id":10,"content":"<|message_model|>"},{"id":11,"content":"<|content_text|>"},{"id":12,"content":"<|content_thinking|>"},{"id":13,"content":"<|content_invoke_tool_json|>"},{"id":14,"content":"<|end_message|>"}],"model":{"type":"BPE","unk_token":"<unk>","vocab":{"<unk>":0,"x":1,"<|message_model|>":10,"<|content_text|>":11,"<|content_thinking|>":12,"<|content_invoke_tool_json|>":13,"<|end_message|>":14},"merges":[]}}
    );
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();
    const prompt = try Prompt.init(allocator, tokenizer, &.{.{ .role = "user", .content = "x" }}, .{}, true);
    defer prompt.deinit(allocator);
    try std.testing.expectEqual(Channel.reasoning, prompt.initial_channel.?);
    try std.testing.expect(prompt.count() > 0);
    try std.testing.expectEqual(@as(u32, 14), try turnEndToken(allocator, tokenizer));
    const options: ChatOptions = .{};
    for ([_][]const u8{ "none", "minimal", "low", "medium", "high", "xhigh", "max" }, [_]f64{ 0, 0.1, 0.2, 0.7, 0.9, 0.99, 0.99 }) |name, number| {
        const named = try options.withRequestEffort(.{ .string = name });
        const numeric = try options.withRequestEffort(.{ .float = number });
        try std.testing.expectEqual(@as(?f64, number), named.effort);
        try std.testing.expectEqual(named.effort, numeric.effort);
    }
    try std.testing.expectError(error.InvalidInkling2Effort, options.withRequestEffort(.{ .float = 1 }));
    const replay = try Prompt.init(allocator, tokenizer, &.{.{
        .role = "assistant",
        .reasoning_content = "x",
        .content = "",
    }}, .{}, false);
    defer replay.deinit(allocator);
    try std.testing.expect(std.mem.indexOf(i32, replay.suffix, &.{ 10, 12, 1, 14 }) != null);
    try std.testing.expect(std.mem.indexOf(i32, replay.suffix, &.{ 10, 11, 14 }) == null);
    const first = @embedFile("../pipelines/testdata/wide-rgba8.png");
    const second = @embedFile("../pipelines/testdata/wide-rgba16.png");
    const mixed = try Prompt.init(allocator, tokenizer, &.{.{
        .role = "user",
        .content = "",
        .image_bytes = &.{ first, second },
        .content_parts = &.{ .{ .image = 1 }, .{ .text = "x" }, .{ .image = 0 } },
    }}, .{}, false);
    defer mixed.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 2), mixed.media.len);
    try std.testing.expectEqualStrings(second, mixed.media[0].image.bytes);
    try std.testing.expectEqualStrings(first, mixed.media[1].image.bytes);
    try std.testing.expect(std.mem.indexOfScalar(i32, mixed.media[1].prefix, 1) != null);
    try std.testing.expectEqual(
        mixed.suffix.len + mixed.media[0].prefix.len + mixed.media[0].image.rows() +
            mixed.media[1].prefix.len + mixed.media[1].image.rows(),
        mixed.count(),
    );
    var output: Output = .{
        .allocator = allocator,
        .tokenizer = tokenizer,
        .ctx = null,
        .callback = null,
        .reasoning_ctx = null,
        .reasoning_callback = null,
        .channels = try .init(allocator, tokenizer, 14),
        .channel = .header,
        .tools = &.{},
    };
    defer output.deinit();
    try output.append(11);
    try output.append(1);
    try std.testing.expectEqualStrings("x", output.text.bytes.items);
    var result = try output.finalize(.{}, prompt.count(), 2);
    defer result.deinit();
    try std.testing.expectEqualStrings("x", result.text);
    try std.testing.expectEqualStrings("length", result.finish_reason);
    try std.testing.expectEqualSlices(i32, &.{ 11, 1 }, result.token_ids.?);
}

const built_architectures = @import("built.zig");
