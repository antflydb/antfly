// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Resident text generation for the qualified Qwen4-35B-A3B GGUF.
const std = @import("std");
const backends = @import("../backends/backends.zig");
const Manifest = @import("../models/manifest.zig").ModelManifest;
const generation = @import("../pipelines/generation.zig");
const Utf8Text = @import("../pipelines/utf8_text.zig").Utf8Text;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Device = @import("../ops/cuda/hybrid_decode.zig").Device;
const core = @import("qwen4_graph.zig");
const Decode = core.Graph(Device);
pub const max_active_requests = 1;

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    device: Device,
    model: core.Model,
    resident_bytes: usize,

    pub fn load(allocator: std.mem.Allocator, manifest: *const Manifest) !backends.Session {
        const self = try allocator.create(Runtime);
        errdefer allocator.destroy(self);
        self.allocator = allocator;
        self.arena = .init(allocator);
        errdefer self.arena.deinit();
        try self.device.init(allocator);
        errdefer self.device.deinit();
        var threaded = std.Io.Threaded.init(allocator, .{});
        defer threaded.deinit();
        self.model = try core.Model.load(threaded.io(), allocator, self.arena.allocator(), manifest.gguf_path orelse return error.NoModelFileFound, &self.device);
        self.resident_bytes = self.device.ctx.device_allocations.snapshot().physical_live;
        std.log.info("loaded Qwen4 native CUDA graph on SM121 with {d} resident bytes and {d} context positions", .{ self.resident_bytes, core.max_ctx });
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn fromSession(session: backends.Session) ?*Runtime {
        return if (session.vtable == &vtable) @ptrCast(@alignCast(session.ptr)) else null;
    }
    const vtable: backends.Session.VTable = .{ .executionCapabilities = capabilities, .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };

    fn capabilities(ptr: *anyopaque) @import("../backends/session.zig").ExecutionCapabilities {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        return .{ .measured_resident_weights = self.resident_bytes, .max_active_requests = max_active_requests };
    }

    fn run(_: *anyopaque, _: []const backends.Tensor, _: std.mem.Allocator) anyerror![]backends.Tensor {
        return error.UnsupportedSessionRun;
    }

    fn info(_: *anyopaque) []const backends.TensorInfo {
        return &.{};
    }

    fn backend(_: *anyopaque) backends.BackendType {
        return .cuda;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        self.device.deinit();
        self.arena.deinit();
        self.allocator.destroy(self);
    }
};

// Encode ordinary text separately from the release's control tokens. Reject
// reserved IDs produced by tokenizers that recognize special strings in data.
fn appendTextIds(allocator: std.mem.Allocator, tokenizer: Tokenizer, ids: *std.ArrayList(i32), text: []const u8) !void {
    const start = ids.items.len;
    try tokenizer.encodeInto(allocator, text, ids);
    for (ids.items[start..]) |id| if (id < 0 or id >= core.end_of_text) return error.UnsupportedQwen4Request;
}

fn prompt(allocator: std.mem.Allocator, tokenizer: Tokenizer, messages: []const generation.Message) ![]i32 {
    if (messages.len == 0) return error.UnsupportedQwen4Request;
    var ids: std.ArrayList(i32) = .empty;
    errdefer ids.deinit(allocator);
    try ids.append(allocator, core.turn_start);
    try appendTextIds(allocator, tokenizer, &ids, "system\nReasoning effort is set to off.");
    try ids.append(allocator, core.turn_end);
    for (messages) |message| {
        if (message.hasImages() or message.hasAudio() or message.tool_calls != null or message.tool_call_id != null or message.content_is_null) return error.UnsupportedQwen4Request;
        const role = if (std.mem.eql(u8, message.role, "developer")) "system" else message.role;
        const assistant = std.mem.eql(u8, role, "assistant");
        if (!assistant and !std.mem.eql(u8, role, "user") and !std.mem.eql(u8, role, "system")) return error.UnsupportedQwen4Request;
        try appendTextIds(allocator, tokenizer, &ids, "\n");
        try ids.append(allocator, core.turn_start);
        var content: std.ArrayList(u8) = .empty;
        defer content.deinit(allocator);
        if (message.content_parts) |parts| {
            for (parts) |part| switch (part) {
                .text => |v| try content.appendSlice(allocator, v),
                else => return error.UnsupportedQwen4Request,
            };
        } else try content.appendSlice(allocator, message.content);
        if (assistant) {
            try appendTextIds(allocator, tokenizer, &ids, "assistant\n");
            try ids.appendSlice(allocator, &.{ core.think_start, core.think_end });
            try appendTextIds(allocator, tokenizer, &ids, std.mem.trim(u8, content.items, " \r\n\t"));
        } else {
            const body = try std.mem.concat(allocator, u8, &.{ role, "\n", content.items });
            defer allocator.free(body);
            try appendTextIds(allocator, tokenizer, &ids, body);
        }
        try ids.append(allocator, core.turn_end);
        if (ids.items.len > core.max_ctx) return error.InferenceInputTokensExceeded;
    }
    try appendTextIds(allocator, tokenizer, &ids, "\n");
    try ids.append(allocator, core.turn_start);
    try appendTextIds(allocator, tokenizer, &ids, "assistant\n");
    try ids.appendSlice(allocator, &.{ core.think_start, core.think_end });
    return ids.toOwnedSlice(allocator);
}

pub const Pipeline = struct {
    pub const serial_stream_checkpoints = true;
    allocator: std.mem.Allocator,
    resident: *Runtime,
    session: backends.Session,
    tokenizer: Tokenizer,
    control: Control,
    ids: []i32,
    layout: Decode.Layout,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub fn init(allocator: std.mem.Allocator, resident: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, limit: ?usize) !Pipeline {
        try control.check();
        if (config.temperature != 0 or config.frequency_penalty != 0 or config.presence_penalty != 0 or config.repetition_penalty != 1 or
            config.grammar != null or config.token_observer != null or config.cache_dtype != null or config.cache_compaction_ratio != null or
            config.kv_cache_mode != .exact_hybrid or config.prompt_cache_enabled or config.prompt_cache_key != null or config.draft_model != null or
            config.speculation_requested or config.enable_thinking == true or config.ignore_eos) return error.UnsupportedQwen4Request;
        if (config.max_tokens < 1 or config.max_tokens > core.max_ctx) return error.InferenceInputTokensExceeded;
        const ids = try prompt(allocator, tokenizer, messages);
        errdefer allocator.free(ids);
        if (ids.len > @min(limit orelse core.max_ctx, core.max_ctx)) return error.InferenceInputTokensExceeded;
        const rows: u32 = @intCast(ids.len);
        const layout = try Decode.Layout.init(rows, rows + @as(u32, @intCast(config.max_tokens)) - 1);
        return .{ .allocator = allocator, .resident = resident, .session = session, .tokenizer = tokenizer, .control = control, .ids = ids, .layout = layout };
    }

    pub fn deinit(self: *Pipeline) void {
        self.allocator.free(self.ids);
    }

    fn check(self: *Pipeline) !void {
        try self.control.check();
        if (self.continue_fn) |keep| if (!keep(self.continue_ctx.?)) return error.Cancelled;
    }

    pub fn generate(self: *Pipeline, _: []const generation.Message, _: generation.GenerationConfig) !generation.GenerationResult {
        return self.decode(null, null);
    }

    pub fn generateStreaming(self: *Pipeline, _: []const generation.Message, _: generation.GenerationConfig, ctx: *anyopaque, callback: generation.TokenCallback) !generation.GenerationResult {
        return self.decode(ctx, callback);
    }

    fn decode(self: *Pipeline, ctx: ?*anyopaque, callback: ?generation.TokenCallback) !generation.GenerationResult {
        try self.check();
        const gpu = &self.resident.device;
        try gpu.ctx.makeCurrent();
        const layout = self.layout;
        const output_limit = layout.capacity - layout.rows + 1;
        const session = self.session.withAdmissionControl(self.control);
        var permit = try session.admitRetainedStateWithWorkspace((layout.capacity + 1) * 4, layout.state, layout.total() - layout.state);
        defer permit.deinit();
        const slab = try gpu.allocateWithPurpose(layout.total(), .command_workspace);
        defer gpu.free(slab);
        var graph = layout.bind(gpu, &self.resident.model, slab, false);
        const prefill = try graph.capture(layout.rows);
        defer gpu.ctx.destroyGraphExec(prefill);
        const step = if (output_limit > 1) try graph.capture(1) else null;
        defer if (step != null) gpu.ctx.destroyGraphExec(step);
        defer gpu.sync() catch {};
        try gpu.clear(graph.states, layout.state);
        try gpu.clear(graph.pos, 4);
        try gpu.upload(graph.tokens, std.mem.sliceAsBytes(self.ids));
        var output: Utf8Text = .{};
        defer output.bytes.deinit(self.allocator);
        var ids: std.ArrayList(i32) = .empty;
        defer ids.deinit(self.allocator);
        var reason: []const u8 = "length";
        for (0..output_limit) |index| {
            try self.check();
            const id = try gpu.token(if (index == 0) prefill else step, graph.predictions + (self.ids.len + index) * 4);
            try self.check();
            if (id < 0 or id >= core.vocab_size) return error.InvalidToken;
            if (id == core.turn_end or id == core.end_of_text) {
                reason = "stop";
                break;
            }
            try ids.append(self.allocator, id);
            const piece = try self.tokenizer.decodeToken(self.allocator, id, index == 0);
            defer self.allocator.free(piece);
            const prior = output.bytes.items.len;
            for (piece) |b| try output.appendByte(self.allocator, b);
            if (callback) |emit| if (output.bytes.items.len > prior and !emit(ctx.?, output.bytes.items[prior..])) return error.Cancelled;
        }
        const bytes = try output.bytes.toOwnedSlice(self.allocator);
        errdefer self.allocator.free(bytes);
        const generated = try ids.toOwnedSlice(self.allocator);
        return .{ .allocator = self.allocator, .text = bytes, .token_ids = generated, .prompt_tokens = self.ids.len, .tokens_used = generated.len, .finish_reason = reason };
    }
};
