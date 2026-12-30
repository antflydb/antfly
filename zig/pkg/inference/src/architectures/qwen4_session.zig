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

//! Resident CUDA text generation for the qualified Qwen4-35B-A3B checkpoints.
const std = @import("std");
const platform = @import("antfly_platform");
const backends = @import("../backends/backends.zig");
const Manifest = @import("../models/manifest.zig").ModelManifest;
const Lookup = @import("../pipelines/resident_prompt_lookup.zig").State;
const DeviceBuffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const clock = @import("antfly_platform").time;
const generation = @import("../pipelines/generation.zig");
const Utf8Text = @import("../pipelines/utf8_text.zig").Utf8Text;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Device = @import("../ops/cuda/hybrid_decode.zig").Device;
const matching = @import("../ops/cuda/attention_match_pairs.zig");
const core = @import("qwen4_graph.zig");
const Decode = core.Graph(Device);
const sync = @import("antfly_platform").sync;
const PrefillQueue = @import("../runtime/embedding_scheduler.zig").Scheduler;
const plan_mod = @import("../plan/root.zig");
const resident_plan = @import("resident_plan.zig");
pub const max_active_requests = core.execution_streams;

pub const Effort = enum {
    off,
    low,
    high,
    xhigh,

    pub fn resolve(raw: ?std.json.Value, thinking: ?bool) !Effort {
        const value = raw orelse .null;
        if (value == .null) return if (thinking orelse false) .high else .off;
        if (value != .string) return error.InvalidQwen4Effort;
        const effort = std.meta.stringToEnum(Effort, value.string) orelse return error.InvalidQwen4Effort;
        if (thinking) |enabled| if (enabled != (effort != .off)) return error.ConflictingQwen4Effort;
        return effort;
    }
};

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    // Each graph capture needs its own stream, cuBLAS handle/workspace and
    // allocation ledger. All streams retain the same CUDA primary context.
    devices: [max_active_requests]Device,
    available: std.atomic.Value(u8),
    batch_gate: std.atomic.Mutex,
    batch_execution: std.Io.Mutex,
    pending_decode: ?*DecodeStep,
    next_request_id: std.atomic.Value(u64),
    /// Single-token steps through the plan executor
    /// (`ANTFLY_QWEN4_PLANNED_DECODE=1`; about 1% behind the request's own
    /// graph on a GB10); null runs the request's own graph.
    planned: ?*resident_plan.Planner = null,
    long_prefills: PrefillQueue,
    long_prefill_gate: std.atomic.Mutex,
    model: core.Model,
    mapped_table: core.nvfp4.MappedTable,
    resident_bytes: usize,

    // A captured batch embeds every participant's device addresses. Use an
    // invocation ID as well as a stable slot order: CUDA can recycle a freed
    // slab at the same address for a request with a different cache layout.
    const RequestGraphs = struct {
        graph: *Decode,
        id: u64,
        slot: u3,
        single: ?*anyopaque = null,
        replay_graphs: [core.execution_streams]?*anyopaque = @splat(null),
        draft_graphs: [core.execution_streams]?*anyopaque = @splat(null),
        verify_graphs: [core.execution_streams - 1]?*anyopaque = @splat(null),
        batch: ?*anyopaque = null,
        members: [max_active_requests]u64 = @splat(0),

        /// The plan executor's handle on this request's step.
        planned: ?*resident_plan.Planner = null,
        step: ?resident_plan.Step = null,

        fn deinit(self: *RequestGraphs) void {
            for (self.replay_graphs) |exec| self.graph.gpu.ctx.destroyGraphExec(exec);
            for (self.draft_graphs) |exec| self.graph.gpu.ctx.destroyGraphExec(exec);
            for (self.verify_graphs) |exec| self.graph.gpu.ctx.destroyGraphExec(exec);
            self.graph.gpu.ctx.destroyGraphExec(self.single);
            self.graph.gpu.ctx.destroyGraphExec(self.batch);
            if (self.planned) |planned| if (self.step) |step| planned.unregister(step);
        }
        fn singleToken(self: *RequestGraphs, prediction: u64) !i32 {
            if (self.planned) |planned| if (self.plannable()) return self.plannedToken(planned, prediction);
            if (self.single == null) self.single = try self.graph.capture(1);
            return self.graph.gpu.token(self.single, prediction);
        }

        fn draft(self: *RequestGraphs, lookup: *Lookup, base: usize, previous: usize, count: usize, workspace: u64) !usize {
            const graph = self.graph;
            const gpu = graph.gpu;
            if (previous == 0 or previous > base or count == 0 or count >= core.execution_streams or base + count >= graph.capacity)
                return error.InvalidSpeculativeState;
            lookup.started = clock.monotonicNs();
            const position: u32 = @intCast(base - previous);
            errdefer gpu.drainOrRestart();
            try gpu.upload(workspace, std.mem.asBytes(&position));
            var issued: usize = 0;
            for (0..count) |i| {
                if (i > 0 and lookup.stats.?.speculation_policy == .auto and !try graph.extendDraft(workspace, i == 1)) break;
                issued += 1;
                const rows: u32 = if (i == 0) @intCast(previous) else 1;
                if (rows > core.execution_streams) {
                    // Initial prompt KV is built just once.
                    try graph.draftForward(workspace, rows);
                    continue;
                }
                const exec = &self.draft_graphs[rows - 1];
                if (exec.* == null) {
                    try gpu.beginCapture();
                    graph.draftForward(workspace, rows) catch |err| {
                        gpu.abortCapture();
                        return err;
                    };
                    exec.* = try gpu.endCapture();
                }
                try gpu.ctx.launchGraph(exec.*);
            }
            lookup.stats.?.drafted_tokens += issued;
            return issued;
        }

        fn verify(self: *RequestGraphs, lookup: *Lookup, proposed: []const u32, base: usize, checkpoint: DeviceBuffer) !void {
            const graph = self.graph;
            const gpu = graph.gpu;
            const rows = proposed.len + 1;
            if (rows < 2 or rows > core.execution_streams or base + rows > graph.capacity or graph.external_kv == 0)
                return error.InvalidSpeculativeState;
            const exec = &self.verify_graphs[rows - 2];
            if (exec.* == null) exec.* = try graph.captureVerification(@intCast(rows));
            const state: DeviceBuffer = .{ .ptr = graph.states, .len = Decode.stateBytes(0), .borrowed = true };
            const first = (base + 1) * 4;
            var choices: [core.execution_streams]u32 = undefined;
            const predictions: DeviceBuffer = .{ .ptr = graph.predictions + first, .len = rows * 4, .borrowed = true };
            const preview = graph.replay_inputs != 0;
            errdefer gpu.drainOrRestart();
            if (!preview) {
                try gpu.upload(graph.tokens + first, std.mem.sliceAsBytes(proposed));
                try checkpoint.copyFromDevice(&gpu.ctx, state, state.len);
            }
            try gpu.ctx.launchGraph(exec.*);
            if (preview) {
                // The shifted draft cursor writes proposal i to reference[base+i].
                // Read it alongside the target choices after a single graph launch.
                const ids: DeviceBuffer = .{ .ptr = graph.reference + base * 4, .len = proposed.len * 4, .borrowed = true };
                try ids.copyIndexMetadataToHost(&gpu.ctx, std.mem.sliceAsBytes(lookup.proposals[0..proposed.len]));
            }
            try predictions.copyIndexMetadataToHost(&gpu.ctx, std.mem.sliceAsBytes(choices[0..rows]));
            try gpu.sync();
            const count = verifiedRows(proposed, choices[0..rows]);
            if (preview) {
                // KV is append-only. Commit just the rings and recurrent
                // matrices, even on a full match. No checkpoint is needed.
                const replay = &self.replay_graphs[count - 1];
                if (replay.* == null) replay.* = try graph.captureReplay(@intCast(count));
                try gpu.ctx.launchGraph(replay.*);
                try gpu.sync();
            } else if (count < rows) {
                try state.copyFromDevice(&gpu.ctx, checkpoint, state.len);
                const position: u32 = @intCast(base);
                try gpu.upload(graph.pos, std.mem.asBytes(&position));
                if (self.single == null) self.single = try graph.capture(1);
                for (0..count) |_| try gpu.ctx.launchGraph(self.single);
                try predictions.copyIndexMetadataToHost(&gpu.ctx, std.mem.sliceAsBytes(choices[0..count]));
                try gpu.sync();
            }
            try lookup.verified(proposed, choices[0..count]);
        }

        /// GGUF weights on the F16 cache, without cache matching: the
        /// kernels a step launches are the same every time.
        fn plannable(self: *const RequestGraphs) bool {
            return self.graph.model.* != .modelopt and !self.graph.fp8 and !self.graph.shared_kv and self.graph.history_hooks == null;
        }

        /// One token as a planned forward on the plan backend's stream: the
        /// request's stages (`Decode.stage`) through `residentStage`. They
        /// read the position and the last token from device state, so the
        /// plan relaunches the step as one graph from its third token on.
        fn plannedToken(self: *RequestGraphs, planned: *resident_plan.Planner, prediction: u64) !i32 {
            planned.lock();
            defer planned.unlock();
            const device = self.graph.gpu;
            // The plan's frames record the backend's stream.
            const own = device.ctx.stream;
            device.ctx.stream = planned.stream();
            defer device.ctx.stream = own;
            const registered = self.step orelse made: {
                self.step = try planned.register(self.graph, runStage, self.graph.states);
                break :made self.step.?;
            };
            try planned.run(registered, Decode.stages, plan_mod.key("qwen4-step", &.{@intCast(registered.id)}));
            return device.awaitToken(prediction);
        }

        fn runStage(context: *anyopaque, stage: u32) anyerror!void {
            const graph: *Decode = @ptrCast(@alignCast(context));
            try graph.stage(stage);
        }
    };

    fn plannedDecodeRequested() bool {
        return @import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_PLANNED_DECODE");
    }

    const DecodeStep = struct {
        request: *RequestGraphs,
        prediction: u64,
        io: std.Io,
        peers: [max_active_requests - 1]*DecodeStep = undefined,
        peers_len: usize = 0,
        done: std.Io.Event = .unset,
        result: anyerror!i32 = error.IncompleteDecodeStep,
    };

    pub fn load(allocator: std.mem.Allocator, manifest: *const Manifest) !backends.Session {
        const self = try allocator.create(Runtime);
        errdefer allocator.destroy(self);
        self.allocator = allocator;
        self.arena = .init(allocator);
        errdefer self.arena.deinit();
        var initialized: usize = 0;
        errdefer for (self.devices[0..initialized]) |*device| device.deinit();
        for (&self.devices) |*device| {
            try device.initWithNvfp4(allocator, !manifest.usesGgufWeights());
            initialized += 1;
            if (device.ctx.ctx != self.devices[0].ctx.ctx) return error.InvalidCudaState;
        }
        self.mapped_table = .{};
        // Construction has no graph readers. Roll back partial maps while
        // the allocating context and its accounting ledger are still live.
        errdefer self.mapped_table.deinit(&self.devices[0]);
        self.batch_gate = .unlocked;
        self.batch_execution = .init;
        self.pending_decode = null;
        self.next_request_id = .init(1);
        self.long_prefills = .{};
        self.long_prefill_gate = .unlocked;
        self.available = .init((1 << max_active_requests) - 1);
        var threaded = std.Io.Threaded.init(allocator, .{});
        defer threaded.deinit();
        self.model = if (manifest.usesGgufWeights())
            try core.Model.load(threaded.io(), allocator, self.arena.allocator(), manifest.gguf_path.?, &self.devices[0])
        else
            .{ .modelopt = try core.nvfp4.loadDense(allocator, self.arena.allocator(), manifest, &self.devices[0], @import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_CUDA_Q8_DENSE"), core.nvfp4.draftRequested(), &self.mapped_table) };
        if (self.model == .modelopt and self.model.modelopt.needs_dense_staging) {
            for (&self.devices) |*device| {
                device.dense_staging = try device.allocateWithPurpose(core.nvfp4.dense_staging_bytes, .command_workspace);
            }
        }
        self.planned = null;
        if (plannedDecodeRequested() and manifest.usesGgufWeights()) self.planned = resident_plan.Planner.create(allocator, null) catch |err| blk: {
            std.log.warn("Qwen4 planned decode unavailable: {s}", .{@errorName(err)});
            break :blk null;
        };
        errdefer if (self.planned) |planned| planned.destroy(allocator);
        self.resident_bytes = 0;
        for (&self.devices) |*device| self.resident_bytes += device.ctx.device_allocations.snapshot().physical_live;
        // The device boundary budget includes mapped banks. The managed
        // session already retains their page charge on the host tier.
        self.resident_bytes = try std.math.sub(usize, self.resident_bytes, self.mapped_table.charged);
        std.log.info("Qwen4 mapped read-only weight bytes={d}", .{self.mapped_table.charged});
        std.log.info("loaded Qwen4 native CUDA graph on SM121 with {d} resident bytes and up to {d} FP8 context positions", .{ self.resident_bytes, core.fp8_max_ctx });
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

    fn acquireDevice(self: *Runtime) !u3 {
        var available = self.available.load(.acquire);
        while (available != 0) {
            const slot: u3 = @intCast(@ctz(available));
            const bit = @as(u8, 1) << slot;
            available = self.available.cmpxchgWeak(available, available & ~bit, .acquire, .monotonic) orelse return slot;
        }
        return error.ResourceLimitExceeded;
    }

    fn runBatch(steps: []const *DecodeStep) !void {
        if (steps.len == 1) {
            steps[0].result = try steps[0].request.singleToken(steps[0].prediction);
            return;
        }
        var by_slot: [max_active_requests]?*DecodeStep = @splat(null);
        for (steps) |step| by_slot[step.request.slot] = step;
        var graphs: [max_active_requests]*Decode = undefined;
        var ids: [max_active_requests]u64 = @splat(0);
        var ordered: [max_active_requests]*DecodeStep = undefined;
        var n: usize = 0;
        for (by_slot) |entry| {
            const step = entry orelse continue;
            graphs[n] = step.request.graph;
            ids[n] = step.request.id;
            ordered[n] = step;
            n += 1;
        }
        const owner = ordered[0].request;
        const gpu = owner.graph.gpu;
        try gpu.ctx.makeCurrent();
        if (owner.batch == null or !std.mem.eql(u64, &owner.members, &ids)) {
            try gpu.ctx.destroyGraphExecChecked(&owner.batch);
            owner.batch = try Decode.captureBatch(graphs[0..n]);
            owner.members = ids;
        }
        var results: [max_active_requests]i32 = undefined;
        // A partial readback can still target this stack or a peer's buffers.
        // Drain the submitting stream before releasing any participant.
        errdefer gpu.drainOrRestart();
        try gpu.ctx.launchGraph(owner.batch);
        for (ordered[0..n], results[0..n]) |step, *result| try gpu.readToken(step.prediction, result);
        try gpu.sync();
        for (ordered[0..n], results[0..n]) |step, result| step.result = result;
    }

    fn nextToken(self: *Runtime, request: *RequestGraphs, prediction: u64, io: std.Io) !i32 {
        var step: DecodeStep = .{ .request = request, .prediction = prediction, .io = io };
        sync.lockYielding(&self.batch_gate);
        if (self.pending_decode) |leader| {
            leader.peers[leader.peers_len] = &step;
            leader.peers_len += 1;
            if (leader.peers_len == leader.peers.len) self.pending_decode = null;
            self.batch_gate.unlock();
            // Participants own their state until result readback even when
            // the HTTP client disconnects during this step.
            step.done.waitUncancelable(io);
            return step.result;
        }
        self.pending_decode = &step;
        self.batch_gate.unlock();

        self.batch_execution.lockUncancelable(io);
        defer self.batch_execution.unlock(io);
        sync.lockYielding(&self.batch_gate);
        if (step.peers_len < step.peers.len) {
            self.batch_gate.unlock();
            std.Io.sleep(io, .fromMicroseconds(200), .awake) catch {};
            sync.lockYielding(&self.batch_gate);
        }
        if (self.pending_decode == &step) self.pending_decode = null;
        self.batch_gate.unlock();

        var steps: [max_active_requests]*DecodeStep = undefined;
        steps[0] = &step;
        const peers = step.peers[0..step.peers_len];
        @memcpy(steps[1..][0..peers.len], peers);
        const result = runBatch(steps[0 .. 1 + peers.len]);
        for (peers) |peer| {
            if (result) |_| {} else |err| peer.result = err;
            peer.done.set(peer.io);
        }
        try result;
        return step.result;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (self.planned) |planned| planned.destroy(self.allocator);
        if (self.mapped_table.count != 0) {
            for (&self.devices) |*device| device.drainOrRestart();
            self.mapped_table.deinit(&self.devices[0]);
        }
        for (&self.devices) |*device| device.deinit();
        self.arena.deinit();
        self.allocator.destroy(self);
    }
};

// Encode ordinary text separately from the release's control tokens. Reject
// reserved IDs produced by tokenizers that recognize special strings in data.
pub fn appendTextIds(allocator: std.mem.Allocator, tokenizer: Tokenizer, ids: *std.ArrayList(i32), text: []const u8) !void {
    const start = ids.items.len;
    try tokenizer.encodeInto(allocator, text, ids);
    for (ids.items[start..]) |id| if (id < 0 or id >= core.end_of_text) return error.UnsupportedQwen4Request;
}

pub fn prompt(allocator: std.mem.Allocator, tokenizer: Tokenizer, messages: []const generation.Message, effort: Effort, context_limit: usize) ![]i32 {
    if (messages.len == 0) return error.UnsupportedQwen4Request;
    var ids: std.ArrayList(i32) = .empty;
    errdefer ids.deinit(allocator);
    try ids.append(allocator, core.turn_start);
    const instruction = switch (effort) {
        inline else => |level| "system\nReasoning effort is set to " ++ @tagName(level) ++ ".",
    };
    try appendTextIds(allocator, tokenizer, &ids, instruction);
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
            try ids.append(allocator, core.think_start);
            if (message.reasoning_content) |reasoning| try appendTextIds(allocator, tokenizer, &ids, try @import("jinja").Eval.trimWhitespace(reasoning));
            try ids.append(allocator, core.think_end);
            try appendTextIds(allocator, tokenizer, &ids, try @import("jinja").Eval.trimWhitespace(content.items));
        } else {
            const body = try std.mem.concat(allocator, u8, &.{ role, "\n", content.items });
            defer allocator.free(body);
            try appendTextIds(allocator, tokenizer, &ids, body);
        }
        try ids.append(allocator, core.turn_end);
        if (ids.items.len > context_limit) return error.InferenceInputTokensExceeded;
    }
    try appendTextIds(allocator, tokenizer, &ids, "\n");
    try ids.append(allocator, core.turn_start);
    try appendTextIds(allocator, tokenizer, &ids, "assistant\n");
    try ids.append(allocator, core.think_start);
    if (effort == .off) try ids.append(allocator, core.think_end);
    return ids.toOwnedSlice(allocator);
}

fn verifiedRows(proposed: []const u32, choices: []const u32) usize {
    for (proposed, 0..) |id, i| if (id != choices[i]) return i + 1;
    return proposed.len + 1;
}

test "Qwen4 prompt lookup replay consumes the anchor and matching inputs only" {
    try built_architectures.skipUnless(.qwen4);
    const proposal = [_]u32{ 3, 4, 5 };
    try std.testing.expectEqual(1, verifiedRows(&proposal, &.{ 0, 4, 5, 6 }));
    try std.testing.expectEqual(2, verifiedRows(&proposal, &.{ 3, 0, 5, 6 }));
    try std.testing.expectEqual(4, verifiedRows(&proposal, &.{ 3, 4, 5, 6 }));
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
    effort: Effort,
    match_plan: ?matching.Plan,
    reasoning_ctx: ?*anyopaque = null,
    reasoning_callback: ?generation.TokenCallback = null,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub fn init(allocator: std.mem.Allocator, resident: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, limit: ?usize) !Pipeline {
        try control.check();
        if (config.temperature != 0 or config.frequency_penalty != 0 or config.presence_penalty != 0 or config.repetition_penalty != 1 or
            config.grammar != null or config.token_observer != null or config.cache_compaction_ratio != null or
            config.kv_cache_mode != .exact_hybrid or config.prompt_cache_enabled or config.prompt_cache_key != null or config.draft_model != null or
            (config.speculation_requested and (resident.model != .modelopt or resident.model.modelopt.draft == null)) or config.ignore_eos) return error.UnsupportedQwen4Request;
        const fp8 = if (config.cache_dtype) |dtype| blk: {
            if (std.mem.eql(u8, dtype, "fp8")) break :blk true;
            if (std.mem.eql(u8, dtype, "f16")) break :blk false;
            return error.UnsupportedQwen4Request;
        } else false;
        if (fp8 and config.kv_cache_mode_explicit) return error.UnsupportedQwen4Request;
        const context_limit: u32 = if (fp8) core.fp8_max_ctx else core.max_ctx;
        if (config.max_tokens < 1 or config.max_tokens > context_limit) return error.InferenceInputTokensExceeded;
        const effort = try Effort.resolve(config.reasoning_effort, config.enable_thinking);
        const ids = try prompt(allocator, tokenizer, messages, effort, context_limit);
        errdefer allocator.free(ids);
        if (ids.len > @min(limit orelse context_limit, context_limit)) return error.InferenceInputTokensExceeded;
        const rows: u32 = @intCast(ids.len);
        const layout = try Decode.Layout.initCache(rows, rows + @as(u32, @intCast(config.max_tokens)) - 1, fp8);
        const match_plan = if (config.max_tokens > 1 and config.cache_dtype == null and !config.kv_cache_mode_explicit)
            matching.requested(.grouped_f16_d256, layout.rows, layout.capacity, 128)
        else
            null;
        return .{ .allocator = allocator, .resident = resident, .session = session, .tokenizer = tokenizer, .control = control, .ids = ids, .layout = layout, .effort = effort, .match_plan = match_plan };
    }

    pub fn deinit(self: *Pipeline) void {
        self.allocator.free(self.ids);
    }

    fn check(self: *Pipeline) !void {
        try self.control.check();
        if (self.continue_fn) |keep| if (!keep(self.continue_ctx.?)) return error.Cancelled;
    }

    pub fn generate(self: *Pipeline, _: []const generation.Message, config: generation.GenerationConfig) !generation.GenerationResult {
        return self.decode(config, null, null);
    }

    pub fn generateStreaming(self: *Pipeline, _: []const generation.Message, config: generation.GenerationConfig, ctx: *anyopaque, callback: generation.TokenCallback) !generation.GenerationResult {
        return self.decode(config, ctx, callback);
    }

    fn afterRotary(raw: *anyopaque, slot: u32, query: u64, k: u64, v: u64, pos: u64, rows: u32) !?core.AttentionHistory {
        const cache: *matching.Cache = @ptrCast(@alignCast(raw));
        if (!cache.active) {
            try cache.observe(slot, 0, rows, matching.region(query, @as(usize, rows) * 16 * 256 * 4));
        } else if (cache.plan.mode == .snapkv) {
            try cache.appendSnapPositioned(slot, k, v, pos);
            const view = cache.snapPlanes(slot);
            return .{ .k = view.key.ptr, .v = view.value.ptr, .pos = cache.snapPosition(), .capacity = cache.plan.capacity - cache.plan.removed() };
        } else {
            try cache.expand(slot, 0, pos);
            try cache.append(slot, .{ .key = matching.region(k, cache.plan.planeBytes()), .value = matching.region(v, cache.plan.planeBytes()) }, 0, 1, pos);
        }
        return null;
    }

    fn decode(self: *Pipeline, config: generation.GenerationConfig, ctx: ?*anyopaque, callback: ?generation.TokenCallback) !generation.GenerationResult {
        try self.check();
        const stream_slot = try self.resident.acquireDevice();
        defer _ = self.resident.available.fetchOr(@as(u8, 1) << stream_slot, .release);
        const gpu = &self.resident.devices[stream_slot];
        try gpu.ctx.makeCurrent();
        var layout = self.layout;
        const output_limit = layout.capacity - self.ids.len + 1;
        const plan = self.match_plan;
        const session = self.session.withAdmissionControl(self.control);
        const started = clock.monotonicNs();
        const unavailable: ?[]const u8 = if (plan != null)
            "attention_matching"
        else if (layout.fp8)
            "fp8_cache"
        else if (!Decode.canBatch(layout))
            "short_prompt"
        else
            null;
        var lookup = if (config.speculation_requested)
            try Lookup.initMtp(config, core.execution_streams - 1, unavailable)
        else
            try Lookup.init(config, core.execution_streams - 1, unavailable);
        const mtp = config.speculation_requested and lookup.enabled();
        defer lookup.deinit(self.allocator);
        const metadata = (layout.capacity + 1) * 4 + lookup.hostBytes(layout.capacity + 1);
        const checkpoint_bytes = if (lookup.enabled() and !mtp) Decode.stateBytes(0) else 0;
        const rollback_bytes = checkpoint_bytes + if (mtp) Decode.kvBytes(layout.capacity) + 256 + Decode.replay_bytes + 255 else 0;
        const separate_scratch = layout.fp8 and self.resident.model == .modelopt and self.ids.len > layout.rows;
        // Queue before reserving prefill memory. Keep the FIFO turn through
        // scratch release so the next request sees the returned capacity.
        var turn: PrefillQueue.Waiter = .{};
        if (self.ids.len > core.max_ctx)
            try self.resident.long_prefills.selectReady(&turn, &self.resident.long_prefill_gate, self.control);
        defer PrefillQueue.leave(&turn);
        var permit = admit: {
            if (separate_scratch) {
                const wide = try Decode.Layout.initPacket(@intCast(self.ids.len), layout.capacity, true, core.grouped_fp8_chunk_rows);
                const workspace = wide.total() - wide.state;
                if (try session.fitsRetainedStateWithWorkspace(metadata, wide.state, workspace)) {
                    const attempt = session.withAdmissionFailure(null);
                    if (attempt.admitRetainedStateWithWorkspace(metadata, wide.state, workspace)) |p| {
                        layout = wide;
                        break :admit p;
                    } else |err| {
                        if (err != error.ResourceTemporarilyUnavailable and err != error.ResourceLimitExceeded) return err;
                    }
                }
            }
            break :admit try session.admitRetainedStateWithWorkspace(metadata, layout.state, layout.total() - layout.state + rollback_bytes + if (plan) |p| p.extraBytes() else 0);
        };
        defer permit.deinit();
        try lookup.start(self.allocator, self.ids, output_limit);
        var cache: ?matching.Cache = if (plan) |p| try matching.Cache.init(&gpu.ctx, p) else null;
        defer if (cache) |*owner| owner.deinit();
        var bank: u64 = 0;
        if (layout.fp8) {
            bank = try gpu.allocateWithPurpose(10 * core.fp8LayerBytes(layout.capacity), .kv_state);
            layout.state = Decode.stateBytes(0);
        } else if (lookup.enabled()) {
            // Keep the existing KV allocation outside the rollback image.
            bank = try gpu.allocateWithPurpose(layout.state - Decode.stateBytes(0), .kv_state);
            layout.state = Decode.stateBytes(0);
        } else if (plan) |p| {
            bank = try gpu.allocateWithPurpose(p.exactBytes(), .kv_state);
            layout.state = Decode.stateBytes(0);
        }
        defer if (bank != 0) gpu.free(bank);
        const inline_scratch = if (separate_scratch) 0 else layout.scratch;
        const slab = try gpu.allocateWithPurpose(layout.total() - layout.scratch + inline_scratch + rollback_bytes, .command_workspace);
        const checkpoint: DeviceBuffer = .{ .ptr = slab + layout.total(), .len = checkpoint_bytes, .borrowed = true };
        defer gpu.free(slab);
        var scratch = if (separate_scratch) try gpu.allocateWithPurpose(layout.scratch, .command_workspace) else slab;
        defer if (separate_scratch and scratch != 0) gpu.free(scratch);
        var graph = layout.bindWithState(gpu, &self.resident.model, scratch, slab + inline_scratch, false);
        graph.external_kv = bank;
        graph.retain_hidden = mtp;
        const draft_workspace = std.mem.alignForward(u64, checkpoint.ptr + checkpoint.len, 256);
        if (mtp) {
            graph.replay_inputs = draft_workspace + 256 + Decode.kvBytes(layout.capacity);
            if (@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_CUDA_MTP_SHORTLIST")) graph.draft_vocab = 65536;
        }
        graph.dense_staging = gpu.dense_staging;
        if (cache) |*owner| graph.history_hooks = .{ .context = owner, .after_rotary = afterRotary };
        defer gpu.drainOrRestart();
        try gpu.clear(graph.states, layout.state);
        try gpu.clear(graph.pos, 4);
        try gpu.upload(graph.tokens, std.mem.sliceAsBytes(self.ids));
        const first = blk: {
            // A sparse prompt alone saturates prefill. Let it reach first text
            // before admitting the next long prefill. Decode and short prompts
            // keep using their own streams throughout.
            if (self.ids.len > core.max_ctx)
                try PrefillQueue.acquireSelected(&turn, self.control);
            defer PrefillQueue.releaseGate(&turn);
            var remaining: u32 = @intCast(self.ids.len);
            if (remaining > layout.rows) {
                graph.prefill_continues = true;
                const chunk = try graph.capture(layout.rows);
                defer gpu.ctx.destroyGraphExec(chunk);
                while (remaining > layout.rows) {
                    try self.check();
                    try gpu.ctx.launchGraph(chunk);
                    try gpu.sync();
                    remaining -= layout.rows;
                }
                graph.prefill_continues = false;
            }
            if (layout.fp8 and remaining > core.fp8_chunk_rows) {
                // The large packet is available only for grouped ModelOpt
                // prefill. Preserve the final 256-row boundary and tail.
                const prefix = (remaining - 1) / core.fp8_chunk_rows * core.fp8_chunk_rows;
                graph.prefill_continues = true;
                try graph.forward(prefix);
                graph.prefill_continues = false;
                remaining -= prefix;
            }
            // ANTFLY_QWEN4_DUMP=1 prints stage statistics, which needs the
            // prefill to run rather than be captured.
            if ((self.resident.model == .modelopt and (!layout.fp8 or self.ids.len < core.nvfp4_group_min_rows)) or
                @import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_DUMP"))
            {
                // The final prompt packet executes only once per request.
                try graph.forward(remaining);
                break :blk try gpu.awaitToken(graph.predictions + self.ids.len * 4);
            }
            const prefill = try graph.capture(remaining);
            defer gpu.ctx.destroyGraphExec(prefill);
            break :blk try gpu.token(prefill, graph.predictions + self.ids.len * 4);
        };
        if (separate_scratch) {
            // First-token readback synchronized the stream and prefill graph
            // executables are destroyed. KV, recurrent state and IDs stay put.
            try gpu.freeChecked(scratch);
            scratch = 0;
            const small = try Decode.Layout.initCache(Decode.batch_scratch_rows, layout.capacity, true);
            const retained_scratch = if (output_limit > 1) small.scratch else 0;
            if (retained_scratch > 0) scratch = try gpu.allocateWithPurpose(retained_scratch, .command_workspace);
            graph.slab = scratch;
            graph.offsets = small.offsets;
            if (permit.lease) |*lease| {
                var kept = lease.amounts;
                kept.backend_scratch_bytes -= layout.scratch - retained_scratch;
                lease.retain(kept) catch |err| switch (err) {
                    // An external quota owner can refuse a reduction. Its
                    // original lease still covers decode and releases on exit.
                    error.ResourceTemporarilyUnavailable, error.ResourceLimitExceeded => {},
                    else => return err,
                };
            }
        }
        PrefillQueue.leave(&turn);
        if (cache) |*owner| {
            const n = owner.plan.planeBytes();
            for (0..10) |slot| {
                try self.check();
                const k = bank + 2 * slot * n;
                try owner.fit(@intCast(slot), .{ .key = matching.region(k, n), .value = matching.region(k + n, n) });
            }
            if (try owner.finish()) {
                try gpu.freeChecked(bank);
                bank = 0;
                graph.external_kv = owner.planes().key.ptr;
                graph.shared_kv = true;
            } else graph.history_hooks = null;
            if (permit.lease) |*lease| try owner.plan.retainDecodeLease(lease, owner);
        }
        var graphs: Runtime.RequestGraphs = .{ .graph = &graph, .slot = stream_slot, .id = self.resident.next_request_id.fetchAdd(1, .monotonic), .planned = self.resident.planned };
        defer graphs.deinit();
        const decoded_at = clock.monotonicNs();
        var in_thought = self.effort != .off;
        var thought: Utf8Text = .{};
        defer thought.bytes.deinit(self.allocator);
        var output: Utf8Text = .{};
        defer output.bytes.deinit(self.allocator);
        var ids: std.ArrayList(i32) = .empty;
        defer ids.deinit(self.allocator);
        var reason: []const u8 = "length";
        for (0..output_limit) |index| {
            try self.check();
            const id: i32 = if (index == 0) first else blk: {
                if (lookup.pending()) |id| break :blk @intCast(id);
                if (mtp and lookup.enabled() and output_limit - index >= 2) {
                    const base = self.ids.len + index - 1;
                    const previous = if (index == 1) self.ids.len else lookup.count;
                    const count = @min(lookup.limit, output_limit - index - 1);
                    const issued = try graphs.draft(&lookup, base, previous, count, draft_workspace);
                    try graphs.verify(&lookup, lookup.proposals[0..issued], base, checkpoint);
                    break :blk @intCast(lookup.pending().?);
                }
                if (lookup.propose(output_limit - index)) |proposal| {
                    try graphs.verify(&lookup, proposal, self.ids.len + index - 1, checkpoint);
                    break :blk @intCast(lookup.pending().?);
                }
                const before = lookup.ordinaryStart(index);
                defer lookup.ordinaryEnd(before);
                const prediction = graph.predictions + (self.ids.len + index) * 4;
                if (!mtp and !graph.shared_kv and Decode.canBatch(layout) and self.control.io != null and @popCount(self.resident.available.load(.acquire)) < max_active_requests - 1)
                    break :blk try self.resident.nextToken(&graphs, prediction, self.control.io.?);
                break :blk try graphs.singleToken(prediction);
            };
            try self.check();
            if (id < 0 or id >= core.vocab_size) return error.InvalidToken;
            if (id == core.turn_end or id == core.end_of_text) {
                reason = "stop";
                break;
            }
            try ids.append(self.allocator, id);
            lookup.commit(@intCast(id));
            if (id == core.think_end or id == core.think_start) {
                in_thought = id == core.think_start;
                thought.pending_len = 0;
                output.pending_len = 0;
                continue;
            }
            const channel = if (in_thought) &thought else &output;
            const emit_ctx = if (in_thought) self.reasoning_ctx else ctx;
            const emit_fn = if (in_thought) self.reasoning_callback else callback;
            const piece = try self.tokenizer.decodeToken(self.allocator, id, index == 0);
            defer self.allocator.free(piece);
            const prior = channel.bytes.items.len;
            for (piece) |b| try channel.appendByte(self.allocator, b);
            if (emit_fn) |emit| if (channel.bytes.items.len > prior and !emit(emit_ctx.?, channel.bytes.items[prior..])) return error.Cancelled;
        }
        var result = try finishResult(self.allocator, &output.bytes, &thought.bytes, &ids, self.ids.len, reason);
        result.speculative = lookup.stats;
        if (@import("antfly_platform").env.getenvBool("ANTFLY_SERVER_GENERATE_TIMING")) {
            std.log.info("Qwen4 prompt={d} output={d} prefill_us={d} decode_us={d}", .{
                self.ids.len, result.tokens_used, (decoded_at -| started) / std.time.ns_per_us, (clock.monotonicNs() -| decoded_at) / std.time.ns_per_us,
            });
            if (lookup.stats) |stats| std.log.info("Qwen4 draft={s} rounds={d} proposed={d} matched={d} bonuses={d} corrections={d}", .{
                stats.draft_source, stats.rounds, stats.drafted_tokens, stats.matched_draft_tokens, stats.bonus_tokens, stats.correction_tokens,
            });
        }
        result.timing_ms = .{ .prefill = (decoded_at -| started) / std.time.ns_per_ms, .decode = (clock.monotonicNs() -| decoded_at) / std.time.ns_per_ms };
        return result;
    }
};

fn finishResult(allocator: std.mem.Allocator, output: *std.ArrayList(u8), thought: *std.ArrayList(u8), ids: *std.ArrayList(i32), prompt_tokens: usize, reason: []const u8) !generation.GenerationResult {
    var result: generation.GenerationResult = .{
        .allocator = allocator,
        .text = try output.toOwnedSlice(allocator),
        .prompt_tokens = prompt_tokens,
        .tokens_used = ids.items.len,
        .finish_reason = reason,
    };
    errdefer result.deinit();
    if (thought.items.len != 0) result.reasoning_text = try thought.toOwnedSlice(allocator);
    result.token_ids = try ids.toOwnedSlice(allocator);
    return result;
}

test "Qwen4 result releases each transferred buffer on allocation failure" {
    try built_architectures.skipUnless(.qwen4);
    const Case = struct {
        fn check(a: std.mem.Allocator) !void {
            var output: std.ArrayList(u8) = .empty;
            defer output.deinit(a);
            var thought: std.ArrayList(u8) = .empty;
            defer thought.deinit(a);
            var ids: std.ArrayList(i32) = .empty;
            defer ids.deinit(a);
            try output.appendSlice(a, "answer");
            try thought.appendSlice(a, "thought");
            try ids.append(a, 3);
            var result = try finishResult(a, &output, &thought, &ids, 1, "length");
            defer result.deinit();
            try std.testing.expectEqualStrings("answer", result.text);
            try std.testing.expectEqualStrings("thought", result.reasoning_text.?);
            try std.testing.expectEqualSlices(i32, &.{3}, result.token_ids.?);
        }
    };
    // Force the toOwnedSlice calls to allocate after shrinking is declined.
    var no_remap = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try platform.allocator.checkAllAllocationFailures(no_remap.allocator(), Case.check, .{});
}

const built_architectures = @import("built.zig");
