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

//! Inkling 2 served from the ops forward (`inkling2_ops.zig`) on a
//! `ComputeBackend` (CUDA or Metal) through a recorded plan: chat prompts
//! with images (`inkling2_ops_prompt.zig`, the ops vision tower) appended
//! in wide chunks, then greedy or sampled decode one token a step.
//!
//! Opt-in while it is qualified against the resident sessions
//! (`inkling2_session.zig`, `inkling2_session_metal.zig`):
//! `ANTFLY_INKLING2_OPS_SESSION=1` loads it in their place. Up to
//! `max_active_requests` requests run at once: each prefills alone, and
//! plain greedy requests then decode together, one batched step of every
//! waiting request a token (`inkling2_ops.stepBatch`). Greedy requests may
//! instead draft from the prompt (`prompt_lookup`): a several-row step
//! verifies each proposal. No DSpark speculation or KV matching yet.

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const inkling2 = @import("inkling2_ops.zig");
const vision_ops = @import("inkling2_vision.zig");
const prompt_ops = @import("inkling2_ops_prompt.zig");
const chat = @import("inkling2_chat.zig");
const plan_mod = @import("../plan/root.zig");
const generation = @import("../pipelines/generation.zig");
const backends = @import("../backends/backends.zig");
const Manifest = @import("../models/manifest.zig").ModelManifest;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const opener = @import("../native_inkling2_ops.zig");
const Lookup = @import("../pipelines/resident_prompt_lookup.zig").State;
const sync = platform.sync;
const clock = platform.time;

pub const max_active_requests = inkling2.max_batch_lanes;

/// One greedy request's next token, waiting for a batched step.
const Slot = struct {
    seq: *inkling2.Sequence,
    token: u32,
    result: u32 = 0,
    failure: ?anyerror = null,
    done: std.atomic.Value(bool) = .init(false),
};

/// Rows of one prompt append: the widest the paged attention's prefill
/// tiles take.
pub const prefill_rows = 2304;

pub const ChatOptions = chat.ChatOptions;

/// Whether this process serves Inkling 2 from the ops forward.
pub fn requested() bool {
    return platform.env.getenvBool("ANTFLY_INKLING2_OPS_SESSION");
}

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    kind: opener.Backend,
    opened: opener.Opened,
    model: inkling2.Model,
    /// Loaded by the first request with an image and kept until close.
    tower: ?vision_ops.Vision = null,
    plan: ?*plan_mod.PlanCompute = null,
    config_path: []u8,
    shard_path: []u8,
    eos: u32,
    /// Held for every device call: prefill, a step, a sequence's setup and
    /// release.
    gate: std.atomic.Mutex = .unlocked,
    /// Greedy requests waiting for the next batched step.
    pending_lock: std.atomic.Mutex = .unlocked,
    pending: [max_active_requests]*Slot = undefined,
    pending_count: usize = 0,

    pub fn load(allocator: std.mem.Allocator, manifest: *const Manifest, kind: opener.Backend) !backends.Session {
        if (manifest.inkling2_adapter_config_path != null) return error.UnsupportedInkling2AdapterBackend;
        const config_path = manifest.config_path orelse return error.NoModelFileFound;
        const shard_path = manifest.inkling2_shard_path orelse return error.NoModelFileFound;
        var source = try checkpoint.Checkpoint.openFiles(allocator, config_path, shard_path);
        defer source.deinit();
        const self = try allocator.create(Runtime);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .kind = kind,
            .opened = undefined,
            .model = undefined,
            .config_path = try allocator.dupe(u8, config_path),
            .shard_path = undefined,
            .eos = source.config.value.eos_token_id,
        };
        errdefer allocator.free(self.config_path);
        self.shard_path = try allocator.dupe(u8, shard_path);
        errdefer allocator.free(self.shard_path);
        self.opened = try opener.open(allocator, std.Io.Threaded.global_single_threaded.io(), kind);
        errdefer self.opened.close(allocator);
        self.model = try inkling2.Model.load(&self.opened.cb, allocator, &source);
        errdefer self.model.deinit(&self.opened.cb);
        if (platform.env.getenvBoolDefault("ANTFLY_INKLING2_OPS_PLAN", true)) {
            var options = plan_mod.optionsFor(&self.opened.cb);
            options.adopt_foreign = true;
            self.plan = plan_mod.PlanCompute.create(allocator, self.opened.cb, options) catch |err| blk: {
                std.log.warn("Inkling ops plan unavailable: {s}", .{@errorName(err)});
                break :blk null;
            };
        }
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn fromSession(session: backends.Session) ?*Runtime {
        return if (session.vtable == &vtable) @ptrCast(@alignCast(session.ptr)) else null;
    }

    fn cb(self: *Runtime) *const ops.ComputeBackend {
        return &self.opened.cb;
    }

    /// The tower, read from the checkpoint on first use. The caller holds
    /// the gate.
    fn loadTower(self: *Runtime) !*const vision_ops.Vision {
        if (self.tower) |*tower| return tower;
        var source = try checkpoint.Checkpoint.openFiles(self.allocator, self.config_path, self.shard_path);
        defer source.deinit();
        self.tower = try vision_ops.Vision.load(self.cb(), &source);
        return &self.tower.?;
    }

    const vtable: backends.Session.VTable = .{
        .executionCapabilities = executionCapabilities,
        .run = run,
        .inputInfo = tensorInfo,
        .outputInfo = tensorInfo,
        .backend = backend,
        .close = close,
    };

    /// `token` of `seq` through the next batched step and the greedy token
    /// after it. Whichever waiting request takes the gate first runs one
    /// step of every request waiting then.
    fn stepGreedy(self: *Runtime, allocator: std.mem.Allocator, seq: *inkling2.Sequence, token: u32) !u32 {
        var slot: Slot = .{ .seq = seq, .token = token };
        {
            sync.lockYielding(&self.pending_lock);
            defer self.pending_lock.unlock();
            self.pending[self.pending_count] = &slot;
            self.pending_count += 1;
        }
        while (!slot.done.load(.acquire)) {
            if (!self.gate.tryLock()) {
                std.Thread.yield() catch {};
                continue;
            }
            defer self.gate.unlock();
            self.runCohort(allocator);
        }
        if (slot.failure) |err| return err;
        return slot.result;
    }

    /// One step of the waiting requests; the caller holds the gate.
    fn runCohort(self: *Runtime, allocator: std.mem.Allocator) void {
        var slots: [max_active_requests]*Slot = undefined;
        const count = blk: {
            sync.lockYielding(&self.pending_lock);
            defer self.pending_lock.unlock();
            const n = self.pending_count;
            @memcpy(slots[0..n], self.pending[0..n]);
            self.pending_count = 0;
            break :blk n;
        };
        if (count == 0) return;
        const failure: ?anyerror = if (self.cohortStep(allocator, slots[0..count])) null else |err| err;
        for (slots[0..count]) |slot| {
            slot.failure = failure;
            slot.done.store(true, .release);
        }
    }

    fn cohortStep(self: *Runtime, allocator: std.mem.Allocator, slots: []const *Slot) !void {
        const device = self.cb();
        if (slots.len == 1) {
            const slot = slots[0];
            const logits = if (self.plan) |plan|
                try inkling2.stepPlanned(device, plan, allocator, &self.model, slot.seq, slot.token)
            else
                try inkling2.step(device, allocator, &self.model, slot.seq, slot.token);
            defer device.free(logits);
            slot.result = try inkling2.greedy(device, allocator, &self.model, logits);
            return;
        }
        var lanes: [max_active_requests]*inkling2.Sequence = undefined;
        var tokens: [max_active_requests]u32 = undefined;
        for (slots, lanes[0..slots.len], tokens[0..slots.len]) |slot, *lane, *token| {
            lane.* = slot.seq;
            token.* = slot.token;
        }
        var batch = try inkling2.stepBatch(device, allocator, &self.model, lanes[0..slots.len], tokens[0..slots.len]);
        defer batch.deinit();
        const chosen = (try device.argmaxRows(batch.logits.?, 0, slots.len, self.model.text.unpadded_vocab_size, allocator)) orelse return error.UnsupportedOperation;
        defer allocator.free(chosen);
        try batch.commit();
        for (slots, chosen) |slot, id| slot.result = id;
    }

    fn executionCapabilities(_: *anyopaque) @import("../backends/session.zig").ExecutionCapabilities {
        return .{ .max_active_requests = max_active_requests };
    }

    fn run(_: *anyopaque, _: []const backends.Tensor, _: std.mem.Allocator) anyerror![]backends.Tensor {
        return error.UnsupportedSessionRun;
    }

    fn tensorInfo(_: *anyopaque) []const backends.TensorInfo {
        return &.{};
    }

    fn backend(ptr: *anyopaque) backends.BackendType {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        return switch (self.kind) {
            .cuda => .cuda,
            .metal => .metal,
        };
    }

    fn close(ptr: *anyopaque) void {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (self.plan) |plan| plan.destroy();
        if (self.tower) |*tower| tower.deinit(self.cb());
        self.model.deinit(self.cb());
        self.opened.close(self.allocator);
        self.allocator.free(self.config_path);
        self.allocator.free(self.shard_path);
        self.allocator.destroy(self);
    }
};

pub const Pipeline = struct {
    allocator: std.mem.Allocator,
    model: *Runtime,
    session: backends.Session,
    tokenizer: Tokenizer,
    control: Control,
    prompt: chat.Prompt,
    context_tokens: u32,
    options: ChatOptions,
    reasoning_ctx: ?*anyopaque = null,
    reasoning_callback: ?generation.TokenCallback = null,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub fn init(allocator: std.mem.Allocator, model: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize) !Pipeline {
        return initChat(allocator, model, session, tokenizer, control, messages, config, input_limit, .{});
    }

    pub fn initChat(allocator: std.mem.Allocator, model: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize, chat_options: ChatOptions) !Pipeline {
        if (config.grammar != null or config.cache_dtype != null or
            config.kv_cache_mode != .exact_hybrid or config.cache_compaction_ratio != null or
            config.prompt_cache_enabled or config.draft_model != null or config.token_observer != null or
            (config.speculation_requested and config.speculation_policy == .force))
            return error.UnsupportedInkling2Request;
        try control.check();
        const options = try chat_options.withRequestEffort(config.reasoning_effort);
        const prompt = try chat.Prompt.init(allocator, tokenizer, messages, options, config.enable_thinking);
        errdefer prompt.deinit(allocator);
        if (input_limit) |limit| if (prompt.count() > limit) return error.InferenceInputTokensExceeded;
        if (config.prompt_lookup and config.speculation_requested) return error.ConflictingDraftSources;
        const context = try chat.contextCapacity(prompt.count(), config.max_tokens, model.model.text.model_max_length);
        return .{
            .allocator = allocator,
            .model = model,
            .session = session,
            .tokenizer = tokenizer,
            .control = control,
            .prompt = prompt,
            .context_tokens = context,
            .options = options,
        };
    }

    pub fn deinit(self: *Pipeline) void {
        self.prompt.deinit(self.allocator);
    }

    pub fn generate(self: *Pipeline, _: []const generation.Message, config: generation.GenerationConfig) !generation.GenerationResult {
        return self.decode(config, null, null);
    }

    pub fn generateStreaming(self: *Pipeline, _: []const generation.Message, config: generation.GenerationConfig, ctx: *anyopaque, callback: generation.TokenCallback) !generation.GenerationResult {
        return self.decode(config, ctx, callback);
    }

    fn check(self: *const Pipeline) !void {
        try self.control.check();
        if (self.continue_fn) |keep_going| {
            if (!keep_going(self.continue_ctx orelse return error.Cancelled)) return error.Cancelled;
        }
    }

    fn choose(self: *Pipeline, config: generation.GenerationConfig, history: *std.ArrayList(i64), logits: ops.CT) !u32 {
        const model = self.model;
        const cb = model.cb();
        if (chat.usesUnpenalizedGreedy(config)) {
            defer cb.free(logits);
            return inkling2.greedy(cb, self.allocator, &model.model, logits);
        }
        const values = blk: {
            defer cb.free(logits);
            break :blk try cb.toFloat32(logits, self.allocator);
        };
        defer self.allocator.free(values);
        return @intCast(generation.sampleTokenFromLogits(self.allocator, values[0..model.model.text.unpadded_vocab_size], config, history.items));
    }

    fn step(self: *Pipeline, seq: *inkling2.Sequence, token: u32) !ops.CT {
        const model = self.model;
        return if (model.plan) |plan|
            inkling2.stepPlanned(model.cb(), plan, self.allocator, &model.model, seq, token)
        else
            inkling2.step(model.cb(), self.allocator, &model.model, seq, token);
    }

    /// One several-row step of `last` and the proposed tokens, keeping the
    /// rows up to the first disagreement: each kept row's greedy choice is
    /// the next token. Returns those choices, the last of them the bonus or
    /// correction.
    fn verify(self: *Pipeline, seq: *inkling2.Sequence, last: u32, proposed: []const u32, choices: *[inkling2.max_step_rows]u32) ![]const u32 {
        const model = self.model;
        const cb = model.cb();
        var tokens: [inkling2.max_step_rows]u32 = undefined;
        tokens[0] = last;
        @memcpy(tokens[1..][0..proposed.len], proposed);
        const rows = proposed.len + 1;
        var pending = if (model.plan) |plan|
            try inkling2.stepRowsPlanned(cb, plan, self.allocator, &model.model, seq, tokens[0..rows], null)
        else
            try inkling2.stepRows(cb, self.allocator, &model.model, seq, tokens[0..rows], null);
        defer pending.deinit();
        const ids = (try cb.argmaxRows(pending.logits.?, 0, rows, model.model.text.unpadded_vocab_size, self.allocator)) orelse return error.UnsupportedOperation;
        defer self.allocator.free(ids);
        var kept: usize = 1;
        while (kept < rows and ids[kept - 1] == tokens[kept]) kept += 1;
        try pending.commit(@intCast(kept));
        @memcpy(choices[0..kept], ids[0..kept]);
        return choices[0..kept];
    }

    fn decode(self: *Pipeline, config: generation.GenerationConfig, callback_ctx: ?*anyopaque, callback: ?generation.TokenCallback) !generation.GenerationResult {
        try self.check();
        const started = clock.monotonicNs();
        const model = self.model;
        const cb = model.cb();
        const greedy = chat.usesUnpenalizedGreedy(config);
        var lookup = try Lookup.init(config, inkling2.max_step_rows - 1, if (!greedy) "non_greedy" else null);
        defer lookup.deinit(self.allocator);
        // A greedy sequence may lead a batched step of every active request.
        const step_rows: u32 = if (lookup.enabled()) inkling2.max_step_rows else if (greedy) max_active_requests else 1;
        sync.lockYielding(&model.gate);
        var gated = true;
        defer if (gated) model.gate.unlock();
        const tower: ?*const vision_ops.Vision = if (self.prompt.media.len != 0) try model.loadTower() else null;
        var seq = try inkling2.Sequence.initAppend(cb, self.allocator, &model.model, self.context_tokens, step_rows, @max(step_rows, @min(prefill_rows, self.context_tokens)));
        defer {
            if (!gated) sync.lockYielding(&model.gate);
            seq.deinit(cb);
            if (!gated) model.gate.unlock();
        }
        var history: std.ArrayList(i64) = .empty;
        defer history.deinit(self.allocator);
        if (!chat.usesUnpenalizedGreedy(config)) {
            for (self.prompt.media) |item| for (item.prefix) |id| try history.append(self.allocator, id);
            for (self.prompt.suffix) |id| try history.append(self.allocator, id);
        }
        try lookup.start(self.allocator, self.prompt.suffix, @intCast(config.max_tokens));
        var timing: prompt_ops.Timing = .{};
        const prefill_logits = try prompt_ops.prefill(cb, model.plan, self.allocator, &model.model, tower, &seq, self.prompt, prefill_rows, &timing);
        var last = try self.choose(config, &history, prefill_logits);
        model.gate.unlock();
        gated = false;
        const decoded_at = clock.monotonicNs();
        const turn_end = try chat.turnEndToken(self.allocator, self.tokenizer);
        const channels: ?chat.ChannelTokens = if (self.prompt.initial_channel != null) try .init(self.allocator, self.tokenizer, turn_end) else null;
        const limit: usize = @intCast(config.max_tokens);
        var output: chat.Output = .{
            .allocator = self.allocator,
            .tokenizer = self.tokenizer,
            .ctx = callback_ctx,
            .callback = callback,
            .reasoning_ctx = self.reasoning_ctx,
            .reasoning_callback = self.reasoning_callback,
            .channels = channels,
            .channel = self.prompt.initial_channel orelse .text,
            .tools = self.options.tools,
        };
        defer output.deinit();
        while (true) {
            try self.check();
            if (!config.ignore_eos and (last == model.eos or (channels == null and last == turn_end))) break;
            try output.append(last);
            lookup.commit(last);
            if (output.tokens.items.len == limit) break;
            if (!chat.usesUnpenalizedGreedy(config)) try history.append(self.allocator, last);
            if (lookup.pending()) |next| {
                last = next;
                continue;
            }
            if (lookup.propose(limit - output.tokens.items.len)) |proposed| {
                var choices: [inkling2.max_step_rows]u32 = undefined;
                {
                    sync.lockYielding(&model.gate);
                    defer model.gate.unlock();
                    try lookup.verified(proposed, try self.verify(&seq, last, proposed, &choices));
                }
                last = lookup.pending().?;
                continue;
            }
            const before = lookup.ordinaryStart(output.tokens.items.len);
            if (greedy and !lookup.enabled()) {
                last = try model.stepGreedy(self.allocator, &seq, last);
            } else {
                sync.lockYielding(&model.gate);
                defer model.gate.unlock();
                last = try self.choose(config, &history, try self.step(&seq, last));
            }
            lookup.ordinaryEnd(before);
        }
        var result = try output.finalize(self.options, self.prompt.count(), limit);
        result.timing_ms = .{ .prefill = (decoded_at -| started) / std.time.ns_per_ms, .decode = (clock.monotonicNs() -| decoded_at) / std.time.ns_per_ms };
        result.speculative = lookup.stats;
        return result;
    }
};
