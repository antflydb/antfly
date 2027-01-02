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
//! Opt-in while its decode trails the resident sessions
//! (`inkling2_session.zig`, `inkling2_session_metal.zig`):
//! `ANTFLY_INKLING2_OPS_SESSION=1` loads it in their place. Up to
//! `max_active_requests` requests run at once: each prefills alone, and
//! plain greedy requests then decode together, one batched step of every
//! waiting request a token (`inkling2_ops.stepBatch`). Greedy requests may
//! instead draft from the prompt (`prompt_lookup`) or with the checkpoint's
//! DSpark drafter (`inkling2_dspark_ops.zig`, one request at a time): a
//! several-row step verifies each proposal and keeps the prefix greedy
//! chooses. Each request admits its KV, the drafter's state and its append
//! and image workspace before it allocates them.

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
const dspark = @import("inkling2_dspark_ops.zig");
const round = @import("../execution/speculative_round.zig");
const observation = @import("../execution/invocation_observation.zig");
const diagnostics = @import("../execution/diagnostics.zig");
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
/// tiles take, or the backend's `prompt_append_rows` where narrower.
pub const prefill_rows = 2304;

/// Rows of one prompt append when the wide append's workspace is not
/// admitted.
pub const fallback_rows = 256;

pub const ChatOptions = chat.ChatOptions;

/// Whether this process serves Inkling 2 from the ops forward instead of
/// the resident sessions.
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
    /// The tower plans `plan` keeps for the image shapes used last. Under
    /// the gate.
    tower_plans: vision_ops.TowerPlans = .{},
    plan: ?*plan_mod.PlanCompute = null,
    /// Where the tower's weights are read on first use.
    tower_source: TowerSource,
    eos: u32,
    /// The checkpoint's DSpark drafter (`mtp.safetensors`), when the
    /// manifest has one. It holds one request's context at a time
    /// (`draft_lock`).
    draft: ?dspark.Draft = null,
    draft_lock: std.atomic.Mutex = .unlocked,
    /// Device bytes of the decoder's weights (and the drafter's), from the
    /// checkpoint files; the tower's are admitted by its first request.
    resident_bytes: usize = 0,
    /// Held for every device call: prefill, a step, a sequence's setup and
    /// release.
    gate: std.atomic.Mutex = .unlocked,
    /// Greedy requests waiting for the next batched step.
    pending_lock: std.atomic.Mutex = .unlocked,
    pending: [max_active_requests]*Slot = undefined,
    pending_count: usize = 0,
    /// Requests in their greedy decode loop: a cohort leader waits briefly
    /// for those not yet waiting, so their steps share one batched step.
    active_greedy: std.atomic.Value(u32) = .init(0),
    /// Batched decode steps by lane count (index 0: two lanes), for the
    /// server's metrics.
    batch_steps: [max_active_requests - 1]std.atomic.Value(u64) = @splat(.init(0)),
    /// Requests past their prompt: a prompt's prefill lets their steps run
    /// between its appends, and narrows its appends while they do.
    active_decodes: std.atomic.Value(u32) = .init(0),
    invocation_diagnostics: diagnostics.Diagnostics = .{},

    const TowerSource = union(enum) {
        checkpoint: struct { config: []u8, shard: []u8 },
        /// The projector GGUF, null when the manifest has none.
        gguf: ?[]u8,

        fn deinit(self: TowerSource, allocator: std.mem.Allocator) void {
            switch (self) {
                .checkpoint => |paths| {
                    allocator.free(paths.config);
                    allocator.free(paths.shard);
                },
                .gguf => |path| if (path) |p| allocator.free(p),
            }
        }
    };

    pub fn load(allocator: std.mem.Allocator, manifest: *const Manifest, kind: opener.Backend) !backends.Session {
        if (manifest.usesGgufWeights()) return loadGguf(allocator, manifest, kind);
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
            .tower_source = undefined,
            .eos = source.config.value.eos_token_id,
        };
        {
            const config = try allocator.dupe(u8, config_path);
            errdefer allocator.free(config);
            self.tower_source = .{ .checkpoint = .{ .config = config, .shard = try allocator.dupe(u8, shard_path) } };
        }
        errdefer self.tower_source.deinit(allocator);
        self.opened = try opener.open(allocator, std.Io.Threaded.global_single_threaded.io(), kind);
        errdefer self.opened.close(allocator);
        var adapter: ?@import("inkling2_lora_merge.zig").Adapter = if (manifest.inkling2_adapter_config_path) |config|
            try .open(allocator, config, manifest.inkling2_adapter_weights_path orelse return error.IncompleteInkling2Adapter)
        else
            null;
        defer if (adapter) |*a| a.deinit();
        var options = inkling2.Model.servingOptions(&self.opened.cb);
        options.adapter = if (adapter) |*a| a else null;
        self.model = try inkling2.Model.loadWith(&self.opened.cb, allocator, &source, options);
        errdefer self.model.deinit(&self.opened.cb);
        self.resident_bytes = source.reader.file_bytes.len -| vision_ops.weightBytes();
        if (source.config.value.mtp_config) |draft_config| if (manifest.inkling2_draft_path) |draft_path| {
            const dir = std.fs.path.dirname(draft_path) orelse ".";
            self.draft = try dspark.Draft.load(&self.opened.cb, allocator, dir, draft_config, &self.model);
            self.resident_bytes +|= dspark.weightBytes(self.model.text.vocab_size);
        };
        errdefer if (self.draft) |*draft| draft.deinit(&self.opened.cb);
        self.plan = createPlan(allocator, &self.opened.cb);
        return self.handle();
    }

    /// The released GGUF (`inkling2_ops.Model.loadGguf`) and its projector:
    /// no adapters and no DSpark drafter.
    fn loadGguf(allocator: std.mem.Allocator, manifest: *const Manifest, kind: opener.Backend) !backends.Session {
        if (manifest.inkling2_adapter_config_path != null) return error.UnsupportedInkling2Checkpoint;
        const path = manifest.gguf_path orelse return error.NoModelFileFound;
        var source = try @import("inkling2_gguf.zig").Model.open(allocator, path);
        defer source.deinit();
        const self = try allocator.create(Runtime);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .kind = kind,
            .opened = undefined,
            .model = undefined,
            .tower_source = .{ .gguf = if (manifest.gguf_projector_path) |p| try allocator.dupe(u8, p) else null },
            .eos = source.eos,
        };
        errdefer self.tower_source.deinit(allocator);
        self.opened = try opener.open(allocator, std.Io.Threaded.global_single_threaded.io(), kind);
        errdefer self.opened.close(allocator);
        self.model = try inkling2.Model.loadGguf(&self.opened.cb, allocator, &source);
        errdefer self.model.deinit(&self.opened.cb);
        self.resident_bytes = source.reader.mapped.data.len;
        // A drafter beside the GGUF (`mtp.safetensors` and the checkpoint's
        // config for its geometry) drafts against the Q8_0 head.
        if (manifest.inkling2_draft_path) |draft_path| if (manifest.config_path) |config_path| {
            const bytes = try @import("../util/c_file.zig").readFileMax(allocator, config_path, 64 * 1024);
            defer allocator.free(bytes);
            var config = try checkpoint.Config.parse(allocator, bytes);
            defer config.deinit();
            if (config.value.mtp_config) |draft_config| {
                self.draft = try dspark.Draft.load(&self.opened.cb, allocator, std.fs.path.dirname(draft_path) orelse ".", draft_config, &self.model);
                self.resident_bytes +|= dspark.weightBytes(self.model.text.vocab_size);
            }
        };
        errdefer if (self.draft) |*draft| draft.deinit(&self.opened.cb);
        self.plan = createPlan(allocator, &self.opened.cb);
        return self.handle();
    }

    fn handle(self: *Runtime) backends.Session {
        return .{
            .ptr = self,
            .vtable = &vtable,
            .invocation_diagnostics = .{
                .diagnostics = &self.invocation_diagnostics,
                .model_allocator = self.allocator,
                .context_runtime_scope = .unavailable,
            },
        };
    }

    /// Between two appends of a prompt (the gate held): while other
    /// requests decode, hand them the gate for their next steps and narrow
    /// the next append to `fallback_rows`, so a long prompt does not stall
    /// their tokens for whole wide appends.
    fn betweenAppends(self: *Runtime, control: Control) !u32 {
        if (self.active_decodes.load(.acquire) == 0) return prefill_rows;
        self.gate.unlock();
        // Give a waiting step up to 200 us to take the gate, then wait for it.
        const deadline = clock.monotonicNs() + 200 * std.time.ns_per_us;
        while (clock.monotonicNs() < deadline) {
            if (!self.gate.tryLock()) break;
            self.gate.unlock();
            std.Thread.yield() catch {};
        }
        sync.lockYielding(&self.gate);
        try control.check();
        return fallback_rows;
    }

    fn createPlan(allocator: std.mem.Allocator, backend_cb: *const ops.ComputeBackend) ?*plan_mod.PlanCompute {
        if (!platform.env.getenvBoolDefault("ANTFLY_INKLING2_OPS_PLAN", true)) return null;
        var options = plan_mod.optionsFor(backend_cb);
        options.adopt_foreign = true;
        return plan_mod.PlanCompute.create(allocator, backend_cb.*, options) catch |err| {
            std.log.warn("Inkling ops plan unavailable: {s}", .{@errorName(err)});
            return null;
        };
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
        switch (self.tower_source) {
            .checkpoint => |paths| {
                var source = try checkpoint.Checkpoint.openFiles(self.allocator, paths.config, paths.shard);
                defer source.deinit();
                self.tower = try vision_ops.Vision.load(self.cb(), &source);
            },
            .gguf => |path| self.tower = try vision_ops.Vision.loadGguf(self.cb(), self.allocator, path orelse return error.NoModelFileFound),
        }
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
        // Peers that are between steps (reading their token, streaming it)
        // join within a few microseconds; wait up to 200 us for them.
        const deadline = clock.monotonicNs() + 200 * std.time.ns_per_us;
        while (clock.monotonicNs() < deadline) {
            const waiting = blk: {
                sync.lockYielding(&self.pending_lock);
                defer self.pending_lock.unlock();
                break :blk self.pending_count;
            };
            if (waiting >= @min(max_active_requests, self.active_greedy.load(.acquire))) break;
            std.Thread.yield() catch {};
        }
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
            const head = inkling2.greedyHeadKind(&self.model);
            var pending = if (self.plan) |plan|
                try inkling2.stepRowsPlannedHead(device, plan, allocator, &self.model, slot.seq, &.{slot.token}, null, head)
            else
                try inkling2.stepRowsHead(device, allocator, &self.model, slot.seq, &.{slot.token}, null, head);
            defer pending.deinit();
            const ids = try inkling2.greedyRows(device, allocator, &self.model, &pending);
            defer allocator.free(ids);
            try pending.commit(1);
            slot.result = ids[0];
            return;
        }
        var lanes: [max_active_requests]*inkling2.Sequence = undefined;
        var tokens: [max_active_requests]u32 = undefined;
        for (slots, lanes[0..slots.len], tokens[0..slots.len]) |slot, *lane, *token| {
            lane.* = slot.seq;
            token.* = slot.token;
        }
        // Lanes choose on the head a one-row step uses, so a request's tokens
        // do not depend on whether it shared the step.
        var batch = try inkling2.stepBatchHead(device, allocator, &self.model, lanes[0..slots.len], tokens[0..slots.len], inkling2.greedyHeadKind(&self.model));
        defer batch.deinit();
        const chosen = try batch.greedy(allocator, &self.model);
        defer allocator.free(chosen);
        try batch.commit();
        _ = self.batch_steps[slots.len - 2].fetchAdd(1, .monotonic);
        for (slots, chosen) |slot, id| slot.result = id;
    }

    /// Batched decode steps that shared two or more lanes.
    pub fn pairedDecodeSteps(self: *const Runtime) u64 {
        var steps: u64 = 0;
        for (&self.batch_steps) |*count| steps +|= count.load(.monotonic);
        return steps;
    }

    /// Tokens decoded in batched steps of two or more lanes.
    pub fn batchedDecodeTokens(self: *const Runtime) u64 {
        var tokens: u64 = 0;
        for (&self.batch_steps, 2..) |*steps, lanes| tokens +|= steps.load(.monotonic) *| lanes;
        return tokens;
    }

    fn executionCapabilities(ptr: *anyopaque) @import("../backends/session.zig").ExecutionCapabilities {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        return .{ .measured_resident_weights = self.resident_bytes, .max_active_requests = max_active_requests };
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
        if (self.draft) |*draft| draft.deinit(self.cb());
        if (self.tower) |*tower| tower.deinit(self.cb());
        self.model.deinit(self.cb());
        self.opened.close(self.allocator);
        self.tower_source.deinit(self.allocator);
        self.allocator.destroy(self);
    }
};

const KvFormat = @import("../runtime/kv/hybrid_paged.zig").PlaneFormat;

pub const Pipeline = struct {
    allocator: std.mem.Allocator,
    model: *Runtime,
    session: backends.Session,
    tokenizer: Tokenizer,
    control: Control,
    prompt: chat.Prompt,
    context_tokens: u32,
    options: ChatOptions,
    /// DSpark drafts each greedy step (`speculation_requested`).
    speculate: bool = false,
    /// The full-attention KV planes' format (`cache_dtype`).
    kv_format: KvFormat = .bf16,
    reasoning_ctx: ?*anyopaque = null,
    reasoning_callback: ?generation.TokenCallback = null,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub fn init(allocator: std.mem.Allocator, model: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize) !Pipeline {
        return initChat(allocator, model, session, tokenizer, control, messages, config, input_limit, .{});
    }

    pub fn initChat(allocator: std.mem.Allocator, model: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize, chat_options: ChatOptions) !Pipeline {
        if (config.grammar != null or
            config.kv_cache_mode != .exact_hybrid or config.cache_compaction_ratio != null or
            config.prompt_cache_enabled or config.draft_model != null or config.token_observer != null)
            return error.UnsupportedInkling2Request;
        const kv_format = try cacheFormat(config, model.kind);
        try control.check();
        const options = try chat_options.withRequestEffort(config.reasoning_effort);
        const prompt = try chat.Prompt.init(allocator, tokenizer, messages, options, config.enable_thinking);
        errdefer prompt.deinit(allocator);
        if (input_limit) |limit| if (prompt.count() > limit) return error.InferenceInputTokensExceeded;
        if (config.prompt_lookup and config.speculation_requested) return error.ConflictingDraftSources;
        const context = try chat.contextCapacity(prompt.count(), config.max_tokens, model.model.text.model_max_length);
        const speculate = config.speculation_requested and config.speculation_policy != .off;
        if (speculate and (model.draft == null or !chat.usesUnpenalizedGreedy(config) or config.speculative_k == 0 or
            config.speculative_k > dspark.proposal_rows)) return error.UnsupportedInkling2Speculation;
        if (speculate and context + inkling2.max_step_rows > model.draft.?.max_capacity) return error.InvalidInkling2Context;
        return .{
            .allocator = allocator,
            .model = model,
            .session = session,
            .tokenizer = tokenizer,
            .control = control,
            .prompt = prompt,
            .context_tokens = context,
            .options = options,
            .speculate = speculate,
            .kv_format = kv_format,
        };
    }

    /// The full-attention KV planes' format for a request's `cache_dtype`:
    /// BF16 by default, `int4` (4-bit codes with a scale per head row) on
    /// Metal, whose paged relative attention reads it.
    fn cacheFormat(config: generation.GenerationConfig, kind: opener.Backend) !KvFormat {
        const requested_dtype = config.cache_dtype orelse return .bf16;
        const dtype = @import("../runtime/kv/pool.zig").parseKvDType(requested_dtype) orelse return error.UnsupportedInkling2Request;
        return switch (dtype) {
            .bf16 => .bf16,
            .int4 => if (kind == .metal) .q4_head128 else error.UnsupportedInkling2Request,
            else => error.UnsupportedInkling2Request,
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
        const binding = self.session.invocation_diagnostics;
        return if (model.plan) |plan|
            observation.callOperation(binding, .decode_step, inkling2.stepPlanned, .{ model.cb(), plan, self.allocator, &model.model, seq, token })
        else
            observation.callOperation(binding, .decode_step, inkling2.step, .{ model.cb(), self.allocator, &model.model, seq, token });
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
        const head = inkling2.greedyHeadKind(&model.model);
        var pending = if (model.plan) |plan|
            try inkling2.stepRowsPlannedHead(cb, plan, self.allocator, &model.model, seq, tokens[0..rows], null, head)
        else
            try inkling2.stepRowsHead(cb, self.allocator, &model.model, seq, tokens[0..rows], null, head);
        defer pending.deinit();
        const ids = try inkling2.greedyRows(cb, self.allocator, &model.model, &pending);
        defer self.allocator.free(ids);
        var kept: usize = 1;
        while (kept < rows and ids[kept - 1] == tokens[kept]) kept += 1;
        try pending.commit(@intCast(kept));
        @memcpy(choices[0..kept], ids[0..kept]);
        return choices[0..kept];
    }

    /// Device bytes a wide append's temporaries take per row: the
    /// projections, routed experts and depth mixes of 2,304 rows peaked
    /// about 4.6 GB over the sequence on the GB10 (2048x1536 image).
    const append_bytes_per_row: usize = 2 * 1024 * 1024;

    /// What a request admits before it allocates: its sequence (KV planes
    /// and step state), the drafter's context, the widest append's
    /// temporaries, and for images the tower's workspace (and weights until
    /// the first image request loads them). Narrows the append to
    /// `fallback_rows` when the wide one does not fit.
    fn admit(self: *Pipeline, session: backends.Session, capacity: u32, step_rows: u32, drafting: bool, host_extra: usize) !struct { permit: @import("../backends/session.zig").RunPermit, append_rows: u32 } {
        const model = self.model;
        const text = model.model.text;
        var image_workspace: usize = 0;
        var media_host: usize = 0;
        for (self.prompt.media) |item| {
            const geometry = vision_ops.Geometry.fromDimensions(item.image.width, item.image.height);
            image_workspace = @max(image_workspace, vision_ops.WorkspacePlan.init(geometry).bytes);
            media_host = @max(media_host, @as(usize, item.image.width) * item.image.height * 11);
        }
        if (self.prompt.media.len != 0 and model.tower == null) image_workspace +|= vision_ops.weightBytes();
        const backend_rows = model.cb().vtable.prompt_append_rows;
        const widest: u32 = if (backend_rows != 0) @min(prefill_rows, backend_rows) else prefill_rows;
        var rows: u32 = @max(step_rows, @min(widest, capacity));
        while (true) {
            var state = try inkling2.Sequence.deviceBytesFormat(text, capacity, step_rows, rows, self.kv_format);
            if (drafting) state +|= dspark.requestBytes(capacity, @max(step_rows, rows));
            const workspace = image_workspace +| @as(usize, rows) * append_bytes_per_row;
            const host = media_host +| host_extra;
            const narrow = rows <= fallback_rows;
            if (narrow or try session.fitsRetainedStateWithWorkspace(host, state, workspace)) {
                const attempt = if (narrow) session else session.withAdmissionFailure(null);
                if (attempt.admitRetainedStateWithWorkspace(host, state, workspace)) |permit| {
                    return .{ .permit = permit, .append_rows = rows };
                } else |err| {
                    if (narrow or (err != error.ResourceTemporarilyUnavailable and err != error.ResourceLimitExceeded)) {
                        logRefusal(session, err, rows, host, state, workspace);
                        return err;
                    }
                }
            }
            std.log.info("inkling2 ops admission narrows the prompt appends: {d} rows did not fit (state={d} workspace={d} host={d})", .{ rows, state, workspace, host });
            rows = @max(step_rows, fallback_rows);
        }
    }

    /// What a refused request asked for against the session's limits and
    /// residency, for budgeting a host.
    fn logRefusal(session: backends.Session, err: anyerror, rows: u32, host: usize, state: usize, workspace: usize) void {
        const admission = session.run_admission orelse return;
        const resident = admission.requiredResidency().total() catch return;
        std.log.warn("inkling2 ops admission refused: {s} append_rows={d} host={d} state={d} workspace={d} limits={any} resident={any}", .{ @errorName(err), rows, host, state, workspace, admission.limits, resident });
    }

    /// One DSpark round: the drafter proposes `count` tokens after `last`,
    /// one several-row step verifies `last` and the proposal (capturing the
    /// drafter's features), the rows up to the first disagreement are kept
    /// and staged as the drafter's context. Returns the kept rows' greedy
    /// choices, the last of them the bonus or correction.
    fn draftRound(self: *Pipeline, seq: *inkling2.Sequence, draft: *dspark.Draft, last: u32, count: u32, choices: *[inkling2.max_step_rows]u32) ![]const u32 {
        const model = self.model;
        const cb = model.cb();
        const proposal = try draft.proposeOn(cb, model.plan, last, count);
        var tokens: [inkling2.max_step_rows]u32 = undefined;
        tokens[0] = last;
        @memcpy(tokens[1..][0..count], proposal[0..count]);
        const rows = count + 1;
        const features = &draft.features.?;
        const head = inkling2.greedyHeadKind(&model.model);
        var pending = if (model.plan) |plan|
            try inkling2.stepRowsPlannedHead(cb, plan, self.allocator, &model.model, seq, tokens[0..rows], features, head)
        else
            try inkling2.stepRowsHead(cb, self.allocator, &model.model, seq, tokens[0..rows], features, head);
        defer pending.deinit();
        const ids = try inkling2.greedyRows(cb, self.allocator, &model.model, &pending);
        defer self.allocator.free(ids);
        var kept: u32 = 1;
        while (kept < rows and ids[kept - 1] == tokens[kept]) kept += 1;
        try pending.commit(kept);
        try draft.stageContextOn(cb, model.plan, @intCast(seq.position() - kept), kept);
        @memcpy(choices[0..kept], ids[0..kept]);
        return choices[0..kept];
    }

    /// `prompt_ops.Between` for this request's prefill: records progress,
    /// checks cancellation and lets decoding requests step between appends.
    const PrefillYield = struct {
        pipeline: *Pipeline,
        progress: *diagnostics.PrefillProgress,

        fn between(self: *PrefillYield) prompt_ops.Between {
            return .{ .ctx = self, .func = run };
        }

        fn run(ctx: *anyopaque, committed: u32) anyerror!u32 {
            const self: *PrefillYield = @ptrCast(@alignCast(ctx));
            self.progress.commitThrough(committed);
            try self.pipeline.check();
            return self.pipeline.model.betweenAppends(self.pipeline.control);
        }
    };

    fn decode(self: *Pipeline, config: generation.GenerationConfig, callback_ctx: ?*anyopaque, callback: ?generation.TokenCallback) !generation.GenerationResult {
        try self.check();
        const started = clock.monotonicNs();
        const model = self.model;
        const cb = model.cb();
        const greedy = chat.usesUnpenalizedGreedy(config);
        // The drafter holds one request's context: a forced request waits
        // for it, an automatic one decodes plainly while another drafts.
        const draft: ?*dspark.Draft = blk: {
            if (!self.speculate) break :blk null;
            if (config.speculation_policy == .force) {
                sync.lockYielding(&model.draft_lock);
                break :blk &model.draft.?;
            }
            break :blk if (model.draft_lock.tryLock()) &model.draft.? else null;
        };
        defer if (draft != null) model.draft_lock.unlock();
        var lookup = try Lookup.init(config, inkling2.max_step_rows - 1, if (!greedy) "non_greedy" else null);
        defer lookup.deinit(self.allocator);
        // A greedy sequence may lead a batched step of every active request.
        const step_rows: u32 = if (draft != null or lookup.enabled()) inkling2.max_step_rows else if (greedy) max_active_requests else 1;
        // A verification of up to eight rows may run past the last token.
        const capacity: u32 = self.context_tokens + if (draft != null) @as(u32, inkling2.max_step_rows) else 0;
        var admitted = try self.admit(self.session.withAdmissionControl(self.control), capacity, step_rows, draft != null, lookup.hostBytes(capacity + 1));
        defer admitted.permit.deinit();
        sync.lockYielding(&model.gate);
        var gated = true;
        defer if (gated) model.gate.unlock();
        const tower: ?*const vision_ops.Vision = if (self.prompt.media.len != 0) try model.loadTower() else null;
        var seq = try inkling2.Sequence.initAppendFormat(cb, self.allocator, &model.model, capacity, step_rows, admitted.append_rows, self.kv_format);
        defer {
            if (!gated) sync.lockYielding(&model.gate);
            seq.deinit(cb);
            if (!gated) model.gate.unlock();
        }
        if (draft) |d| try d.beginRequest(cb, capacity, admitted.append_rows);
        defer if (draft) |d| {
            if (!gated) sync.lockYielding(&model.gate);
            d.endRequest(cb);
            if (!gated) model.gate.unlock();
        };
        var history: std.ArrayList(i64) = .empty;
        defer history.deinit(self.allocator);
        if (!chat.usesUnpenalizedGreedy(config)) {
            for (self.prompt.media) |item| for (item.prefix) |id| try history.append(self.allocator, id);
            for (self.prompt.suffix) |id| try history.append(self.allocator, id);
        }
        try lookup.start(self.allocator, self.prompt.suffix, @intCast(config.max_tokens));
        var timing: prompt_ops.Timing = .{};
        var progress: diagnostics.PrefillProgress = .{};
        var prefill_binding = self.session.invocation_diagnostics;
        if (prefill_binding) |*binding| if (binding.diagnostics.isEnabled()) {
            binding.planned_prefill = .{
                .max_append_rows = admitted.append_rows,
                .attention_workspace_rows = admitted.append_rows,
                .cache_capacity_tokens = capacity,
            };
            binding.prefill_progress = &progress;
        };
        var yielder: PrefillYield = .{ .pipeline = self, .progress = &progress };
        const prefill_logits = try observation.callOperation(prefill_binding, .prefill, prompt_ops.prefillBetween, .{
            cb, model.plan, self.allocator, &model.model, tower, &model.tower_plans, &seq, self.prompt, admitted.append_rows, &timing, draft, yielder.between(),
        });
        progress.commitThrough(@intCast(self.prompt.count()));
        var last = try self.choose(config, &history, prefill_logits);
        model.gate.unlock();
        gated = false;
        _ = model.active_decodes.fetchAdd(1, .acq_rel);
        defer _ = model.active_decodes.fetchSub(1, .acq_rel);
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
        const batched = draft == null and greedy and !lookup.enabled();
        if (batched) _ = model.active_greedy.fetchAdd(1, .acq_rel);
        defer if (batched) {
            _ = model.active_greedy.fetchSub(1, .acq_rel);
        };
        var stats: generation.SpeculativeDecodeStats = .{
            .speculation_policy = config.speculation_policy,
            .speculation_policy_decision = if (draft == null) .disabled_unavailable else if (config.speculation_policy == .force) .forced else .active,
            .mtp_enabled = draft != null,
            .mtp_disabled_reason = if (self.speculate and draft == null) "inkling_draft_busy" else null,
        };
        decode_loop: while (true) {
            try self.check();
            if (!config.ignore_eos and (last == model.eos or (channels == null and last == turn_end))) break;
            try output.append(last);
            lookup.commit(last);
            const remaining = limit - output.tokens.items.len;
            if (remaining == 0) break;
            if (!chat.usesUnpenalizedGreedy(config)) try history.append(self.allocator, last);
            if (draft) |d| if (remaining > 1) {
                const count: u32 = @intCast(@min(config.speculative_k, remaining - 1));
                var choices: [inkling2.max_step_rows]u32 = undefined;
                const kept = blk: {
                    sync.lockYielding(&model.gate);
                    defer model.gate.unlock();
                    break :blk try self.draftRound(&seq, d, last, count, &choices);
                };
                stats.rounds += 1;
                stats.drafted_tokens += count;
                stats.matched_draft_tokens += kept.len - 1;
                stats.accepted_tokens += kept.len - 1;
                stats.correction_tokens += @intFromBool(kept.len <= count);
                stats.bonus_tokens += @intFromBool(kept.len > count);
                for (kept[0 .. kept.len - 1]) |id| {
                    if (!config.ignore_eos and (id == model.eos or (channels == null and id == turn_end))) break :decode_loop;
                    try output.append(id);
                }
                last = kept[kept.len - 1];
                continue;
            };
            if (lookup.pending()) |next| {
                last = next;
                continue;
            }
            if (lookup.propose(remaining)) |proposed| {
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
            if (draft != null) {
                // The last token of a drafting request: a step that also
                // captures the drafter's features is not needed past it.
                sync.lockYielding(&model.gate);
                defer model.gate.unlock();
                last = try self.choose(config, &history, try self.step(&seq, last));
            } else if (greedy and !lookup.enabled()) {
                last = try observation.callOperation(self.session.invocation_diagnostics, .decode_step, Runtime.stepGreedy, .{ model, self.allocator, &seq, last });
            } else {
                sync.lockYielding(&model.gate);
                defer model.gate.unlock();
                last = try self.choose(config, &history, try self.step(&seq, last));
            }
            lookup.ordinaryEnd(before);
        }
        var result = try output.finalize(self.options, self.prompt.count(), limit);
        result.timing_ms = .{ .prefill = (decoded_at -| started) / std.time.ns_per_ms, .decode = (clock.monotonicNs() -| decoded_at) / std.time.ns_per_ms };
        result.speculative = if (lookup.stats) |value| value else if (self.speculate) stats else null;
        return result;
    }
};
