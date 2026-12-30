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

//! Text and image generation over the resident Metal Inkling decoder.
const std = @import("std");
const decoder = @import("inkling2_decoder_metal.zig");
const chat = @import("inkling2_chat.zig");
const generation = @import("../pipelines/generation.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Tokenizer = @import("inference_tokenizer").Tokenizer;

const backends = @import("../backends/backends.zig");
const Manifest = @import("../models/manifest.zig").ModelManifest;
const checkpoint = @import("inkling2_checkpoint.zig");
const image = @import("../pipelines/inkling2_image.zig");
const vision_model = @import("inkling2_vision_metal.zig");
const MetalNativeProvider = @import("../backends/metal_native_provider.zig").MetalNativeProvider;
const State = @import("inkling2_state_metal.zig").State;
const memory = @import("../runtime/tier/memory.zig");
const Scheduler = @import("../runtime/embedding_scheduler.zig").Scheduler;
const observation = @import("../execution/invocation_observation.zig");
const diagnostics = @import("../execution/diagnostics.zig");

// The resident decoder records frames against a single Metal runtime.
pub const max_active_requests = 1;

const PrefillShape = struct {
    rows: u32,
    reduction_rows: u32,

    fn preferred(prefix: usize) PrefillShape {
        const rows: u32 = @intCast(@max(1, @min(prefix, decoder.preferredPromptBatchRows(prefix))));
        return .{ .rows = rows, .reduction_rows = decoder.preferredReductionRows(rows) };
    }

    fn smaller(self: PrefillShape) ?PrefillShape {
        if (self.reduction_rows > 16) {
            // Preserve the wider projection batch while there is still
            // attention workspace that can be reused across query tiles.
            return .{ .rows = self.rows, .reduction_rows = self.reduction_rows / 2 };
        }
        if (self.rows == 1) return null;
        const rows = self.rows / 2;
        return .{ .rows = rows, .reduction_rows = @min(rows, self.reduction_rows) };
    }
};

// Decoded RGB is transient. Only the projected rows used by the current
// decoder batch and a partially consumed preceding image can remain live.
fn imageAdmission(prompt: chat.Prompt, chunk_rows: usize, hidden_size: usize) !vision_model.AdmissionBytes {
    var peak: vision_model.AdmissionBytes = .{};
    var position: usize = 0;
    var batch_start: usize = 0;
    var live: usize = 0;
    var previous_bytes: usize = 0;
    for (prompt.media) |item| {
        const start = try std.math.add(usize, position, item.prefix.len);
        const next_batch = start - start % chunk_rows;
        if (next_batch != batch_start) {
            live = if (position > next_batch) previous_bytes else 0;
            batch_start = next_batch;
        }
        const need = vision_model.admissionBytes(item.image.width, item.image.height);
        peak.host = @max(peak.host, need.host);
        peak.device = @max(peak.device, try std.math.add(usize, live, need.device));
        const image_rows = item.image.rows();
        previous_bytes = try std.math.mul(usize, image_rows, hidden_size * @sizeOf(u16));
        live = try std.math.add(usize, live, previous_bytes);
        position = try std.math.add(usize, start, image_rows);
    }
    return peak;
}

test "Inkling chat frontend accounts for overlapping resident image rows" {
    try built_architectures.skipUnless(.inkling2);
    const input: chat.Prompt.Image = .{ .bytes = &.{}, .width = 80, .height = 80 };
    var marker = [_]i32{0};
    var separator: [32]i32 = @splat(0);
    var media = [_]chat.Prompt.Media{
        .{ .prefix = &marker, .image = input },
        .{ .prefix = &marker, .image = input },
    };
    const prompt: chat.Prompt = .{ .media = &media, .suffix = &marker, .initial_channel = null };
    const width = @import("inkling2_vision.zig").text_width;
    const vision = vision_model.admissionBytes(input.width, input.height);
    const projected_bytes = input.rows() * width * @sizeOf(u16);
    try std.testing.expectEqual(vision.host, (try imageAdmission(prompt, 16, width)).host);
    try std.testing.expectEqual(vision.device + projected_bytes, (try imageAdmission(prompt, 16, width)).device);
    try std.testing.expectEqual(vision.device + projected_bytes, (try imageAdmission(prompt, 4, width)).device);
    media[1].prefix = &separator;
    try std.testing.expectEqual(vision.device, (try imageAdmission(prompt, 4, width)).device);
}

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    provider: MetalNativeProvider,
    model: decoder.Decoder,
    vision: ?vision_model.Vision,
    eos: u32,
    resident_bytes: usize,
    invocation_diagnostics: diagnostics.Diagnostics = .{},
    scheduler: Scheduler = .{},
    gate: std.atomic.Mutex = .unlocked,

    pub fn load(a: std.mem.Allocator, manifest: *const Manifest) !backends.Session {
        if (manifest.usesGgufWeights()) {
            var source = try @import("inkling2_gguf.zig").Model.open(a, manifest.gguf_path orelse return error.NoModelFileFound);
            defer source.deinit();
            return loadFrom(a, &source, manifest.gguf_projector_path, false);
        }
        var source = try checkpoint.Checkpoint.openFiles(a, manifest.config_path orelse return error.NoModelFileFound, manifest.inkling2_shard_path orelse return error.NoModelFileFound);
        defer source.deinit();
        const session = try loadFrom(a, @as(*const checkpoint.Checkpoint, &source), null, manifest.inkling2_adapter_config_path == null and
            !@import("inkling2_attention_weights.zig").servingKeepsBf16Attention());
        errdefer session.close();
        const self: *Runtime = @ptrCast(@alignCast(session.ptr));
        if (manifest.inkling2_adapter_config_path) |config| {
            try @import("inkling2_adapter_metal.zig").attachFiles(a, &self.model, config, manifest.inkling2_adapter_weights_path orelse return error.IncompleteInkling2Adapter);
            self.resident_bytes = self.model.residentBytes() + if (self.vision) |*vision| vision.residentBytes() else 0;
        }
        return session;
    }

    pub fn loadCheckpoint(a: std.mem.Allocator, source: *const checkpoint.Checkpoint) !backends.Session {
        return loadFrom(a, source, null, !@import("inkling2_attention_weights.zig").servingKeepsBf16Attention());
    }

    fn loadFrom(a: std.mem.Allocator, source: anytype, projector: ?[]const u8, q8_attention: bool) !backends.Session {
        const safetensors = @TypeOf(source) == *const checkpoint.Checkpoint;
        const self = try a.create(Runtime);
        errdefer a.destroy(self);
        self.* = .{
            .allocator = a,
            .provider = try MetalNativeProvider.create(),
            .model = undefined,
            .vision = null,
            .eos = if (safetensors) source.config.value.eos_token_id else source.eos,
            .resident_bytes = 0,
        };
        errdefer self.provider.deinitOwned();
        const raw = self.provider.raw_decode_runtime orelse return error.MetalUnavailable;
        self.model = if (safetensors) try decoder.Decoder.loadServing(a, raw, source, q8_attention) else try decoder.Decoder.loadGguf(a, raw, source);
        errdefer self.model.deinit();
        if (safetensors) {
            self.vision = try vision_model.Vision.load(a, raw, source);
        } else if (projector) |path| {
            self.vision = try vision_model.Vision.loadGguf(a, raw, path);
        }
        self.resident_bytes = self.model.residentBytes() + if (self.vision) |*vision| vision.residentBytes() else 0;
        return .{
            .ptr = self,
            .vtable = &vtable,
            .invocation_diagnostics = .{
                .diagnostics = &self.invocation_diagnostics,
                .model_allocator = a,
                .context_runtime_scope = .unavailable,
            },
        };
    }

    fn requestAmounts(plan: decoder.RequestPlan, vision: vision_model.AdmissionBytes) !memory.AdmissionAmounts {
        const retained = try State.deviceBytes(plan.bank, plan.width);
        const device = try plan.deviceBytes();
        return .{
            .backend_kv_bytes = retained,
            .backend_scratch_bytes = try std.math.add(usize, device - retained, vision.device),
            .host_scratch_bytes = try std.math.add(usize, plan.hostLogitBytes(), vision.host),
        };
    }

    /// Widen only the automatically chosen KV bucket, and only when the
    /// complete plan fits both of the existing physical envelopes.
    pub fn widenCacheBudget(self: *const Runtime, limits: memory.Limits) memory.Limits {
        if (limits.kv_limit_bytes == 0) return limits;
        const context = self.model.text.model_max_length;
        var shape = PrefillShape.preferred(context);
        while (true) {
            const plan = decoder.RequestPlan.initWithReductionRows(&self.model, context, shape.rows, shape.reduction_rows, .q4_head128) catch return limits;
            var required = requestAmounts(plan, .{ .host = 0, .device = 0 }) catch return limits;
            required.backend_weight_bytes = self.resident_bytes;
            var candidate = limits;
            candidate.kv_limit_bytes = @max(limits.kv_limit_bytes, required.backend_kv_bytes);
            if (required.fitsLimits(candidate) catch false) return candidate;
            shape = shape.smaller() orelse return limits;
        }
    }

    pub fn fromSession(session: backends.Session) ?*Runtime {
        return if (session.vtable == &vtable) @ptrCast(@alignCast(session.ptr)) else null;
    }

    pub fn generate(self: *Runtime, session: backends.Session, pipeline: *const TextPipeline, config: generation.GenerationConfig, callbacks: TextPipeline.Callbacks) !generation.GenerationResult {
        const vision_encoder = if (self.vision) |*vision| vision else null;
        if (pipeline.prompt.media.len != 0 and vision_encoder == null) return error.UnsupportedInkling2Request;
        const guarded = session.withAdmissionControl(pipeline.control);
        // Only the ready owner sizes and reserves workspace. Keep the ready
        // turn through retirement so the next request sees the available budget.
        var waiter: Scheduler.Waiter = .{};
        try self.scheduler.selectReady(&waiter, &self.gate, pipeline.control);
        defer Scheduler.leave(&waiter);
        var shape = PrefillShape.preferred(pipeline.prefillTokenCount(config));
        var plan: decoder.RequestPlan = undefined;
        const amounts = while (true) {
            plan = try pipeline.requestPlanWithShape(&self.model, config, shape);
            const vision = try imageAdmission(pipeline.prompt, shape.rows, self.model.text.hidden_size);
            const required = try requestAmounts(plan, vision);
            if (shape.rows == 1 or try guarded.fitsRetainedStateWithWorkspace(required.host_scratch_bytes, required.backend_kv_bytes, required.backend_scratch_bytes))
                break required;
            shape = shape.smaller().?;
        };
        var permit = try guarded.admitRetainedStateWithWorkspace(amounts.host_scratch_bytes, amounts.backend_kv_bytes, amounts.backend_scratch_bytes);
        defer permit.deinit();
        try Scheduler.acquireSelected(&waiter, pipeline.control);
        defer Scheduler.releaseGate(&waiter);
        return pipeline.generateWithPlan(&self.model, vision_encoder, self.eos, config, callbacks, plan, session.invocation_diagnostics);
    }

    const vtable: backends.Session.VTable = .{
        .executionCapabilities = capabilities,
        .run = run,
        .inputInfo = tensorInfo,
        .outputInfo = tensorInfo,
        .backend = backend,
        .close = close,
    };

    fn capabilities(ptr: *anyopaque) @import("../backends/session.zig").ExecutionCapabilities {
        const self: *const Runtime = @ptrCast(@alignCast(ptr));
        return .{ .measured_resident_weights = self.resident_bytes };
    }

    fn run(_: *anyopaque, _: []const backends.Tensor, _: std.mem.Allocator) anyerror![]backends.Tensor {
        return error.UnsupportedSessionRun;
    }

    fn tensorInfo(_: *anyopaque) []const backends.TensorInfo {
        return &.{};
    }

    fn backend(_: *anyopaque) backends.BackendType {
        return .metal;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (self.vision) |*vision| vision.deinit();
        self.model.deinit();
        self.provider.deinitOwned();
        self.allocator.destroy(self);
    }
};

fn requestCacheFormat(config: generation.GenerationConfig) !@import("../runtime/kv/hybrid_paged.zig").PlaneFormat {
    if (config.grammar != null or config.kv_cache_mode != .exact_hybrid or
        config.cache_compaction_ratio != null or config.prompt_cache_enabled or config.draft_model != null or
        config.token_observer != null or (config.speculation_requested and config.speculation_policy == .force))
        return error.UnsupportedInkling2Request;
    const requested = config.cache_dtype orelse return .bf16;
    const dtype = @import("../runtime/kv/pool.zig").parseKvDType(requested) orelse return error.UnsupportedInkling2Request;
    return switch (dtype) {
        .bf16 => .bf16,
        .int4 => .q4_head128,
        else => error.UnsupportedInkling2Request,
    };
}

test "Inkling Metal rejects unsupported streaming configuration during preflight" {
    try built_architectures.skipUnless(.inkling2);
    try std.testing.expectEqual(.bf16, try requestCacheFormat(.{}));
    try std.testing.expectEqual(.q4_head128, try requestCacheFormat(.{ .cache_dtype = "int4" }));
    try std.testing.expectError(error.UnsupportedInkling2Request, requestCacheFormat(.{ .cache_dtype = "int8" }));
    try std.testing.expectError(error.UnsupportedInkling2Request, requestCacheFormat(.{ .prompt_cache_enabled = true }));
    try std.testing.expectError(error.UnsupportedInkling2Request, requestCacheFormat(.{ .speculation_requested = true, .speculation_policy = .force }));
}

pub const TextPipeline = struct {
    allocator: std.mem.Allocator,
    tokenizer: Tokenizer,
    control: Control,
    prompt: chat.Prompt,
    options: chat.ChatOptions,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub const Callbacks = struct {
        text_ctx: ?*anyopaque = null,
        text: ?generation.TokenCallback = null,
        reasoning_ctx: ?*anyopaque = null,
        reasoning: ?generation.TokenCallback = null,
    };

    pub fn init(a: std.mem.Allocator, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize, context_limit: u32, chat_options: chat.ChatOptions) !TextPipeline {
        try control.check();
        const options = try chat_options.withRequestEffort(config.reasoning_effort);
        _ = try requestCacheFormat(config);
        const prompt = try chat.Prompt.init(a, tokenizer, messages, options, config.enable_thinking);
        errdefer prompt.deinit(a);
        if (input_limit) |limit| if (prompt.count() > limit) return error.InferenceInputTokensExceeded;
        _ = try chat.contextCapacity(prompt.count(), config.max_tokens, context_limit);
        return .{ .allocator = a, .tokenizer = tokenizer, .control = control, .prompt = prompt, .options = options };
    }

    fn check(self: *const TextPipeline) !void {
        try self.control.check();
        if (self.continue_fn) |keep_going| {
            if (!keep_going(self.continue_ctx orelse return error.Cancelled)) return error.Cancelled;
        }
    }

    pub fn deinit(self: *TextPipeline) void {
        self.prompt.deinit(self.allocator);
    }

    fn selectsInPrefill(config: generation.GenerationConfig) bool {
        return chat.usesUnpenalizedGreedy(config) and
            @import("antfly_platform").env.getenvBoolDefault("ANTFLY_METAL_PREFILL_GREEDY_SELECTION", config.max_tokens == 1);
    }

    fn prefillTokenCount(self: *const TextPipeline, config: generation.GenerationConfig) usize {
        return self.prompt.count() -| @intFromBool(!selectsInPrefill(config));
    }

    pub fn requestPlan(self: *const TextPipeline, model: *const decoder.Decoder, config: generation.GenerationConfig) !decoder.RequestPlan {
        return self.requestPlanWithShape(model, config, PrefillShape.preferred(self.prefillTokenCount(config)));
    }

    fn requestPlanWithShape(self: *const TextPipeline, model: *const decoder.Decoder, config: generation.GenerationConfig, shape: PrefillShape) !decoder.RequestPlan {
        if (self.prompt.suffix.len == 0) return error.UnsupportedInkling2Request;
        const format = try requestCacheFormat(config);
        const tokens = try chat.contextCapacity(self.prompt.count(), config.max_tokens, model.text.model_max_length);
        const prefix = self.prefillTokenCount(config);
        var plan = try decoder.RequestPlan.initWithReductionRows(model, tokens, shape.rows, shape.reduction_rows, format);
        if (chat.usesUnpenalizedGreedy(config)) plan = plan.withDeviceSelection();
        return plan.withPrefillTail(model, @intCast(prefix % shape.rows));
    }

    /// The caller owns the runtime execution gate and memory admission for
    /// the complete request, including prompt prefill and streaming callbacks.
    pub fn generate(self: *const TextPipeline, model: *const decoder.Decoder, eos: u32, config: generation.GenerationConfig, callbacks: Callbacks, binding: ?observation.Binding) !generation.GenerationResult {
        return self.generateWithPlan(model, null, eos, config, callbacks, try self.requestPlan(model, config), binding);
    }

    fn generateWithPlan(self: *const TextPipeline, model: *const decoder.Decoder, vision: ?*const vision_model.Vision, eos: u32, config: generation.GenerationConfig, callbacks: Callbacks, plan: decoder.RequestPlan, binding: ?observation.Binding) !generation.GenerationResult {
        try self.check();
        var request: decoder.Request = undefined;
        try request.initWithPlan(self.allocator, model, plan);
        defer request.deinit();

        var history: std.ArrayList(i64) = .empty;
        defer history.deinit(self.allocator);
        const greedy = chat.usesUnpenalizedGreedy(config);
        const after = self.prompt.suffix;
        const chunk_rows: u32 = @intCast(plan.bank.layout.max_append_tokens);
        var progress: diagnostics.PrefillProgress = .{};
        var progress_target: ?*diagnostics.PrefillProgress = null;
        var prefill_observation = binding;
        if (prefill_observation) |*selected| {
            if (selected.diagnostics.isEnabled()) {
                progress_target = &progress;
                selected.prefill_progress = &progress;
                selected.planned_prefill = .{
                    .max_append_rows = chunk_rows,
                    .attention_workspace_rows = if (plan.prefill) |work| work.reduction_rows else 1,
                    .cache_capacity_tokens = @intCast(plan.bank.layout.max_tokens),
                    .workspace = .{
                        .planned_bytes = try plan.prefillWorkspaceBytes(),
                        .bound_bytes = request.prefillWorkspaceBytes(),
                    },
                };
            }
        }
        const select = selectsInPrefill(config);
        var first_token = try observation.callOperation(prefill_observation, .prefill, prefillPrompt, .{
            self, &request, model, vision, if (select) after else after[0 .. after.len - 1], chunk_rows, select, progress_target, binding,
        });
        request.releasePrefill();
        if (!greedy) {
            for (self.prompt.media) |item| {
                for (item.prefix) |id| try history.append(self.allocator, id);
            }
            for (after[0 .. after.len - 1]) |id| try history.append(self.allocator, id);
        }

        const turn_end = try chat.turnEndToken(self.allocator, self.tokenizer);
        const channels: ?chat.ChannelTokens = if (self.prompt.initial_channel != null)
            try .init(self.allocator, self.tokenizer, turn_end)
        else
            null;
        var output: chat.Output = .{
            .allocator = self.allocator,
            .tokenizer = self.tokenizer,
            .ctx = callbacks.text_ctx,
            .callback = callbacks.text,
            .reasoning_ctx = callbacks.reasoning_ctx,
            .reasoning_callback = callbacks.reasoning,
            .channels = channels,
            .channel = self.prompt.initial_channel orelse .text,
            .tools = self.options.tools,
        };
        defer output.deinit();
        const limit: usize = @intCast(config.max_tokens);
        var token = std.math.cast(u32, after[after.len - 1]) orelse return error.InvalidInkling2Token;
        while (output.tokens.items.len < limit) {
            try self.check();
            if (first_token) |selected| {
                token = selected;
                first_token = null;
            } else if (greedy) {
                token = try observation.callOperation(binding, .decode_step, decoder.Request.stepGreedy, .{ &request, token });
            } else {
                const logits = try observation.callOperation(binding, .decode_step, decoder.Request.step, .{ &request, token });
                try history.append(self.allocator, token);
                token = @intCast(generation.sampleTokenFromLogits(self.allocator, logits, config, history.items));
            }
            try self.check();
            if (!config.ignore_eos and (token == eos or (channels == null and token == turn_end))) break;
            try output.append(token);
        }
        return output.finalize(self.options, self.prompt.count(), limit);
    }

    fn prefillPrompt(self: *const TextPipeline, request: *decoder.Request, model: *const decoder.Decoder, vision: ?*const vision_model.Vision, after: []const i32, chunk_rows: u32, select: bool, progress: ?*diagnostics.PrefillProgress, binding: ?observation.Binding) !?u32 {
        const media = self.prompt.media;
        const count = media.len * 2 + 1;
        var local_images: [1]?vision_model.Vision.Embeddings = undefined;
        const image_rows = if (media.len <= local_images.len) local_images[0..media.len] else try self.allocator.alloc(?vision_model.Vision.Embeddings, media.len);
        defer if (media.len > local_images.len) self.allocator.free(image_rows);
        @memset(image_rows, null);
        defer for (image_rows) |*value| if (value.*) |*item| item.tensor.deinit();

        // Any nonempty part consumes at least one row of a batch.
        const part_capacity = @min(count, chunk_rows);
        var local_batch: [3]decoder.PrefixPart = undefined;
        const batch = if (part_capacity <= local_batch.len) local_batch[0..part_capacity] else try self.allocator.alloc(decoder.PrefixPart, part_capacity);
        defer if (part_capacity > local_batch.len) self.allocator.free(batch);

        const total = self.prompt.count() - @intFromBool(!select);
        var position: usize = 0;
        var part_index: usize = 0;
        var part_position: usize = 0;
        var retired: usize = 0;
        while (position < total) {
            try self.check();
            const rows = @min(total - position, chunk_rows);
            var pending = rows;
            var active: usize = 0;
            while (pending > 0 and part_index < count) {
                const index = part_index / 2;
                const part: decoder.PrefixPart = if (index == media.len)
                    .{ .tokens = after }
                else if (part_index % 2 == 0)
                    .{ .tokens = media[index].prefix }
                else blk: {
                    const stored = &image_rows[index];
                    if (stored.* == null) {
                        const encoder = vision orelse return error.UnsupportedInkling2Request;
                        stored.* = try observation.callOperation(binding, .encoder, encodeImage, .{ self, model, encoder, media[index].image });
                    }
                    const values = &stored.*.?;
                    break :blk .{ .embeddings = .{ .tensor = &values.tensor, .start = 0, .count = values.rows } };
                };
                const take = @min(pending, part.rows() - part_position);
                if (take > 0) {
                    batch[active] = part.slice(part_position, take);
                    active += 1;
                    pending -= take;
                    part_position += take;
                }
                if (part_position == part.rows()) {
                    part_index += 1;
                    part_position = 0;
                }
            }
            if (pending != 0) return error.InvalidShape;
            defer if (progress) |actual| {
                actual.commitThrough(@intCast(request.state.sequence.committed_tokens));
            };
            if (select and position + rows == total) {
                // The last row supplies the head in the same frame that
                // publishes its KV. Held image rows retire via the defer.
                const token = try request.appendPrefixGreedy(batch[0..active]);
                if (progress) |actual| actual.selected_first_token = true;
                return token;
            }
            try request.appendPrefix(batch[0..active]);
            while (retired < part_index / 2) : (retired += 1) {
                if (image_rows[retired]) |*item| item.tensor.deinit();
                image_rows[retired] = null;
            }
            position += rows;
        }
        return null;
    }

    fn encodeImage(self: *const TextPipeline, model: *const decoder.Decoder, encoder: *const vision_model.Vision, input: chat.Prompt.Image) !vision_model.Vision.Embeddings {
        try self.check();
        const rgb = image.decodeRgb(self.allocator, input.bytes) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidInkling2Image,
        };
        defer rgb.deinit(self.allocator);
        if (rgb.width != input.width or rgb.height != input.height) return error.InvalidInkling2Image;
        var embeddings = try encoder.encodeRgb(self.allocator, model.runtime, rgb.data, rgb.width, rgb.height);
        errdefer embeddings.tensor.deinit();
        try self.check();
        if (embeddings.rows != input.rows()) return error.InvalidInkling2Image;
        return embeddings;
    }
};

pub const ServingPipeline = struct {
    /// Generation and continuation callbacks run on the HTTP writer's thread.
    pub const serial_stream_checkpoints = true;

    resident: *Runtime,
    session: backends.Session,
    text: TextPipeline,
    reasoning_ctx: ?*anyopaque = null,
    reasoning_callback: ?generation.TokenCallback = null,
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (*anyopaque) bool = null,

    pub fn init(a: std.mem.Allocator, model: *Runtime, session: backends.Session, tokenizer: Tokenizer, control: Control, messages: []const generation.Message, config: generation.GenerationConfig, input_limit: ?usize) !ServingPipeline {
        return .{ .resident = model, .session = session, .text = try TextPipeline.init(a, tokenizer, control, messages, config, input_limit, model.model.text.model_max_length, .{}) };
    }

    pub fn deinit(self: *ServingPipeline) void {
        self.text.deinit();
    }

    pub fn generate(self: *ServingPipeline, _: []const generation.Message, config: generation.GenerationConfig) !generation.GenerationResult {
        return self.resident.generate(self.session, &self.text, config, .{});
    }

    pub fn generateStreaming(self: *ServingPipeline, _: []const generation.Message, config: generation.GenerationConfig, ctx: *anyopaque, callback: generation.TokenCallback) !generation.GenerationResult {
        self.text.continue_ctx = self.continue_ctx;
        self.text.continue_fn = self.continue_fn;
        defer {
            self.text.continue_ctx = null;
            self.text.continue_fn = null;
        }
        return self.resident.generate(self.session, &self.text, config, .{
            .text_ctx = ctx,
            .text = callback,
            .reasoning_ctx = self.reasoning_ctx,
            .reasoning = self.reasoning_callback,
        });
    }
};

test "Inkling Metal serves a released GGUF decoder and image projector" {
    try built_architectures.skipUnless(.inkling2);
    const metal = @import("../backends/metal_runtime.zig");
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const platform = @import("antfly_platform");
    const dir = platform.env.getenv("ANTFLY_INKLING2_GGUF_DIR") orelse return error.SkipZigTest;
    const image_dir = platform.env.getenv("ANTFLY_INKLING2_IMAGE_FIXTURES") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var manifest = try @import("../models/manifest.zig").loadFromDir(a, dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.isInkling2() and manifest.usesGgufWeights());
    try std.testing.expect(manifest.gguf_projector_path != null);
    const compatibility = @import("../models/backend_compatibility.zig");
    var listing = try @import("../models/manifest.zig").loadListingFromDir(a, dir);
    defer listing.deinit();
    try std.testing.expect(listing.isInkling2() and listing.usesGgufWeights());
    const assessment = (try compatibility.compatibilitySummaryForBackend(a, dir, &listing, .metal)) orelse return error.UnsupportedBackend;
    if (assessment.level != .compatible) std.debug.print("\n{s}\n", .{assessment.message});
    try std.testing.expectEqual(.compatible, assessment.level);
    var image_inputs = [_][]const u8{ "text", "image" };
    var no_projector = listing;
    no_projector.gguf_projector_path = null;
    no_projector.inputs = &image_inputs;
    const missing_projector = (try compatibility.compatibilitySummaryForBackend(a, dir, &no_projector, .metal)) orelse return error.UnsupportedBackend;
    try std.testing.expectEqual(.incompatible, missing_projector.level);
    try std.testing.expectEqual(.missing_required_tensor, missing_projector.code);
    for ([_][]const u8{ "audio", "video" }) |modality| {
        image_inputs[1] = modality;
        const unsupported = (try compatibility.compatibilitySummaryForBackend(a, dir, &no_projector, .metal)) orelse return error.UnsupportedBackend;
        try std.testing.expectEqual(.incompatible, unsupported.level);
        try std.testing.expectEqual(.unsupported_backend, unsupported.code);
    }

    const hf = try @import("../models/tokenizer_loader.zig").loadHuggingFaceTokenizerFromManifest(a, &manifest);
    defer hf.deinitSelf();
    const start = platform.time.monotonicNs();
    const session = try Runtime.load(a, &manifest);
    defer session.close();
    const runtime = Runtime.fromSession(session).?;
    std.debug.print("\nInkling GGUF loaded in {d} ms with {d} resident bytes\n", .{ (platform.time.monotonicNs() - start) / std.time.ns_per_ms, runtime.resident_bytes });
    const cases = [_]struct { file: []const u8, expected: []const u8, prompt_tokens: usize }{
        .{ .file = "blue-40.png", .expected = "Blue", .prompt_tokens = 30 },
        .{ .file = "red-40.png", .expected = "Red", .prompt_tokens = 30 },
        .{ .file = "blue-80.png", .expected = "Blue", .prompt_tokens = 33 },
        .{ .file = "blue-320.png", .expected = "Blue", .prompt_tokens = 93 },
        .{ .file = "blue-640.png", .expected = "Blue", .prompt_tokens = 285 },
    };
    const config: generation.GenerationConfig = .{ .max_tokens = 1, .temperature = 0, .enable_thinking = false };
    const text = [_]generation.Message{.{ .role = "user", .content = "What is 2 + 2? Answer with one digit." }};
    var text_pipeline = try TextPipeline.init(a, hf.tokenizer(), .{}, &text, config, null, 4096, .{});
    defer text_pipeline.deinit();
    var text_result = try runtime.generate(session, &text_pipeline, config, .{});
    defer text_result.deinit();
    try std.testing.expectEqualStrings("4", text_result.text);
    for (cases) |case| {
        const path = try std.fs.path.join(a, &.{ image_dir, case.file });
        defer a.free(path);
        const png = try @import("../util/c_file.zig").readFile(a, path);
        defer a.free(png);
        const messages = [_]generation.Message{.{
            .role = "user",
            .content = "What color is the image? Answer with one word.",
            .image_bytes = &.{png},
        }};
        for (0..3) |trial| {
            const started = platform.time.monotonicNs();
            var pipeline = try TextPipeline.init(a, hf.tokenizer(), .{}, &messages, config, null, 4096, .{});
            defer pipeline.deinit();
            var result = try runtime.generate(session, &pipeline, config, .{});
            defer result.deinit();
            std.debug.print("Inkling GGUF {s} trial {d}: {d} ms, {d} prompt tokens, {s}\n", .{ case.file, trial, (platform.time.monotonicNs() - started) / std.time.ns_per_ms, result.prompt_tokens, result.text });
            try std.testing.expectEqualStrings(case.expected, result.text);
            try std.testing.expectEqual(case.prompt_tokens, result.prompt_tokens);
            if (trial == 2) {
                const encode_started = platform.time.monotonicNs();
                var embeddings = try pipeline.encodeImage(&runtime.model, &runtime.vision.?, pipeline.prompt.media[0].image);
                defer embeddings.tensor.deinit();
                std.debug.print("Inkling GGUF {s} image encode: {d} ms, {d} projected rows\n", .{ case.file, (platform.time.monotonicNs() - encode_started) / std.time.ns_per_ms, embeddings.rows });
            }
        }
    }
}

const built_architectures = @import("built.zig");
